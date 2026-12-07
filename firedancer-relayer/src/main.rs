use std::{
    collections::HashSet,
    net::SocketAddr,
    path::PathBuf,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use axum::{extract::Extension, http::StatusCode, routing::get, Json, Router};
use clap::{Parser, ValueEnum};
use env_logger::Env;
use haqq_partner_relayer_firedancer::{
    shm::{DEFAULT_SHM_PATH, MAX_HOLD_DELAY_MS},
    start_shm_forwarder_thread, FiredancerBridgeState,
};
use jito_block_engine::block_engine::{
    BlockEngineConfig, BlockEngineRelayerHandler, UpstreamProtocol,
};
use jito_core::{graceful_panic, redact_url};
use log::{error, info, warn};
use serde::Serialize;
use solana_keypair::read_keypair_file;
use solana_metrics::set_host_id;
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use tikv_jemallocator::Jemalloc;
use tokio::signal;

#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum PartnerRouterProtocol {
    #[value(name = "block-engine", alias = "block_engine")]
    BlockEngine,
    #[value(name = "haqq")]
    Haqq,
}

impl From<PartnerRouterProtocol> for UpstreamProtocol {
    fn from(value: PartnerRouterProtocol) -> Self {
        match value {
            PartnerRouterProtocol::BlockEngine => UpstreamProtocol::BlockEngine,
            PartnerRouterProtocol::Haqq => UpstreamProtocol::Haqq,
        }
    }
}

#[derive(Parser, Debug)]
#[clap(author, version, about = "HAQQ partner relayer sidecar for Firedancer")]
struct Args {
    /// Path to Firedancer dedup SHM ring created by the HAQQ TPU hold patch.
    #[arg(long, env = "FIREDANCER_SHM_PATH", default_value = DEFAULT_SHM_PATH)]
    firedancer_shm_path: PathBuf,

    /// TPU hold delay in milliseconds requested from Firedancer while connected (0..=100).
    #[arg(long, env = "PACKET_DELAY_MS", default_value_t = 30)]
    packet_delay_ms: u32,

    /// Partner-router gRPC endpoint (alias for --block-engine-url).
    #[arg(long, env = "PARTNER_ROUTER_URL")]
    partner_router_url: Option<String>,

    /// Alias for --partner-router-url.
    #[arg(long, env = "BLOCK_ENGINE_URL")]
    block_engine_url: Option<String>,

    /// Optional AuthService override (defaults to --partner-router-url).
    #[arg(long, env = "PARTNER_ROUTER_AUTH_SERVICE_URL")]
    partner_router_auth_service_url: Option<String>,

    /// Alias for --partner-router-auth-service-url.
    #[arg(long, env = "BLOCK_ENGINE_AUTH_SERVICE_URL")]
    block_engine_auth_service_url: Option<String>,

    /// Upstream partner-router protocol (defaults to `block-engine`).
    #[arg(long, env = "PARTNER_ROUTER_PROTOCOL")]
    partner_router_protocol: Option<PartnerRouterProtocol>,

    /// Forward all non-vote, non-OFAC transactions so the partner router filters locally.
    #[arg(
        long,
        env = "PARTNER_ROUTER_FORWARD_ALL",
        default_value_t = true,
        action = clap::ArgAction::Set
    )]
    partner_router_forward_all: bool,

    /// Revenue-sharing address attached to outbound partner-router packets.
    #[arg(long, env = "REVSHARE_ADDRESS")]
    revshare_address: Option<String>,

    /// Path to Ed25519 keypair file used to authenticate with the partner router.
    #[arg(long, env = "KEYPAIR_PATH")]
    keypair_path: PathBuf,

    /// Space-separated OFAC addresses to drop.
    #[arg(long, env = "OFAC_ADDRESSES", value_delimiter = ' ')]
    ofac_addresses: Vec<String>,

    /// Accounts-of-interest cache TTL in seconds (used when forward-all is false).
    #[arg(long, env = "AOI_CACHE_TTL_SECS", default_value_t = 300)]
    aoi_cache_ttl_secs: u64,

    /// Bind address for /health and /status diagnostics.
    #[arg(
        long,
        env = "WEBSERVER_BIND_ADDR",
        default_value_t = SocketAddr::from_str("127.0.0.1:11227").unwrap()
    )]
    webserver_bind_addr: SocketAddr,

    /// Metrics host label.
    #[arg(long, env = "METRICS_HOST")]
    metrics_host: Option<String>,
}

#[derive(Clone)]
struct HealthState {
    is_connected: Arc<AtomicBool>,
    bridge: Arc<FiredancerBridgeState>,
    packet_delay_ms: u32,
}

#[derive(Serialize)]
struct StatusResponse {
    healthy: bool,
    shm_attached: bool,
    partner_router_connected: bool,
    packet_delay_ms: u32,
    packets_forwarded: u64,
    packets_dropped_channel: u64,
    shm_overruns: u64,
}

async fn health_handler(Extension(state): Extension<HealthState>) -> (StatusCode, &'static str) {
    let ok = state.bridge.shm_attached.load(Ordering::Relaxed)
        && state.is_connected.load(Ordering::Relaxed);
    if ok {
        (StatusCode::OK, "ok")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "unhealthy")
    }
}

async fn status_handler(Extension(state): Extension<HealthState>) -> Json<StatusResponse> {
    let shm_attached = state.bridge.shm_attached.load(Ordering::Relaxed);
    let partner_router_connected = state.is_connected.load(Ordering::Relaxed);
    Json(StatusResponse {
        healthy: shm_attached && partner_router_connected,
        shm_attached,
        partner_router_connected,
        packet_delay_ms: state.packet_delay_ms,
        packets_forwarded: state.bridge.packets_forwarded.load(Ordering::Relaxed),
        packets_dropped_channel: state.bridge.packets_dropped_channel.load(Ordering::Relaxed),
        shm_overruns: state.bridge.shm_overruns.load(Ordering::Relaxed),
    })
}

fn normalize_optional_value(value: Option<String>) -> Option<String> {
    value.and_then(|raw| {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn main() {
    env_logger::Builder::from_env(Env::default().default_filter_or("info")).init();
    let args = Args::parse();

    if args.packet_delay_ms > MAX_HOLD_DELAY_MS {
        error!(
            "packet_delay_ms ({}) exceeds Firedancer hold maximum ({MAX_HOLD_DELAY_MS}ms)",
            args.packet_delay_ms
        );
        std::process::exit(1);
    }
    if args.aoi_cache_ttl_secs == 0 {
        error!("aoi_cache_ttl_secs must be > 0");
        std::process::exit(1);
    }

    let partner_router_url = normalize_optional_value(args.partner_router_url)
        .or_else(|| normalize_optional_value(args.block_engine_url));
    let Some(router_url) = partner_router_url else {
        error!("PARTNER_ROUTER_URL (or BLOCK_ENGINE_URL) is required");
        std::process::exit(1);
    };
    let auth_url = normalize_optional_value(args.partner_router_auth_service_url)
        .or_else(|| normalize_optional_value(args.block_engine_auth_service_url))
        .unwrap_or_else(|| router_url.clone());

    let protocol: UpstreamProtocol = args
        .partner_router_protocol
        .unwrap_or(PartnerRouterProtocol::BlockEngine)
        .into();
    let revshare_address = normalize_optional_value(args.revshare_address);
    if let Some(ref addr) = revshare_address {
        if Pubkey::from_str(addr).is_err() {
            error!("REVSHARE_ADDRESS is not a valid Solana pubkey");
            std::process::exit(1);
        }
    }
    let keypair =
        Arc::new(read_keypair_file(&args.keypair_path).expect("failed to read keypair file"));

    let host_id = normalize_optional_value(args.metrics_host).unwrap_or_else(|| {
        hostname::get()
            .ok()
            .and_then(|h| h.into_string().ok())
            .unwrap_or_else(|| "firedancer-relayer".to_string())
    });
    set_host_id(host_id);

    info!(
        "starting haqq-partner-relayer-firedancer pubkey={} router={} protocol={} forward_all={} delay_ms={} shm={}",
        keypair.pubkey(),
        redact_url(&router_url),
        protocol.as_str(),
        args.partner_router_forward_all,
        args.packet_delay_ms,
        args.firedancer_shm_path.display()
    );

    let mut ofac_addresses = HashSet::new();
    for addr in args
        .ofac_addresses
        .iter()
        .flat_map(|s| s.split_whitespace())
    {
        match Pubkey::from_str(addr) {
            Ok(pk) => {
                ofac_addresses.insert(pk);
            }
            Err(e) => {
                error!("invalid pubkey '{addr}' in OFAC_ADDRESSES: {e}");
                std::process::exit(1);
            }
        }
    }
    if !ofac_addresses.is_empty() {
        info!("OFAC filter loaded ({} addresses)", ofac_addresses.len());
    }
    if !args.partner_router_forward_all || !ofac_addresses.is_empty() {
        warn!(
            "Firedancer sidecar does not load Address Lookup Tables; only static account keys are inspected for AOI/OFAC"
        );
    }

    let exit = graceful_panic();

    let is_connected = Arc::new(AtomicBool::new(false));
    let bridge_state = Arc::new(FiredancerBridgeState::default());
    let (pkt_tx, pkt_rx) = tokio::sync::mpsc::channel(4096);

    let block_engine_handler = BlockEngineRelayerHandler::new(
        BlockEngineConfig {
            block_engine_url: router_url,
            auth_service_url: auth_url,
            protocol,
            revshare_address,
            forward_all: args.partner_router_forward_all,
        },
        pkt_rx,
        keypair,
        exit.clone(),
        args.aoi_cache_ttl_secs,
        &is_connected,
        ofac_addresses,
    );

    let shm_thread = start_shm_forwarder_thread(
        args.firedancer_shm_path,
        args.packet_delay_ms,
        pkt_tx,
        is_connected.clone(),
        bridge_state.clone(),
        exit.clone(),
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to start tokio runtime");

    let health_state = HealthState {
        is_connected,
        bridge: bridge_state,
        packet_delay_ms: args.packet_delay_ms,
    };
    let bind_addr = args.webserver_bind_addr;
    let exit_signal = exit.clone();

    rt.block_on(async move {
        let app = Router::new()
            .route("/health", get(health_handler))
            .route("/status", get(status_handler))
            .layer(Extension(health_state));

        let (web_shutdown_tx, web_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let web_task = match axum::Server::try_bind(&bind_addr) {
            Ok(builder) => {
                info!("diagnostics server listening on http://{bind_addr}");
                Some(tokio::spawn(async move {
                    let server = builder
                        .serve(app.into_make_service())
                        .with_graceful_shutdown(async {
                            let _ = web_shutdown_rx.await;
                        });
                    if let Err(err) = server.await {
                        warn!("diagnostics server exited with error: {err}");
                    }
                }))
            }
            Err(err) => {
                warn!("failed to bind diagnostics server on {bind_addr}: {err}");
                None
            }
        };

        wait_for_shutdown_signal(exit_signal).await;
        let _ = web_shutdown_tx.send(());
        if let Some(task) = web_task {
            let abort_handle = task.abort_handle();
            if tokio::time::timeout(std::time::Duration::from_millis(500), task)
                .await
                .is_err()
            {
                abort_handle.abort();
            }
        }
    });
    drop(rt);

    exit.store(true, Ordering::Relaxed);
    let mut had_panic = false;
    if let Err(err) = shm_thread.join() {
        warn!("SHM forwarder thread panicked: {err:?}");
        had_panic = true;
    }
    block_engine_handler.join();
    if had_panic {
        std::process::exit(1);
    }
    info!("haqq-partner-relayer-firedancer stopped cleanly");
}

async fn wait_for_shutdown_signal(exit: Arc<AtomicBool>) {
    let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())
        .expect("failed to install SIGTERM handler");
    tokio::select! {
        _ = signal::ctrl_c() => info!("received SIGINT, shutting down"),
        _ = sigterm.recv() => info!("received SIGTERM, shutting down"),
        _ = async {
            while !exit.load(Ordering::Relaxed) {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        } => {}
    }
    exit.store(true, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_handles_empty_and_spaced_ofac_addresses() {
        let pk1 = Pubkey::new_unique();
        let pk2 = Pubkey::new_unique();
        let empty = Args::try_parse_from([
            "haqq-partner-relayer-firedancer",
            "--keypair-path",
            "id.json",
            "--ofac-addresses",
            "   ",
        ])
        .unwrap();
        assert!(empty
            .ofac_addresses
            .iter()
            .flat_map(|s| s.split_whitespace())
            .next()
            .is_none());

        let spaced = Args::try_parse_from([
            "haqq-partner-relayer-firedancer",
            "--keypair-path",
            "id.json",
            "--ofac-addresses",
            &format!("{pk1}  {pk2} "),
        ])
        .unwrap();
        let parsed: HashSet<Pubkey> = spaced
            .ofac_addresses
            .iter()
            .flat_map(|s| s.split_whitespace())
            .map(|s| Pubkey::from_str(s).unwrap())
            .collect();
        assert_eq!(parsed.len(), 2);
        assert!(parsed.contains(&pk1));
        assert!(parsed.contains(&pk2));
    }
}
