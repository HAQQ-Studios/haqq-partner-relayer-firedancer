use std::{
    collections::HashSet,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use cached::{Cached, TimedCache};
use jito_core::{
    deserialize_transaction, is_vote_transaction, ofac::is_tx_ofac_related, redact_url,
    sanitize_error_message, BankingPacketBatch,
};
use jito_protos::{
    auth::{
        auth_service_client::AuthServiceClient, GenerateAuthChallengeRequest,
        GenerateAuthTokensRequest, GenerateAuthTokensResponse, RefreshAccessTokenRequest, Role,
        Token,
    },
    block_engine::{
        block_engine_relayer_client::BlockEngineRelayerClient, packet_batch_update::Msg,
        AccountsOfInterestRequest, AccountsOfInterestUpdate, ExpiringPacketBatch,
        PacketBatchUpdate, ProgramsOfInterestRequest, ProgramsOfInterestUpdate,
        StartExpiringPacketStreamResponse,
    },
    convert::packet_to_proto_packet_with_revshare,
    haqq::{
        haqq_relayer_client::HaqqRelayerClient, Meta as HaqqMeta, Packet as HaqqPacket,
        PacketBatch as HaqqPacketBatch, PacketBatchEntry as HaqqPacketBatchEntry,
        PacketBatchUpdate as HaqqPacketBatchUpdate,
    },
    packet::PacketBatch as ProtoPacketBatch,
    shared::{Header, Heartbeat},
};
use log::{debug, error, info, trace, warn};
use prost_types::Timestamp;
use solana_keypair::Keypair;
use solana_metrics::{datapoint_error, datapoint_info};
use solana_perf::packet::PacketRef;
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use solana_transaction::versioned::VersionedTransaction;
use thiserror::Error;
use tokio::{
    select,
    sync::mpsc::{channel, error::TrySendError, Receiver, Sender},
    time::{interval, sleep, timeout, MissedTickBehavior},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    codegen::InterceptedService,
    service::Interceptor,
    transport::{Channel, Endpoint, Uri},
    Response, Status, Streaming,
};

use crate::block_engine_stats::BlockEngineStats;

pub struct BlockEngineConfig {
    pub block_engine_url: String,
    pub auth_service_url: String,
    pub protocol: UpstreamProtocol,
    pub revshare_address: Option<String>,
    pub forward_all: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UpstreamProtocol {
    BlockEngine,
    Haqq,
}

impl UpstreamProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            UpstreamProtocol::BlockEngine => "block_engine",
            UpstreamProtocol::Haqq => "haqq",
        }
    }
}

#[derive(Clone)]
struct AuthInterceptor {
    access_token: Arc<Mutex<Token>>,
}

impl AuthInterceptor {
    pub fn new(access_token: Arc<Mutex<Token>>) -> Self {
        AuthInterceptor { access_token }
    }
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);
const HTTP2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);
const HTTP2_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(5);
const INITIAL_STREAM_WINDOW_SIZE: u32 = 8 * 1024 * 1024;
const INITIAL_CONNECTION_WINDOW_SIZE: u32 = 16 * 1024 * 1024;
const SERVER_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_HAQQ_FULL_STALL: Duration = Duration::from_secs(10);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(15);
const HEARTBEAT_HEADROOM: usize = 16;
const MAX_CONSECUTIVE_FULL_HEARTBEATS: u32 = 6;
const AUTH_REFRESH_LEAD: Duration = Duration::from_secs(5 * 60);
const MIN_AUTH_REFRESH_COOLDOWN: Duration = Duration::from_secs(60);
// Stay well under tonic's 4 MiB default message limit even for 4096-byte v1 bursts.
const MAX_PACKETS_PER_OUTBOUND_BATCH: usize = 128;
const MAX_BYTES_PER_OUTBOUND_BATCH: usize = 256 * 1024;

struct ConnectedGuard<'a>(&'a AtomicBool);
impl Drop for ConnectedGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn sleep_or_exit(duration: Duration, exit: &AtomicBool) {
    let deadline = Instant::now() + duration;
    while !exit.load(Ordering::Relaxed) {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        sleep(remaining.min(Duration::from_millis(100))).await;
    }
}

impl Interceptor for AuthInterceptor {
    fn call(&mut self, mut request: tonic::Request<()>) -> Result<tonic::Request<()>, Status> {
        let token = self.access_token.lock().unwrap().value.clone();
        let header_value = format!("Bearer {token}").parse().map_err(|e| {
            Status::internal(format!("failed to encode authorization metadata: {e}"))
        })?;
        request.metadata_mut().insert("authorization", header_value);
        Ok(request)
    }
}

pub struct BlockEnginePackets {
    pub banking_packet_batch: BankingPacketBatch,
    pub stamp: SystemTime,
    pub expiration: u32,
}

#[derive(Error, Debug)]
pub enum BlockEngineError {
    #[error("auth service failed: {0}")]
    AuthServiceFailure(String),

    #[error("block engine failed: {0}")]
    BlockEngineFailure(String),
}

pub type BlockEngineResult<T> = Result<T, BlockEngineError>;

/// Attempts to maintain a connection to a Block Engine and forward packets to it
pub struct BlockEngineRelayerHandler {
    block_engine_forwarder: JoinHandle<()>,
}

impl BlockEngineRelayerHandler {
    const BLOCK_ENGINE_PACKET_QUEUE_CAPACITY: usize = 1_000;

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: BlockEngineConfig,
        mut block_engine_receiver: Receiver<BlockEnginePackets>,
        keypair: Arc<Keypair>,
        exit: Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: HashSet<Pubkey>,
    ) -> BlockEngineRelayerHandler {
        let is_connected_to_block_engine = is_connected_to_block_engine.clone();
        let block_engine_forwarder = Builder::new()
            .name("block_engine_relayer_handler_thread".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let redacted_be = redact_url(&config.block_engine_url);
                    let redacted_auth = redact_url(&config.auth_service_url);
                    let mut retry_backoff = Duration::from_secs(1);

                    while !exit.load(Ordering::Relaxed) {
                        let attempt_start = Instant::now();
                        let result = Self::auth_and_connect(
                            &config,
                            &redacted_be,
                            &redacted_auth,
                            &mut block_engine_receiver,
                            &keypair,
                            &exit,
                            aoi_cache_ttl_s,
                            &is_connected_to_block_engine,
                            &ofac_addresses,
                        )
                        .await;

                        if attempt_start.elapsed() >= Duration::from_secs(30) {
                            retry_backoff = Duration::from_secs(1);
                        }

                        if let Err(e) = result {
                            if exit.load(Ordering::Relaxed) {
                                break;
                            }
                            let clean_err = sanitize_error_message(&e.to_string());
                            error!("error authenticating and connecting: {clean_err}");
                            datapoint_error!("block_engine_relayer-error",
                                "block_engine_url" => &redacted_be,
                                "auth_service_url" => &redacted_auth,
                                "protocol" => config.protocol.as_str(),
                                ("error", clean_err, String)
                            );
                            sleep_or_exit(retry_backoff, &exit).await;
                            retry_backoff = (retry_backoff * 2).min(MAX_RETRY_BACKOFF);
                        }
                    }
                });
            })
            .unwrap();
        BlockEngineRelayerHandler {
            block_engine_forwarder,
        }
    }

    pub fn join(self) {
        if let Err(err) = self.block_engine_forwarder.join() {
            error!("block engine handler thread panicked: {err:?}");
        }
    }

    /// Relayers are whitelisted in the block engine. In order to auth, a challenge-response handshake
    /// is performed. After that, the relayer can fetch an access and refresh JWT token that's provided
    /// in request headers to the block engine.
    async fn auth(
        auth_client: &mut AuthServiceClient<Channel>,
        keypair: &Arc<Keypair>,
    ) -> BlockEngineResult<(Token, Token)> {
        let auth_response = timeout(
            RPC_TIMEOUT,
            auth_client.generate_auth_challenge(GenerateAuthChallengeRequest {
                role: Role::Relayer.into(),
                pubkey: keypair.pubkey().to_bytes().to_vec(),
            }),
        )
        .await
        .map_err(|_| {
            BlockEngineError::AuthServiceFailure("generate_auth_challenge timed out".to_string())
        })?
        .map_err(|e| BlockEngineError::AuthServiceFailure(e.to_string()))?;

        let challenge = format!(
            "{}-{}",
            keypair.pubkey(),
            auth_response.into_inner().challenge
        );
        let signed_challenge = keypair.sign_message(challenge.as_bytes()).as_ref().to_vec();

        let GenerateAuthTokensResponse {
            access_token: maybe_access_token,
            refresh_token: maybe_refresh_token,
        } = timeout(
            RPC_TIMEOUT,
            auth_client.generate_auth_tokens(GenerateAuthTokensRequest {
                challenge,
                client_pubkey: keypair.pubkey().as_ref().to_vec(),
                signed_challenge,
            }),
        )
        .await
        .map_err(|_| {
            BlockEngineError::AuthServiceFailure("generate_auth_tokens timed out".to_string())
        })?
        .map_err(|e| BlockEngineError::AuthServiceFailure(e.to_string()))?
        .into_inner();

        let (Some(access_token), Some(refresh_token)) = (maybe_access_token, maybe_refresh_token)
        else {
            return Err(BlockEngineError::AuthServiceFailure(
                "failed to get valid auth tokens".to_string(),
            ));
        };
        Self::token_expiration(&access_token)?;
        Self::token_expiration(&refresh_token)?;

        Ok((access_token, refresh_token))
    }

    fn urls_same_endpoint(a: &str, b: &str) -> bool {
        let normalize = |raw: &str| -> Option<(String, String, Option<u16>, String)> {
            let uri = Uri::from_str(raw.trim()).ok()?;
            let scheme = uri.scheme_str()?.to_ascii_lowercase();
            let host = uri.host()?.to_ascii_lowercase();
            let port = uri.port_u16().or(match scheme.as_str() {
                "https" => Some(443),
                "http" => Some(80),
                _ => None,
            });
            let path = uri.path().trim_end_matches('/').to_string();
            Some((scheme, host, port, path))
        };
        match (normalize(a), normalize(b)) {
            (Some(na), Some(nb)) => na == nb,
            _ => a.trim().trim_end_matches('/') == b.trim().trim_end_matches('/'),
        }
    }

    fn build_endpoint(url: &str, is_auth: bool) -> BlockEngineResult<Endpoint> {
        let make_err = |msg: String| {
            if is_auth {
                BlockEngineError::AuthServiceFailure(msg)
            } else {
                BlockEngineError::BlockEngineFailure(msg)
            }
        };

        let mut endpoint = Endpoint::from_str(url)
            .map_err(|e| make_err(format!("invalid endpoint url: {e}")))?
            .tcp_nodelay(true)
            .tcp_keepalive(Some(TCP_KEEPALIVE))
            .connect_timeout(CONNECT_TIMEOUT);

        if !is_auth {
            endpoint = endpoint
                .http2_keep_alive_interval(HTTP2_KEEP_ALIVE_INTERVAL)
                .keep_alive_timeout(HTTP2_KEEP_ALIVE_TIMEOUT)
                .keep_alive_while_idle(true)
                .initial_stream_window_size(INITIAL_STREAM_WINDOW_SIZE)
                .initial_connection_window_size(INITIAL_CONNECTION_WINDOW_SIZE);
        }

        if endpoint
            .uri()
            .scheme_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("https"))
        {
            endpoint = endpoint
                .tls_config(tonic::transport::ClientTlsConfig::new())
                .map_err(|e| make_err(format!("invalid tls config: {e}")))?;
        }

        Ok(endpoint)
    }

    /// Authenticates the relayer with the block engine and connects to the forwarding service
    #[allow(clippy::too_many_arguments)]
    async fn auth_and_connect(
        config: &BlockEngineConfig,
        redacted_be_url: &str,
        redacted_auth_url: &str,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        keypair: &Arc<Keypair>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
    ) -> BlockEngineResult<()> {
        let _connected_guard = ConnectedGuard(is_connected_to_block_engine);
        let block_engine_url = &config.block_engine_url;
        let auth_service_url = &config.auth_service_url;

        // Share one HTTP/2 channel when auth and packet ingress share an endpoint so IP-bound
        // router tokens stay on the same connection and no idle auth socket sits sending PINGs.
        let same_endpoint = Self::urls_same_endpoint(auth_service_url, block_engine_url);
        let separate_auth_url = (!same_endpoint).then(|| auth_service_url.clone());
        let (block_engine_channel, auth_channel) = if same_endpoint {
            let endpoint = Self::build_endpoint(block_engine_url, false)?;
            let channel = timeout(CONNECT_TIMEOUT, endpoint.connect())
                .await
                .map_err(|_| BlockEngineError::BlockEngineFailure("connect timed out".to_string()))?
                .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;
            (channel.clone(), channel)
        } else {
            let auth_ch = Self::connect_auth_channel(auth_service_url).await?;
            let be_endpoint = Self::build_endpoint(block_engine_url, false)?;
            let be_ch = timeout(CONNECT_TIMEOUT, be_endpoint.connect())
                .await
                .map_err(|_| BlockEngineError::BlockEngineFailure("connect timed out".to_string()))?
                .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;
            (be_ch, auth_ch)
        };

        let mut auth_client = AuthServiceClient::new(auth_channel);
        let (access_token, refresh_token) = Self::auth(&mut auth_client, keypair).await?;

        let access_token_expiration = Self::token_expiration(&access_token)?;
        let refresh_token_expiration = Self::token_expiration(&refresh_token)?;

        info!(
            "access_token_expiration_remaining: {:?}, refresh_token_expiration_remaining: {:?}",
            access_token_expiration
                .duration_since(SystemTime::now())
                .unwrap_or_default(),
            refresh_token_expiration
                .duration_since(SystemTime::now())
                .unwrap_or_default()
        );

        let shared_access_token = Arc::new(Mutex::new(access_token));
        let auth_interceptor = AuthInterceptor::new(shared_access_token.clone());

        datapoint_info!("block_engine-connection_stats",
            "block_engine_url" => redacted_be_url,
            "auth_service_url" => redacted_auth_url,
            "protocol" => config.protocol.as_str(),
            ("connected", 1, i64)
        );

        match config.protocol {
            UpstreamProtocol::BlockEngine => {
                let block_engine_client = BlockEngineRelayerClient::with_interceptor(
                    block_engine_channel,
                    auth_interceptor,
                );
                Self::start_event_loop(
                    block_engine_client,
                    block_engine_receiver,
                    auth_client,
                    separate_auth_url,
                    keypair,
                    refresh_token,
                    shared_access_token,
                    exit,
                    aoi_cache_ttl_s,
                    is_connected_to_block_engine,
                    ofac_addresses,
                    config.revshare_address.clone(),
                    config.forward_all,
                )
                .await
            }
            UpstreamProtocol::Haqq => {
                let block_engine_client = BlockEngineRelayerClient::with_interceptor(
                    block_engine_channel.clone(),
                    auth_interceptor.clone(),
                );
                let haqq_client =
                    HaqqRelayerClient::with_interceptor(block_engine_channel, auth_interceptor);
                Self::start_haqq_event_loop(
                    block_engine_client,
                    haqq_client,
                    block_engine_receiver,
                    auth_client,
                    separate_auth_url,
                    keypair,
                    refresh_token,
                    shared_access_token,
                    exit,
                    aoi_cache_ttl_s,
                    is_connected_to_block_engine,
                    ofac_addresses,
                    config.revshare_address.clone(),
                    config.forward_all,
                )
                .await
            }
        }
    }

    async fn connect_auth_channel(auth_service_url: &str) -> BlockEngineResult<Channel> {
        let auth_endpoint = Self::build_endpoint(auth_service_url, true)?;
        timeout(CONNECT_TIMEOUT, auth_endpoint.connect())
            .await
            .map_err(|_| {
                BlockEngineError::AuthServiceFailure("auth connect timed out".to_string())
            })?
            .map_err(|e| BlockEngineError::AuthServiceFailure(e.to_string()))
    }

    fn token_expiration(token: &Token) -> BlockEngineResult<SystemTime> {
        let ts = token.expires_at_utc.as_ref().ok_or_else(|| {
            BlockEngineError::AuthServiceFailure("auth token is missing expires_at_utc".to_string())
        })?;
        SystemTime::try_from(ts.clone()).map_err(|e| {
            BlockEngineError::AuthServiceFailure(format!("invalid token expiration timestamp: {e}"))
        })
    }

    /// Starts the bi-directional packet stream.
    /// The relayer will send heartbeats and packets to the block engine.
    /// The block engine will send heartbeats back to the relayer.
    /// If there's a missed heartbeat or any issues responding to each other, they'll disconnect and
    /// try to re-establish connection
    #[allow(clippy::too_many_arguments)]
    async fn start_event_loop(
        mut client: BlockEngineRelayerClient<InterceptedService<Channel, AuthInterceptor>>,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        auth_client: AuthServiceClient<Channel>,
        separate_auth_url: Option<String>,
        keypair: &Arc<Keypair>,
        refresh_token: Token,
        shared_access_token: Arc<Mutex<Token>>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
        revshare_address: Option<String>,
        forward_all: bool,
    ) -> BlockEngineResult<()> {
        let subscribe_aoi_stream = timeout(
            RPC_TIMEOUT,
            client.subscribe_accounts_of_interest(AccountsOfInterestRequest {}),
        )
        .await
        .map_err(|_| BlockEngineError::BlockEngineFailure("subscribe_aoi timed out".to_string()))?
        .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;
        let subscribe_poi_stream = timeout(
            RPC_TIMEOUT,
            client.subscribe_programs_of_interest(ProgramsOfInterestRequest {}),
        )
        .await
        .map_err(|_| BlockEngineError::BlockEngineFailure("subscribe_poi timed out".to_string()))?
        .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;

        let (block_engine_packet_sender, block_engine_packet_receiver) =
            channel(Self::BLOCK_ENGINE_PACKET_QUEUE_CAPACITY);
        let response_stream = timeout(
            RPC_TIMEOUT,
            client.start_expiring_packet_stream(ReceiverStream::new(block_engine_packet_receiver)),
        )
        .await
        .map_err(|_| {
            BlockEngineError::BlockEngineFailure(
                "start_expiring_packet_stream timed out".to_string(),
            )
        })?
        .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;

        Self::handle_packet_stream(
            block_engine_packet_sender,
            response_stream,
            block_engine_receiver,
            subscribe_aoi_stream,
            subscribe_poi_stream,
            auth_client,
            separate_auth_url,
            keypair,
            refresh_token,
            shared_access_token,
            exit,
            aoi_cache_ttl_s,
            is_connected_to_block_engine,
            ofac_addresses,
            revshare_address,
            forward_all,
        )
        .await
    }

    /// Starts the partner-router HAQQ stream (uses BlockEngineRelayer for AOI/POI interest updates
    /// and HaqqRelayer.CreateStream for outbound packet delivery).
    #[allow(clippy::too_many_arguments)]
    async fn start_haqq_event_loop(
        mut interest_client: BlockEngineRelayerClient<InterceptedService<Channel, AuthInterceptor>>,
        mut haqq_client: HaqqRelayerClient<InterceptedService<Channel, AuthInterceptor>>,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        auth_client: AuthServiceClient<Channel>,
        separate_auth_url: Option<String>,
        keypair: &Arc<Keypair>,
        refresh_token: Token,
        shared_access_token: Arc<Mutex<Token>>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
        revshare_address: Option<String>,
        forward_all: bool,
    ) -> BlockEngineResult<()> {
        let subscribe_aoi_stream = timeout(
            RPC_TIMEOUT,
            interest_client.subscribe_accounts_of_interest(AccountsOfInterestRequest {}),
        )
        .await
        .map_err(|_| BlockEngineError::BlockEngineFailure("subscribe_aoi timed out".to_string()))?
        .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;
        let subscribe_poi_stream = timeout(
            RPC_TIMEOUT,
            interest_client.subscribe_programs_of_interest(ProgramsOfInterestRequest {}),
        )
        .await
        .map_err(|_| BlockEngineError::BlockEngineFailure("subscribe_poi timed out".to_string()))?
        .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;

        let (haqq_packet_sender, haqq_packet_receiver) =
            channel(Self::BLOCK_ENGINE_PACKET_QUEUE_CAPACITY);
        let (stream_result_sender, stream_result_receiver) = channel(1);
        let _stream_task = AbortOnDrop(tokio::spawn(async move {
            let result = haqq_client
                .create_stream(ReceiverStream::new(haqq_packet_receiver))
                .await
                .map(|_| ())
                .map_err(|e| e.to_string());
            let _ = stream_result_sender.send(result).await;
        }));

        Self::handle_haqq_packet_stream(
            haqq_packet_sender,
            stream_result_receiver,
            block_engine_receiver,
            subscribe_aoi_stream,
            subscribe_poi_stream,
            auth_client,
            separate_auth_url,
            keypair,
            refresh_token,
            shared_access_token,
            exit,
            aoi_cache_ttl_s,
            is_connected_to_block_engine,
            ofac_addresses,
            revshare_address,
            forward_all,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_packet_stream(
        block_engine_packet_sender: Sender<PacketBatchUpdate>,
        response_stream: Response<Streaming<StartExpiringPacketStreamResponse>>,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        subscribe_aoi_stream: Response<Streaming<AccountsOfInterestUpdate>>,
        subscribe_poi_stream: Response<Streaming<ProgramsOfInterestUpdate>>,
        auth_client: AuthServiceClient<Channel>,
        separate_auth_url: Option<String>,
        keypair: &Arc<Keypair>,
        refresh_token: Token,
        shared_access_token: Arc<Mutex<Token>>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
        revshare_address: Option<String>,
        forward_all: bool,
    ) -> BlockEngineResult<()> {
        let mut aoi_stream = subscribe_aoi_stream.into_inner();
        let mut poi_stream = subscribe_poi_stream.into_inner();
        let mut packet_response_stream = response_stream.into_inner();

        // drain all stale buffered packets before streaming to the block engine
        for _ in 0..block_engine_receiver.max_capacity() {
            if block_engine_receiver.try_recv().is_err() {
                break;
            }
        }

        is_connected_to_block_engine.store(true, Ordering::Relaxed);

        let cache_cap = if forward_all { 0 } else { 1_024 };
        let mut accounts_of_interest: TimedCache<Pubkey, u8> =
            TimedCache::with_lifespan_and_capacity(aoi_cache_ttl_s, cache_cap);
        let mut aoi_wildcard = false;

        let mut programs_of_interest: TimedCache<Pubkey, u8> =
            TimedCache::with_lifespan_and_capacity(aoi_cache_ttl_s, cache_cap);
        let mut poi_wildcard = false;

        let mut stats = BlockEngineStats::default();

        let mut heartbeat_interval = interval(Duration::from_millis(500));
        heartbeat_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut metrics_interval = interval(Duration::from_secs(1));
        metrics_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        let (mut auth_events_rx, _auth_refresh_task) = Self::spawn_auth_refresh_task(
            auth_client,
            separate_auth_url,
            keypair.clone(),
            refresh_token,
            shared_access_token,
            exit.clone(),
        )?;

        let mut heartbeat_count = 0u64;
        let mut consecutive_hb_full = 0u32;
        let mut last_server_heartbeat = Instant::now();
        while !exit.load(Ordering::Relaxed) {
            select! {
                _ = heartbeat_interval.tick() => {
                    trace!("sending heartbeat");

                    let now = Instant::now();

                    if Self::check_and_send_heartbeat(
                        &block_engine_packet_sender,
                        heartbeat_count,
                        &mut consecutive_hb_full,
                    )? {
                        stats.heartbeat_elapsed_us += now.elapsed().as_micros() as u64;
                        stats.heartbeat_count += 1;
                        heartbeat_count += 1;
                    }
                }
                maybe_response = packet_response_stream.message() => {
                    match maybe_response {
                        Ok(Some(resp)) => {
                            if resp.heartbeat.is_some() {
                                last_server_heartbeat = Instant::now();
                                stats.server_heartbeat_count += 1;
                            }
                        }
                        Ok(None) => {
                            return Err(BlockEngineError::BlockEngineFailure(
                                "block engine packet stream closed by server".to_string(),
                            ));
                        }
                        Err(e) => {
                            return Err(BlockEngineError::BlockEngineFailure(format!(
                                "block engine packet stream error: {e}"
                            )));
                        }
                    }
                }
                maybe_aoi = aoi_stream.message() => {
                    trace!("received aoi message");

                    let now = Instant::now();

                    let num_pubkeys = Self::handle_aoi(
                        maybe_aoi,
                        &mut accounts_of_interest,
                        &mut aoi_wildcard,
                        forward_all,
                    )?;

                    stats.aoi_update_elapsed_us += now.elapsed().as_micros() as u64;
                    stats.aoi_update_count += 1;
                    stats.aoi_accounts_received += num_pubkeys as u64;
                }
                maybe_poi = poi_stream.message() => {
                    trace!("received poi message");

                    let now = Instant::now();

                    let num_pubkeys = Self::handle_poi(
                        maybe_poi,
                        &mut programs_of_interest,
                        &mut poi_wildcard,
                        forward_all,
                    )?;

                    stats.poi_update_elapsed_us += now.elapsed().as_micros() as u64;
                    stats.poi_update_count += 1;
                    stats.poi_accounts_received += num_pubkeys as u64;
                }
                block_engine_batches = block_engine_receiver.recv() => {
                    trace!("received block engine batches");
                    let Some(block_engine_batches) = block_engine_batches else {
                        if exit.load(Ordering::Relaxed) {
                            return Ok(());
                        }
                        return Err(BlockEngineError::BlockEngineFailure("block engine packet receiver disconnected".to_string()));
                    };

                    let now = Instant::now();

                    let num_packets: u64 = block_engine_batches.banking_packet_batch.iter().map(|b|b.len() as u64).sum::<u64>();
                    stats.num_packets_received += num_packets;

                    let effective_forward_all = forward_all || aoi_wildcard || poi_wildcard;
                    let (filtered_batches, votes_filtered) = Self::filter_packets(
                        block_engine_batches,
                        &mut accounts_of_interest,
                        &mut programs_of_interest,
                        ofac_addresses,
                        revshare_address.as_deref(),
                        effective_forward_all,
                    );
                    stats.num_votes_filtered += votes_filtered;
                    stats.packet_filter_elapsed_us += now.elapsed().as_micros() as u64;

                    if !filtered_batches.is_empty() {
                        let now = Instant::now();
                        let packet_forward_count = Self::forward_packets(&block_engine_packet_sender, filtered_batches)?;
                        stats.packet_forward_count += packet_forward_count as u64;
                        stats.packet_forward_elapsed_us += now.elapsed().as_micros() as u64;
                    }
                }
                maybe_auth_event = auth_events_rx.recv() => {
                    match maybe_auth_event {
                        Some(Ok(elapsed_us)) => {
                            stats.auth_refresh_count += 1;
                            stats.refresh_auth_elapsed_us += elapsed_us;
                        }
                        Some(Err(e)) => return Err(e),
                        None => {
                            return Err(BlockEngineError::AuthServiceFailure(
                                "auth refresh task exited unexpectedly".to_string(),
                            ));
                        }
                    }
                }
                rx = metrics_interval.tick() => {
                    trace!("flushing metrics");
                    stats.metrics_delay_us += rx.elapsed().as_micros() as u64;

                    if last_server_heartbeat.elapsed() > SERVER_HEARTBEAT_TIMEOUT {
                        return Err(BlockEngineError::BlockEngineFailure(format!(
                            "no server heartbeat received for {:?}",
                            last_server_heartbeat.elapsed()
                        )));
                    }

                    let flush_start = Instant::now();
                    accounts_of_interest.flush();
                    programs_of_interest.flush();

                    stats.flush_elapsed_us += flush_start.elapsed().as_micros() as u64;
                    stats.accounts_of_interest_len = accounts_of_interest.cache_size() as u64;
                    stats.programs_of_interest_len = programs_of_interest.cache_size() as u64;

                    stats.report();
                    stats = BlockEngineStats::default();
                }
            }

            let queued = (Self::BLOCK_ENGINE_PACKET_QUEUE_CAPACITY
                - block_engine_packet_sender.capacity()) as u64;
            stats.block_engine_packet_sender_len = stats.block_engine_packet_sender_len.max(queued);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_haqq_packet_stream(
        haqq_packet_sender: Sender<HaqqPacketBatchUpdate>,
        mut haqq_stream_result_receiver: Receiver<Result<(), String>>,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        subscribe_aoi_stream: Response<Streaming<AccountsOfInterestUpdate>>,
        subscribe_poi_stream: Response<Streaming<ProgramsOfInterestUpdate>>,
        auth_client: AuthServiceClient<Channel>,
        separate_auth_url: Option<String>,
        keypair: &Arc<Keypair>,
        refresh_token: Token,
        shared_access_token: Arc<Mutex<Token>>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
        revshare_address: Option<String>,
        forward_all: bool,
    ) -> BlockEngineResult<()> {
        let mut aoi_stream = subscribe_aoi_stream.into_inner();
        let mut poi_stream = subscribe_poi_stream.into_inner();

        for _ in 0..block_engine_receiver.max_capacity() {
            if block_engine_receiver.try_recv().is_err() {
                break;
            }
        }

        is_connected_to_block_engine.store(true, Ordering::Relaxed);

        let cache_cap = if forward_all { 0 } else { 1_024 };
        let mut accounts_of_interest: TimedCache<Pubkey, u8> =
            TimedCache::with_lifespan_and_capacity(aoi_cache_ttl_s, cache_cap);
        let mut aoi_wildcard = false;

        let mut programs_of_interest: TimedCache<Pubkey, u8> =
            TimedCache::with_lifespan_and_capacity(aoi_cache_ttl_s, cache_cap);
        let mut poi_wildcard = false;

        let mut stats = BlockEngineStats::default();

        let mut metrics_interval = interval(Duration::from_secs(1));
        metrics_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        let (mut auth_events_rx, _auth_refresh_task) = Self::spawn_auth_refresh_task(
            auth_client,
            separate_auth_url,
            keypair.clone(),
            refresh_token,
            shared_access_token,
            exit.clone(),
        )?;

        let mut queue_full_since: Option<Instant> = None;
        while !exit.load(Ordering::Relaxed) {
            select! {
                maybe_stream_result = haqq_stream_result_receiver.recv() => {
                    return match maybe_stream_result {
                        Some(Ok(())) => Err(BlockEngineError::BlockEngineFailure(
                            "haqq packet stream closed".to_string(),
                        )),
                        Some(Err(e)) => Err(BlockEngineError::BlockEngineFailure(format!(
                            "haqq packet stream failed: {e}"
                        ))),
                        None => Err(BlockEngineError::BlockEngineFailure(
                            "haqq packet stream result channel closed".to_string(),
                        )),
                    };
                }
                maybe_aoi = aoi_stream.message() => {
                    trace!("received haqq aoi message");

                    let now = Instant::now();

                    let num_pubkeys = Self::handle_aoi(
                        maybe_aoi,
                        &mut accounts_of_interest,
                        &mut aoi_wildcard,
                        forward_all,
                    )?;

                    stats.aoi_update_elapsed_us += now.elapsed().as_micros() as u64;
                    stats.aoi_update_count += 1;
                    stats.aoi_accounts_received += num_pubkeys as u64;
                }
                maybe_poi = poi_stream.message() => {
                    trace!("received haqq poi message");

                    let now = Instant::now();

                    let num_pubkeys = Self::handle_poi(
                        maybe_poi,
                        &mut programs_of_interest,
                        &mut poi_wildcard,
                        forward_all,
                    )?;

                    stats.poi_update_elapsed_us += now.elapsed().as_micros() as u64;
                    stats.poi_update_count += 1;
                    stats.poi_accounts_received += num_pubkeys as u64;
                }
                block_engine_batches = block_engine_receiver.recv() => {
                    trace!("received haqq batches");
                    let Some(block_engine_batches) = block_engine_batches else {
                        if exit.load(Ordering::Relaxed) {
                            return Ok(());
                        }
                        return Err(BlockEngineError::BlockEngineFailure("block engine packet receiver disconnected".to_string()));
                    };

                    let now = Instant::now();

                    let num_packets: u64 = block_engine_batches.banking_packet_batch.iter().map(|b|b.len() as u64).sum::<u64>();
                    stats.num_packets_received += num_packets;

                    let effective_forward_all = forward_all || aoi_wildcard || poi_wildcard;
                    let (filtered_updates, votes_filtered) = Self::filter_haqq_packets(
                        block_engine_batches,
                        &mut accounts_of_interest,
                        &mut programs_of_interest,
                        ofac_addresses,
                        revshare_address.as_deref(),
                        effective_forward_all,
                    );
                    stats.num_votes_filtered += votes_filtered;
                    stats.packet_filter_elapsed_us += now.elapsed().as_micros() as u64;

                    if !filtered_updates.is_empty() {
                        let now = Instant::now();
                        let (packet_forward_count, dropped_count) =
                            Self::forward_haqq_packets(&haqq_packet_sender, filtered_updates)?;
                        if packet_forward_count > 0 || haqq_packet_sender.capacity() > 0 {
                            queue_full_since = None;
                        } else if dropped_count > 0 {
                            queue_full_since.get_or_insert_with(Instant::now);
                        }
                        stats.packet_forward_count += packet_forward_count as u64;
                        stats.packet_forward_elapsed_us += now.elapsed().as_micros() as u64;
                    }
                }
                maybe_auth_event = auth_events_rx.recv() => {
                    match maybe_auth_event {
                        Some(Ok(elapsed_us)) => {
                            stats.auth_refresh_count += 1;
                            stats.refresh_auth_elapsed_us += elapsed_us;
                        }
                        Some(Err(e)) => return Err(e),
                        None => {
                            return Err(BlockEngineError::AuthServiceFailure(
                                "auth refresh task exited unexpectedly".to_string(),
                            ));
                        }
                    }
                }
                rx = metrics_interval.tick() => {
                    trace!("flushing haqq metrics");
                    stats.metrics_delay_us += rx.elapsed().as_micros() as u64;

                    if haqq_packet_sender.capacity() > 0 {
                        queue_full_since = None;
                    } else if let Some(full_since) = queue_full_since {
                        if full_since.elapsed() >= MAX_HAQQ_FULL_STALL {
                            return Err(BlockEngineError::BlockEngineFailure(format!(
                                "haqq outbound packet queue stalled full for {:?}",
                                full_since.elapsed()
                            )));
                        }
                    }

                    let flush_start = Instant::now();
                    accounts_of_interest.flush();
                    programs_of_interest.flush();

                    stats.flush_elapsed_us += flush_start.elapsed().as_micros() as u64;
                    stats.accounts_of_interest_len = accounts_of_interest.cache_size() as u64;
                    stats.programs_of_interest_len = programs_of_interest.cache_size() as u64;

                    stats.report();
                    stats = BlockEngineStats::default();
                }
            }

            let queued =
                (Self::BLOCK_ENGINE_PACKET_QUEUE_CAPACITY - haqq_packet_sender.capacity()) as u64;
            stats.block_engine_packet_sender_len = stats.block_engine_packet_sender_len.max(queued);
        }
        Ok(())
    }

    fn compute_refresh_deadline(token: &Token, label: &str) -> BlockEngineResult<Instant> {
        let exp = Self::token_expiration(token)?;
        let now = Instant::now();
        match exp.duration_since(SystemTime::now()) {
            Ok(remaining) if remaining > AUTH_REFRESH_LEAD * 2 => {
                Ok(now + (remaining - AUTH_REFRESH_LEAD))
            }
            Ok(remaining) if remaining > Duration::from_secs(2) => Ok(now + remaining / 2),
            Ok(_) | Err(_) => {
                warn!("newly received {label} appears expired relative to local clock (possible clock skew); retrying in {MIN_AUTH_REFRESH_COOLDOWN:?}");
                Ok(now + MIN_AUTH_REFRESH_COOLDOWN)
            }
        }
    }

    fn spawn_auth_refresh_task(
        mut auth_client: AuthServiceClient<Channel>,
        separate_auth_url: Option<String>,
        keypair: Arc<Keypair>,
        mut refresh_token: Token,
        shared_access_token: Arc<Mutex<Token>>,
        exit: Arc<AtomicBool>,
    ) -> BlockEngineResult<(Receiver<BlockEngineResult<u64>>, AbortOnDrop)> {
        let mut access_refresh_at = {
            let token = shared_access_token.lock().unwrap();
            Self::compute_refresh_deadline(&token, "access_token")?
        };
        let mut refresh_reauth_at =
            Self::compute_refresh_deadline(&refresh_token, "refresh_token")?;

        let (tx, rx) = channel(4);
        let handle = tokio::spawn(async move {
            while !exit.load(Ordering::Relaxed) {
                let next_deadline = access_refresh_at.min(refresh_reauth_at);
                if let Some(wait) = next_deadline.checked_duration_since(Instant::now()) {
                    sleep_or_exit(wait, &exit).await;
                }
                if exit.load(Ordering::Relaxed) {
                    break;
                }
                let start = Instant::now();
                match Self::maybe_refresh_auth_monotonic(
                    &mut auth_client,
                    separate_auth_url.as_deref(),
                    &keypair,
                    &mut refresh_token,
                    &shared_access_token,
                    &mut access_refresh_at,
                    &mut refresh_reauth_at,
                )
                .await
                {
                    Ok(true) => {
                        let _ = tx.send(Ok(start.elapsed().as_micros() as u64)).await;
                    }
                    Ok(false) => {}
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        break;
                    }
                }
            }
        });
        Ok((rx, AbortOnDrop(handle)))
    }

    async fn reauth_with_reconnect(
        auth_client: &mut AuthServiceClient<Channel>,
        separate_auth_url: Option<&str>,
        keypair: &Arc<Keypair>,
    ) -> BlockEngineResult<(Token, Token)> {
        match Self::auth(auth_client, keypair).await {
            Ok(tokens) => Ok(tokens),
            Err(first_err) => {
                let Some(url) = separate_auth_url else {
                    return Err(first_err);
                };
                warn!(
                    "separate auth channel re-auth failed ({first_err}); reconnecting auth channel"
                );
                let fresh_ch = Self::connect_auth_channel(url).await?;
                *auth_client = AuthServiceClient::new(fresh_ch);
                Self::auth(auth_client, keypair).await
            }
        }
    }

    /// Refresh authentication tokens based on monotonic deadlines so NTP jumps / clock skew
    /// cannot starve or spin token refresh, and run off the main select! loop.
    async fn maybe_refresh_auth_monotonic(
        auth_client: &mut AuthServiceClient<Channel>,
        separate_auth_url: Option<&str>,
        keypair: &Arc<Keypair>,
        refresh_token: &mut Token,
        shared_access_token: &Arc<Mutex<Token>>,
        access_refresh_at: &mut Instant,
        refresh_reauth_at: &mut Instant,
    ) -> BlockEngineResult<bool> {
        let now = Instant::now();
        let is_refresh_due = now >= *refresh_reauth_at;
        let is_access_due = now >= *access_refresh_at;

        match (is_refresh_due, is_access_due) {
            (true, _) => {
                let (access_token, new_refresh_token) =
                    Self::reauth_with_reconnect(auth_client, separate_auth_url, keypair).await?;
                *access_refresh_at = Self::compute_refresh_deadline(&access_token, "access_token")?;
                *refresh_reauth_at =
                    Self::compute_refresh_deadline(&new_refresh_token, "refresh_token")?;
                *refresh_token = new_refresh_token;
                *shared_access_token.lock().unwrap() = access_token;
                info!("access and refresh token were refreshed");
                Ok(true)
            }
            (false, true) => {
                let refresh_result = timeout(
                    RPC_TIMEOUT,
                    auth_client.refresh_access_token(RefreshAccessTokenRequest {
                        refresh_token: refresh_token.value.clone(),
                    }),
                )
                .await;

                match refresh_result {
                    Ok(Ok(response)) => {
                        let access_token = response.into_inner().access_token.ok_or_else(|| {
                            BlockEngineError::AuthServiceFailure("missing access token".to_string())
                        })?;
                        *access_refresh_at =
                            Self::compute_refresh_deadline(&access_token, "access_token")?;
                        *shared_access_token.lock().unwrap() = access_token;
                        info!("access token was refreshed");
                        Ok(true)
                    }
                    _ => {
                        warn!("access token refresh failed; falling back to full auth");
                        let (access_token, new_refresh_token) =
                            Self::reauth_with_reconnect(auth_client, separate_auth_url, keypair)
                                .await?;
                        *access_refresh_at =
                            Self::compute_refresh_deadline(&access_token, "access_token")?;
                        *refresh_reauth_at =
                            Self::compute_refresh_deadline(&new_refresh_token, "refresh_token")?;
                        *refresh_token = new_refresh_token;
                        *shared_access_token.lock().unwrap() = access_token;
                        info!("access and refresh token were refreshed via full auth");
                        Ok(true)
                    }
                }
            }
            (false, false) => Ok(false),
        }
    }

    fn handle_aoi(
        maybe_msg: Result<Option<AccountsOfInterestUpdate>, Status>,
        accounts_of_interest: &mut TimedCache<Pubkey, u8>,
        aoi_wildcard: &mut bool,
        forward_all: bool,
    ) -> BlockEngineResult<usize> {
        match maybe_msg {
            Ok(Some(aoi_update)) => {
                *aoi_wildcard = aoi_update.accounts.iter().any(|a| a.trim() == "*");
                if forward_all {
                    return Ok(aoi_update.accounts.len());
                }
                let pubkeys: Vec<Pubkey> = aoi_update
                    .accounts
                    .iter()
                    .filter_map(|a| Pubkey::from_str(a.trim()).ok())
                    .collect();

                let num_pubkeys = pubkeys.len();

                pubkeys.into_iter().for_each(|pubkey| {
                    accounts_of_interest.cache_set(pubkey, 0);
                });

                Ok(num_pubkeys)
            }
            Ok(None) => Err(BlockEngineError::BlockEngineFailure(
                "aoi updates disconnected".to_string(),
            )),
            Err(e) => Err(BlockEngineError::BlockEngineFailure(e.to_string())),
        }
    }

    fn handle_poi(
        maybe_msg: Result<Option<ProgramsOfInterestUpdate>, Status>,
        programs_of_interest: &mut TimedCache<Pubkey, u8>,
        poi_wildcard: &mut bool,
        forward_all: bool,
    ) -> BlockEngineResult<usize> {
        match maybe_msg {
            Ok(Some(poi_update)) => {
                *poi_wildcard = poi_update.programs.iter().any(|a| a.trim() == "*");
                if forward_all {
                    return Ok(poi_update.programs.len());
                }
                let pubkeys: Vec<Pubkey> = poi_update
                    .programs
                    .iter()
                    .filter_map(|a| Pubkey::from_str(a.trim()).ok())
                    .collect();

                let num_pubkeys = pubkeys.len();

                pubkeys.into_iter().for_each(|pubkey| {
                    programs_of_interest.cache_set(pubkey, 0);
                });

                Ok(num_pubkeys)
            }
            Ok(None) => Err(BlockEngineError::BlockEngineFailure(
                "poi disconnected".to_string(),
            )),
            Err(e) => Err(BlockEngineError::BlockEngineFailure(e.to_string())),
        }
    }

    /// Forwards chunked packet batches without blocking select!, reserving headroom for heartbeats.
    fn forward_packets(
        block_engine_packet_sender: &Sender<PacketBatchUpdate>,
        batches: Vec<ExpiringPacketBatch>,
    ) -> BlockEngineResult<usize> {
        let mut num_packets = 0usize;
        for batch in batches {
            let batch_len = batch.batch.as_ref().map_or(0, |b| b.packets.len());
            if block_engine_packet_sender.capacity() <= HEARTBEAT_HEADROOM {
                debug!("outbound block engine queue near capacity; dropping {batch_len} packets");
                continue;
            }
            match block_engine_packet_sender.try_send(PacketBatchUpdate {
                msg: Some(Msg::Batches(batch)),
            }) {
                Ok(()) => num_packets += batch_len,
                Err(TrySendError::Full(_)) => {
                    debug!("outbound block engine queue full; dropping {batch_len} packets");
                }
                Err(TrySendError::Closed(_)) => {
                    error!("block engine packet stream sender closed");
                    return Err(BlockEngineError::BlockEngineFailure(
                        "error forwarding packets".to_string(),
                    ));
                }
            }
        }
        Ok(num_packets)
    }

    fn forward_haqq_packets(
        haqq_packet_sender: &Sender<HaqqPacketBatchUpdate>,
        updates: Vec<HaqqPacketBatchUpdate>,
    ) -> BlockEngineResult<(usize, usize)> {
        let mut num_packets = 0usize;
        let mut dropped_packets = 0usize;
        for update in updates {
            let batch_len = update
                .batches
                .iter()
                .filter_map(|entry| entry.batch.as_ref())
                .map(|batch| batch.packets.len())
                .sum::<usize>();

            match haqq_packet_sender.try_send(update) {
                Ok(()) => num_packets += batch_len,
                Err(TrySendError::Full(_)) => {
                    dropped_packets += batch_len;
                    debug!("outbound haqq queue full; dropping {batch_len} packets");
                }
                Err(TrySendError::Closed(_)) => {
                    error!("haqq packet stream sender closed");
                    return Err(BlockEngineError::BlockEngineFailure(
                        "error forwarding haqq packets".to_string(),
                    ));
                }
            }
        }
        Ok((num_packets, dropped_packets))
    }

    fn collect_forwardable_packets<T, F>(
        banking_packet_batch: &BankingPacketBatch,
        accounts_of_interest: &mut TimedCache<Pubkey, u8>,
        programs_of_interest: &mut TimedCache<Pubkey, u8>,
        ofac_addresses: &HashSet<Pubkey>,
        forward_all: bool,
        mut convert: F,
    ) -> (Vec<Vec<T>>, u64)
    where
        F: FnMut(PacketRef<'_>) -> Option<(T, usize)>,
    {
        let mut chunks: Vec<Vec<T>> = Vec::new();
        let mut current_chunk: Vec<T> = Vec::new();
        let mut current_chunk_bytes = 0usize;
        let mut votes_filtered = 0u64;

        for batch in banking_packet_batch.iter() {
            for packet in batch {
                if packet.meta().discard() || packet.meta().repair() {
                    continue;
                }
                if packet.meta().is_simple_vote_tx() {
                    votes_filtered += 1;
                    continue;
                }

                let Some(tx) = packet.data(..).and_then(deserialize_transaction) else {
                    continue;
                };
                if is_vote_transaction(&tx) {
                    votes_filtered += 1;
                    continue;
                }

                let is_forwardable =
                    if !ofac_addresses.is_empty() && is_tx_ofac_related(&tx, ofac_addresses) {
                        false
                    } else if forward_all {
                        true
                    } else {
                        is_aoi_in_static_keys(&tx, accounts_of_interest, programs_of_interest)
                    };

                if is_forwardable {
                    if let Some((proto_packet, packet_bytes)) = convert(packet) {
                        if !current_chunk.is_empty()
                            && (current_chunk.len() >= MAX_PACKETS_PER_OUTBOUND_BATCH
                                || current_chunk_bytes.saturating_add(packet_bytes)
                                    > MAX_BYTES_PER_OUTBOUND_BATCH)
                        {
                            chunks.push(std::mem::take(&mut current_chunk));
                            current_chunk_bytes = 0;
                        }
                        current_chunk_bytes = current_chunk_bytes.saturating_add(packet_bytes);
                        current_chunk.push(proto_packet);
                    }
                }
            }
        }

        if !current_chunk.is_empty() {
            chunks.push(current_chunk);
        }

        (chunks, votes_filtered)
    }

    fn filter_packets(
        block_engine_batches: BlockEnginePackets,
        accounts_of_interest: &mut TimedCache<Pubkey, u8>,
        programs_of_interest: &mut TimedCache<Pubkey, u8>,
        ofac_addresses: &HashSet<Pubkey>,
        revshare_address: Option<&str>,
        forward_all: bool,
    ) -> (Vec<ExpiringPacketBatch>, u64) {
        let (chunks, votes_filtered) = Self::collect_forwardable_packets(
            &block_engine_batches.banking_packet_batch,
            accounts_of_interest,
            programs_of_interest,
            ofac_addresses,
            forward_all,
            |packet| {
                let len = packet.meta().size;
                packet_to_proto_packet_with_revshare(packet, revshare_address).map(|p| (p, len))
            },
        );

        let ts = Some(Timestamp::from(block_engine_batches.stamp));
        let batches = chunks
            .into_iter()
            .map(|packets| ExpiringPacketBatch {
                header: Some(Header { ts: ts.clone() }),
                batch: Some(ProtoPacketBatch { packets }),
                expiry_ms: block_engine_batches.expiration,
            })
            .collect();

        (batches, votes_filtered)
    }

    fn filter_haqq_packets(
        block_engine_batches: BlockEnginePackets,
        accounts_of_interest: &mut TimedCache<Pubkey, u8>,
        programs_of_interest: &mut TimedCache<Pubkey, u8>,
        ofac_addresses: &HashSet<Pubkey>,
        revshare_address: Option<&str>,
        forward_all: bool,
    ) -> (Vec<HaqqPacketBatchUpdate>, u64) {
        let (chunks, votes_filtered) = Self::collect_forwardable_packets(
            &block_engine_batches.banking_packet_batch,
            accounts_of_interest,
            programs_of_interest,
            ofac_addresses,
            forward_all,
            |packet| {
                let len = packet.meta().size;
                packet_to_haqq_packet(packet, revshare_address).map(|p| (p, len))
            },
        );

        let updates = chunks
            .into_iter()
            .map(|packets| HaqqPacketBatchUpdate {
                batches: vec![HaqqPacketBatchEntry {
                    batch: Some(HaqqPacketBatch { packets }),
                    expiry_ms: block_engine_batches.expiration as u64,
                }],
            })
            .collect();

        (updates, votes_filtered)
    }

    fn check_and_send_heartbeat(
        block_engine_packet_sender: &Sender<PacketBatchUpdate>,
        heartbeat_count: u64,
        consecutive_full: &mut u32,
    ) -> BlockEngineResult<bool> {
        match block_engine_packet_sender.try_send(PacketBatchUpdate {
            msg: Some(Msg::Heartbeat(Heartbeat {
                count: heartbeat_count,
            })),
        }) {
            Ok(()) => {
                *consecutive_full = 0;
                Ok(true)
            }
            Err(TrySendError::Full(_)) => {
                *consecutive_full += 1;
                if *consecutive_full >= MAX_CONSECUTIVE_FULL_HEARTBEATS {
                    Err(BlockEngineError::BlockEngineFailure(
                        "outbound packet stream stalled (queue full on consecutive heartbeats)"
                            .to_string(),
                    ))
                } else {
                    Ok(false)
                }
            }
            Err(TrySendError::Closed(_)) => {
                error!("error sending heartbeat: stream closed");
                Err(BlockEngineError::BlockEngineFailure(
                    "error sending heartbeat".to_string(),
                ))
            }
        }
    }
}

fn packet_to_haqq_packet(p: PacketRef<'_>, revshare_address: Option<&str>) -> Option<HaqqPacket> {
    Some(HaqqPacket {
        data: p.data(..)?.to_vec(),
        meta: Some(HaqqMeta {
            size: p.meta().size as u64,
            addr: p.meta().addr.to_string(),
            port: p.meta().port as u32,
        }),
        revshare_address: revshare_address.map(str::to_string),
    })
}

fn is_aoi_in_static_keys(
    tx: &VersionedTransaction,
    accounts_of_interest: &mut TimedCache<Pubkey, u8>,
    programs_of_interest: &mut TimedCache<Pubkey, u8>,
) -> bool {
    tx.message
        .static_account_keys()
        .iter()
        .enumerate()
        .any(|(idx, acc)| {
            (tx.message
                .is_maybe_writable_with_reserved_addresses(idx, None::<&HashSet<Pubkey>>)
                && accounts_of_interest.cache_get(acc).is_some())
                || programs_of_interest.cache_get(acc).is_some()
        })
}

#[cfg(test)]
mod tests {
    use std::{
        pin::Pin,
        sync::atomic::AtomicUsize,
        task::{Context, Poll},
    };

    use jito_core::VOTE_PROGRAM_ID;
    use jito_protos::{
        auth::{
            auth_service_server::{AuthService, AuthServiceServer},
            GenerateAuthChallengeResponse, GenerateAuthTokensResponse, RefreshAccessTokenResponse,
        },
        block_engine::block_engine_relayer_server::{BlockEngineRelayer, BlockEngineRelayerServer},
        haqq::haqq_relayer_server::{HaqqRelayer, HaqqRelayerServer},
    };
    use solana_hash::Hash;
    use solana_instruction::{AccountMeta, Instruction};
    use solana_message::{
        v0,
        v1::{self, TransactionConfig},
        VersionedMessage,
    };
    use solana_perf::packet::{
        bytes::Bytes, BytesPacket, Meta, PacketBatch, PacketFlags, PACKET_DATA_SIZE,
    };
    use solana_signature::Signature;
    use solana_transaction::Transaction;
    use tokio_stream::Stream;
    use tonic::transport::Server;

    use super::*;

    /// Wire bytes of a signed v1 transaction that writes to `account`, bigger than a legacy packet.
    fn large_v1_tx_bytes(account: Pubkey) -> Vec<u8> {
        let payer = Keypair::new();
        let message = v1::Message::try_compile_with_config(
            &payer.pubkey(),
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[7; 3_000],
                vec![AccountMeta::new(account, false)],
            )],
            Hash::new_unique(),
            TransactionConfig::empty().with_compute_unit_limit(200_000),
        )
        .unwrap();
        let tx = VersionedTransaction::try_new(VersionedMessage::V1(message), &[&payer]).unwrap();
        let bytes = wincode::serialize(&tx).unwrap();
        assert!(bytes.len() > PACKET_DATA_SIZE);
        bytes
    }

    fn vote_tx_bytes_legacy_with_extra_ix() -> Vec<u8> {
        let payer = Keypair::new();
        let tx = VersionedTransaction::from(Transaction::new_signed_with_payer(
            &[
                Instruction::new_with_bytes(Pubkey::new_unique(), &[1], vec![]),
                Instruction::new_with_bytes(
                    VOTE_PROGRAM_ID,
                    &[2, 3],
                    vec![AccountMeta::new(Pubkey::new_unique(), false)],
                ),
            ],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::new_unique(),
        ));
        wincode::serialize(&tx).unwrap()
    }

    fn vote_tx_bytes_v0() -> Vec<u8> {
        let payer = Keypair::new();
        let msg = v0::Message::try_compile(
            &payer.pubkey(),
            &[Instruction::new_with_bytes(
                VOTE_PROGRAM_ID,
                &[1],
                vec![AccountMeta::new(Pubkey::new_unique(), false)],
            )],
            &[],
            Hash::new_unique(),
        )
        .unwrap();
        let tx = VersionedTransaction::try_new(VersionedMessage::V0(msg), &[&payer]).unwrap();
        wincode::serialize(&tx).unwrap()
    }

    fn vote_tx_bytes_v1() -> Vec<u8> {
        let payer = Keypair::new();
        let msg = v1::Message::try_compile_with_config(
            &payer.pubkey(),
            &[Instruction::new_with_bytes(
                VOTE_PROGRAM_ID,
                &[1],
                vec![AccountMeta::new(Pubkey::new_unique(), false)],
            )],
            Hash::new_unique(),
            TransactionConfig::empty(),
        )
        .unwrap();
        let tx = VersionedTransaction::try_new(VersionedMessage::V1(msg), &[&payer]).unwrap();
        wincode::serialize(&tx).unwrap()
    }

    fn packet_from_bytes(data: &[u8], flags: PacketFlags) -> BytesPacket {
        let mut meta = Meta::default();
        meta.size = data.len();
        meta.flags = flags;
        BytesPacket::new(Bytes::copy_from_slice(data), meta)
    }

    fn block_engine_packets(data: &[u8]) -> BlockEnginePackets {
        BlockEnginePackets {
            banking_packet_batch: Arc::new(vec![PacketBatch::from(vec![packet_from_bytes(
                data,
                PacketFlags::empty(),
            )])]),
            stamp: SystemTime::now(),
            expiration: 30,
        }
    }

    fn interest_caches(
        account: Option<Pubkey>,
    ) -> (TimedCache<Pubkey, u8>, TimedCache<Pubkey, u8>) {
        let mut accounts_of_interest = TimedCache::with_lifespan_and_capacity(300, 1_000);
        if let Some(account) = account {
            accounts_of_interest.cache_set(account, 0);
        }
        (
            accounts_of_interest,
            TimedCache::with_lifespan_and_capacity(300, 1_000),
        )
    }

    #[test]
    fn test_filter_packets_forwards_large_v1_tx_with_revshare() {
        let account = Pubkey::new_unique();
        let data = large_v1_tx_bytes(account);
        let ofac = HashSet::new();

        // account of interest touched -> forwarded unchanged with revshare metadata
        let (mut aoi, mut poi) = interest_caches(Some(account));
        let (batches, votes_filtered) = BlockEngineRelayerHandler::filter_packets(
            block_engine_packets(&data),
            &mut aoi,
            &mut poi,
            &ofac,
            Some("RevShareWallet1111111111111111111111111111"),
            false,
        );
        assert_eq!(votes_filtered, 0);
        assert_eq!(batches.len(), 1);
        let packets = batches[0].batch.as_ref().unwrap().packets.clone();
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].data, data);
        assert_eq!(
            packets[0].revshare_address,
            "RevShareWallet1111111111111111111111111111"
        );
        assert_eq!(
            packets[0].meta.as_ref().unwrap().revshare_address,
            "RevShareWallet1111111111111111111111111111"
        );

        // nothing of interest -> dropped
        let (mut aoi, mut poi) = interest_caches(None);
        let (batches, _) = BlockEngineRelayerHandler::filter_packets(
            block_engine_packets(&data),
            &mut aoi,
            &mut poi,
            &ofac,
            None,
            false,
        );
        assert!(batches.is_empty());

        // forward_all -> forwarded, unless OFAC-related
        let (batches, _) = BlockEngineRelayerHandler::filter_packets(
            block_engine_packets(&data),
            &mut aoi,
            &mut poi,
            &ofac,
            None,
            true,
        );
        assert_eq!(batches.len(), 1);

        let ofac = HashSet::from([account]);
        let (batches, _) = BlockEngineRelayerHandler::filter_packets(
            block_engine_packets(&data),
            &mut aoi,
            &mut poi,
            &ofac,
            None,
            true,
        );
        assert!(batches.is_empty());
    }

    #[test]
    fn test_filter_packets_drops_all_vote_types_and_repair() {
        let account = Pubkey::new_unique();
        let valid_v1 = large_v1_tx_bytes(account);
        let legacy_vote = vote_tx_bytes_legacy_with_extra_ix();
        let v0_vote = vote_tx_bytes_v0();
        let v1_vote = vote_tx_bytes_v1();

        let packets = vec![
            packet_from_bytes(&valid_v1, PacketFlags::SIMPLE_VOTE_TX),
            packet_from_bytes(&valid_v1, PacketFlags::REPAIR),
            packet_from_bytes(&valid_v1, PacketFlags::DISCARD),
            packet_from_bytes(&legacy_vote, PacketFlags::empty()),
            packet_from_bytes(&v0_vote, PacketFlags::empty()),
            packet_from_bytes(&v1_vote, PacketFlags::empty()),
            packet_from_bytes(&valid_v1, PacketFlags::empty()),
        ];

        let batch = BlockEnginePackets {
            banking_packet_batch: Arc::new(vec![PacketBatch::from(packets)]),
            stamp: SystemTime::now(),
            expiration: 30,
        };
        let (mut aoi, mut poi) = interest_caches(None);
        let (batches, votes_filtered) = BlockEngineRelayerHandler::filter_packets(
            batch,
            &mut aoi,
            &mut poi,
            &HashSet::new(),
            Some("revshare"),
            true,
        );
        assert_eq!(votes_filtered, 4);
        assert_eq!(batches.len(), 1);
        let forwarded = &batches[0].batch.as_ref().unwrap().packets;
        assert_eq!(forwarded.len(), 1);
        assert_eq!(forwarded[0].data, valid_v1);
        assert_eq!(forwarded[0].revshare_address, "revshare");
    }

    #[test]
    fn test_handle_aoi_and_poi_wildcard() {
        let mut aoi = TimedCache::with_lifespan_and_capacity(300, 100);
        let mut poi = TimedCache::with_lifespan_and_capacity(300, 100);
        let mut aoi_wildcard = false;
        let mut poi_wildcard = false;

        let count = BlockEngineRelayerHandler::handle_poi(
            Ok(Some(ProgramsOfInterestUpdate {
                programs: vec!["*".to_string()],
            })),
            &mut poi,
            &mut poi_wildcard,
            false,
        )
        .unwrap();
        assert_eq!(count, 0);
        assert!(poi_wildcard);

        let specific = Pubkey::new_unique();
        let count = BlockEngineRelayerHandler::handle_poi(
            Ok(Some(ProgramsOfInterestUpdate {
                programs: vec![specific.to_string()],
            })),
            &mut poi,
            &mut poi_wildcard,
            false,
        )
        .unwrap();
        assert_eq!(count, 1);
        assert!(!poi_wildcard);
        assert!(poi.cache_get(&specific).is_some());

        // When forward_all=true, handle_poi skips populating the cache map.
        let mut empty_poi = TimedCache::with_lifespan_and_capacity(300, 0);
        BlockEngineRelayerHandler::handle_poi(
            Ok(Some(ProgramsOfInterestUpdate {
                programs: vec![specific.to_string()],
            })),
            &mut empty_poi,
            &mut poi_wildcard,
            true,
        )
        .unwrap();
        assert_eq!(empty_poi.cache_size(), 0);

        BlockEngineRelayerHandler::handle_aoi(
            Ok(Some(AccountsOfInterestUpdate {
                accounts: vec!["*".to_string()],
            })),
            &mut aoi,
            &mut aoi_wildcard,
            false,
        )
        .unwrap();
        assert!(aoi_wildcard);
    }

    #[test]
    fn test_forward_packets_reserves_heartbeat_headroom_and_stall_threshold() {
        let (tx, _rx) = channel(HEARTBEAT_HEADROOM + 2);
        let mk_batch = || ExpiringPacketBatch {
            header: None,
            batch: Some(ProtoPacketBatch {
                packets: vec![jito_protos::packet::Packet::default()],
            }),
            expiry_ms: 30,
        };

        // Only 2 batches should be enqueued; remaining capacity stays reserved for heartbeats.
        let forwarded = BlockEngineRelayerHandler::forward_packets(
            &tx,
            vec![mk_batch(), mk_batch(), mk_batch(), mk_batch()],
        )
        .unwrap();
        assert_eq!(forwarded, 2);
        assert_eq!(tx.capacity(), HEARTBEAT_HEADROOM);

        // Heartbeat still succeeds during packet burst.
        let mut consecutive_full = 0;
        assert!(
            BlockEngineRelayerHandler::check_and_send_heartbeat(&tx, 1, &mut consecutive_full)
                .unwrap()
        );
        assert_eq!(consecutive_full, 0);

        // Fill remaining slots to simulate a genuinely stalled transport.
        while tx.try_send(PacketBatchUpdate { msg: None }).is_ok() {}
        for expected in 1..MAX_CONSECUTIVE_FULL_HEARTBEATS {
            assert!(!BlockEngineRelayerHandler::check_and_send_heartbeat(
                &tx,
                2,
                &mut consecutive_full
            )
            .unwrap());
            assert_eq!(consecutive_full, expected);
        }
        assert!(
            BlockEngineRelayerHandler::check_and_send_heartbeat(&tx, 2, &mut consecutive_full)
                .is_err()
        );
    }

    #[test]
    fn test_filter_packets_chunks_large_bursts() {
        let data = large_v1_tx_bytes(Pubkey::new_unique());
        let packets: Vec<BytesPacket> = (0..150)
            .map(|_| packet_from_bytes(&data, PacketFlags::empty()))
            .collect();
        let batch = BlockEnginePackets {
            banking_packet_batch: Arc::new(vec![PacketBatch::from(packets)]),
            stamp: SystemTime::now(),
            expiration: 30,
        };
        let (mut aoi, mut poi) = interest_caches(None);
        let (batches, _) = BlockEngineRelayerHandler::filter_packets(
            batch,
            &mut aoi,
            &mut poi,
            &HashSet::new(),
            None,
            true,
        );
        assert!(batches.len() >= 2);
        let mut total = 0usize;
        for b in &batches {
            let pkts = &b.batch.as_ref().unwrap().packets;
            assert!(!pkts.is_empty());
            assert!(pkts.len() <= MAX_PACKETS_PER_OUTBOUND_BATCH);
            let bytes: usize = pkts.iter().map(|p| p.data.len()).sum();
            assert!(bytes <= MAX_BYTES_PER_OUTBOUND_BATCH);
            total += pkts.len();
        }
        assert_eq!(total, 150);
    }

    #[test]
    fn test_filter_haqq_packets_forwards_large_v1_tx() {
        let account = Pubkey::new_unique();
        let data = large_v1_tx_bytes(account);
        let (mut aoi, mut poi) = interest_caches(Some(account));

        let (updates, votes_filtered) = BlockEngineRelayerHandler::filter_haqq_packets(
            block_engine_packets(&data),
            &mut aoi,
            &mut poi,
            &HashSet::new(),
            Some("revshare"),
            false,
        );
        assert_eq!(votes_filtered, 0);
        assert_eq!(updates.len(), 1);
        let packets = &updates[0].batches[0].batch.as_ref().unwrap().packets;
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].data, data);
        assert_eq!(packets[0].meta.as_ref().unwrap().size, data.len() as u64);
        assert_eq!(packets[0].revshare_address.as_deref(), Some("revshare"));
    }

    struct TcpListenerStream(tokio::net::TcpListener);

    impl Stream for TcpListenerStream {
        type Item = std::io::Result<tokio::net::TcpStream>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.0.poll_accept(cx) {
                Poll::Ready(Ok((stream, _))) => Poll::Ready(Some(Ok(stream))),
                Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    fn make_token(value: &str, ttl_secs: i64) -> Option<Token> {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        Some(Token {
            value: value.to_string(),
            expires_at_utc: Some(Timestamp {
                seconds: now + ttl_secs,
                nanos: 0,
            }),
        })
    }

    fn open_stream<T: Send + 'static>(first: T) -> ReceiverStream<Result<T, Status>> {
        let (tx, rx) = channel(4);
        tokio::spawn(async move {
            let _ = tx.send(Ok(first)).await;
            std::future::pending::<()>().await;
        });
        ReceiverStream::new(rx)
    }

    struct MockRouterAuth;

    #[tonic::async_trait]
    impl AuthService for MockRouterAuth {
        async fn generate_auth_challenge(
            &self,
            req: tonic::Request<GenerateAuthChallengeRequest>,
        ) -> Result<Response<GenerateAuthChallengeResponse>, Status> {
            let inner = req.into_inner();
            if inner.role != Role::Relayer as i32 {
                return Err(Status::invalid_argument("Role must be RELAYER."));
            }
            Pubkey::try_from(inner.pubkey.as_slice())
                .map_err(|_| Status::invalid_argument("Pubkey must be 32 bytes."))?;
            Ok(Response::new(GenerateAuthChallengeResponse {
                challenge: "test-challenge".to_string(),
            }))
        }

        async fn generate_auth_tokens(
            &self,
            req: tonic::Request<GenerateAuthTokensRequest>,
        ) -> Result<Response<GenerateAuthTokensResponse>, Status> {
            let inner = req.into_inner();
            let pubkey = Pubkey::try_from(inner.client_pubkey.as_slice())
                .map_err(|_| Status::invalid_argument("Client pubkey must be 32 bytes."))?;
            let expected = format!("{pubkey}-test-challenge");
            if inner.challenge != expected {
                return Err(Status::permission_denied("Auth challenge does not match."));
            }
            let sig = Signature::try_from(inner.signed_challenge.as_slice())
                .map_err(|_| Status::invalid_argument("Signed challenge must be 64 bytes."))?;
            if !sig.verify(pubkey.as_ref(), inner.challenge.as_bytes()) {
                return Err(Status::permission_denied(
                    "Challenge signature verification failed.",
                ));
            }
            Ok(Response::new(GenerateAuthTokensResponse {
                access_token: make_token("access-token", 1800),
                refresh_token: make_token("refresh-token", 86400),
            }))
        }

        async fn refresh_access_token(
            &self,
            _req: tonic::Request<RefreshAccessTokenRequest>,
        ) -> Result<Response<RefreshAccessTokenResponse>, Status> {
            Ok(Response::new(RefreshAccessTokenResponse {
                access_token: make_token("refreshed-token", 1800),
            }))
        }
    }

    fn require_bearer<T>(req: &tonic::Request<T>) -> Result<(), Status> {
        let header = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok());
        if header != Some("Bearer access-token") {
            return Err(Status::permission_denied(
                "Missing or invalid Bearer token.",
            ));
        }
        Ok(())
    }

    struct MockRouterIngress {
        received: Arc<Mutex<Vec<(Vec<u8>, u64, u32, String)>>>,
    }

    #[tonic::async_trait]
    impl BlockEngineRelayer for MockRouterIngress {
        type SubscribeAccountsOfInterestStream =
            ReceiverStream<Result<AccountsOfInterestUpdate, Status>>;
        type SubscribeProgramsOfInterestStream =
            ReceiverStream<Result<ProgramsOfInterestUpdate, Status>>;
        type StartExpiringPacketStreamStream =
            ReceiverStream<Result<StartExpiringPacketStreamResponse, Status>>;

        async fn subscribe_accounts_of_interest(
            &self,
            req: tonic::Request<AccountsOfInterestRequest>,
        ) -> Result<Response<Self::SubscribeAccountsOfInterestStream>, Status> {
            require_bearer(&req)?;
            Ok(Response::new(open_stream(AccountsOfInterestUpdate {
                accounts: vec![],
            })))
        }

        async fn subscribe_programs_of_interest(
            &self,
            req: tonic::Request<ProgramsOfInterestRequest>,
        ) -> Result<Response<Self::SubscribeProgramsOfInterestStream>, Status> {
            require_bearer(&req)?;
            Ok(Response::new(open_stream(ProgramsOfInterestUpdate {
                programs: vec!["*".to_string()],
            })))
        }

        async fn start_expiring_packet_stream(
            &self,
            req: tonic::Request<Streaming<PacketBatchUpdate>>,
        ) -> Result<Response<Self::StartExpiringPacketStreamStream>, Status> {
            require_bearer(&req)?;
            let mut inbound = req.into_inner();
            let received = self.received.clone();
            tokio::spawn(async move {
                while let Ok(Some(update)) = inbound.message().await {
                    if let Some(Msg::Batches(entry)) = update.msg {
                        if let Some(batch) = entry.batch {
                            let mut guard = received.lock().unwrap();
                            for packet in batch.packets {
                                let meta_size = packet.meta.as_ref().map_or(0, |m| m.size);
                                guard.push((
                                    packet.data,
                                    meta_size,
                                    entry.expiry_ms,
                                    packet.revshare_address,
                                ));
                            }
                        }
                    }
                }
            });

            let (tx, rx) = channel(4);
            tokio::spawn(async move {
                let mut ticker = interval(Duration::from_millis(200));
                for count in 1u64.. {
                    ticker.tick().await;
                    if tx
                        .send(Ok(StartExpiringPacketStreamResponse {
                            heartbeat: Some(Heartbeat { count }),
                        }))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }
    }

    #[test]
    fn test_block_engine_stream_end_to_end() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let received = Arc::new(Mutex::new(Vec::new()));
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        let addr = rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let incoming = TcpListenerStream(listener);
            let ingress = MockRouterIngress {
                received: received.clone(),
            };
            tokio::spawn(async move {
                Server::builder()
                    .add_service(AuthServiceServer::new(MockRouterAuth))
                    .add_service(BlockEngineRelayerServer::new(ingress))
                    .serve_with_incoming_shutdown(incoming, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .unwrap();
            });
            addr
        });

        let exit = Arc::new(AtomicBool::new(false));
        let is_connected = Arc::new(AtomicBool::new(false));
        let (tx, rx) = channel(16);
        let url = format!("http://{addr}");
        let revshare = Pubkey::new_unique().to_string();

        let handler = BlockEngineRelayerHandler::new(
            BlockEngineConfig {
                block_engine_url: url.clone(),
                auth_service_url: url,
                protocol: UpstreamProtocol::BlockEngine,
                revshare_address: Some(revshare.clone()),
                forward_all: true,
            },
            rx,
            Arc::new(Keypair::new()),
            exit.clone(),
            300,
            &is_connected,
            HashSet::new(),
        );

        let deadline = Instant::now() + Duration::from_secs(5);
        while !is_connected.load(Ordering::Relaxed) {
            assert!(Instant::now() < deadline, "timed out waiting to connect");
            std::thread::sleep(Duration::from_millis(20));
        }

        let valid_v1 = large_v1_tx_bytes(Pubkey::new_unique());
        let vote_legacy = vote_tx_bytes_legacy_with_extra_ix();
        let batch = BlockEnginePackets {
            banking_packet_batch: Arc::new(vec![PacketBatch::from(vec![
                packet_from_bytes(&valid_v1, PacketFlags::SIMPLE_VOTE_TX),
                packet_from_bytes(&vote_legacy, PacketFlags::empty()),
                packet_from_bytes(&valid_v1, PacketFlags::empty()),
            ])]),
            stamp: SystemTime::now(),
            expiration: 30,
        };
        tx.blocking_send(batch).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while received.lock().unwrap().is_empty() {
            assert!(Instant::now() < deadline, "timed out waiting for packet");
            std::thread::sleep(Duration::from_millis(20));
        }

        std::thread::sleep(Duration::from_millis(150));

        exit.store(true, Ordering::Relaxed);
        drop(tx);
        handler.join();
        let _ = shutdown_tx.send(());

        let got = received.lock().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, valid_v1);
        assert_eq!(got[0].1, valid_v1.len() as u64);
        assert_eq!(got[0].2, 30);
        assert_eq!(got[0].3, revshare);
    }

    #[test]
    fn test_urls_same_endpoint_and_refresh_deadline_scheduling() {
        assert!(BlockEngineRelayerHandler::urls_same_endpoint(
            "https://router.example.com",
            "HTTPS://ROUTER.EXAMPLE.COM:443/"
        ));
        assert!(BlockEngineRelayerHandler::urls_same_endpoint(
            "http://127.0.0.1:80/",
            "http://127.0.0.1"
        ));
        assert!(!BlockEngineRelayerHandler::urls_same_endpoint(
            "https://router.example.com:443",
            "https://router.example.com:8443"
        ));
        assert!(!BlockEngineRelayerHandler::urls_same_endpoint(
            "https://auth.example.com",
            "https://router.example.com"
        ));

        // Long TTL (30m) refreshes ~5m before expiry (~25m).
        let long_tok = make_token("long", 1800).unwrap();
        let long_wait = BlockEngineRelayerHandler::compute_refresh_deadline(&long_tok, "access")
            .unwrap()
            .saturating_duration_since(Instant::now());
        assert!(
            long_wait >= Duration::from_secs(1490) && long_wait <= Duration::from_secs(1510),
            "unexpected long wait: {long_wait:?}"
        );

        // Short TTL (120s <= 10m) refreshes halfway (~60s), strictly BEFORE expiry.
        let short_tok = make_token("short", 120).unwrap();
        let short_wait = BlockEngineRelayerHandler::compute_refresh_deadline(&short_tok, "access")
            .unwrap()
            .saturating_duration_since(Instant::now());
        assert!(
            short_wait >= Duration::from_secs(55) && short_wait <= Duration::from_secs(65),
            "unexpected short wait: {short_wait:?}"
        );

        // Very short TTL (4s) refreshes halfway (~2s), strictly BEFORE expiry.
        let tiny_tok = make_token("tiny", 4).unwrap();
        let tiny_wait = BlockEngineRelayerHandler::compute_refresh_deadline(&tiny_tok, "access")
            .unwrap()
            .saturating_duration_since(Instant::now());
        assert!(
            tiny_wait >= Duration::from_secs(1) && tiny_wait <= Duration::from_secs(3),
            "unexpected tiny wait: {tiny_wait:?}"
        );

        // Expired / clock-skewed token uses MIN_AUTH_REFRESH_COOLDOWN (no tight spin).
        let expired_tok = make_token("expired", -30).unwrap();
        let skew_wait = BlockEngineRelayerHandler::compute_refresh_deadline(&expired_tok, "access")
            .unwrap()
            .saturating_duration_since(Instant::now());
        assert!(
            skew_wait >= Duration::from_secs(55) && skew_wait <= Duration::from_secs(65),
            "unexpected skew wait: {skew_wait:?}"
        );
    }

    struct RefreshFallbackAuth {
        auth_calls: Arc<AtomicUsize>,
        refresh_calls: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl AuthService for RefreshFallbackAuth {
        async fn generate_auth_challenge(
            &self,
            _req: tonic::Request<GenerateAuthChallengeRequest>,
        ) -> Result<Response<GenerateAuthChallengeResponse>, Status> {
            Ok(Response::new(GenerateAuthChallengeResponse {
                challenge: "refresh-test".to_string(),
            }))
        }

        async fn generate_auth_tokens(
            &self,
            _req: tonic::Request<GenerateAuthTokensRequest>,
        ) -> Result<Response<GenerateAuthTokensResponse>, Status> {
            let n = self.auth_calls.fetch_add(1, Ordering::Relaxed) + 1;
            let ttl = if n == 1 { 3 } else { 1800 };
            Ok(Response::new(GenerateAuthTokensResponse {
                access_token: make_token(&format!("auth-{n}"), ttl),
                refresh_token: make_token(&format!("refresh-{n}"), 3600),
            }))
        }

        async fn refresh_access_token(
            &self,
            _req: tonic::Request<RefreshAccessTokenRequest>,
        ) -> Result<Response<RefreshAccessTokenResponse>, Status> {
            let n = self.refresh_calls.fetch_add(1, Ordering::Relaxed) + 1;
            if n == 1 {
                Ok(Response::new(RefreshAccessTokenResponse {
                    access_token: make_token("refreshed-1", 3),
                }))
            } else {
                Err(Status::permission_denied("simulated expired refresh token"))
            }
        }
    }

    #[test]
    fn test_auth_refresh_and_fallback_to_full_auth_live() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let auth_calls = Arc::new(AtomicUsize::new(0));
        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        let addr = rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let auth = RefreshFallbackAuth {
                auth_calls: auth_calls.clone(),
                refresh_calls: refresh_calls.clone(),
            };
            tokio::spawn(async move {
                Server::builder()
                    .add_service(AuthServiceServer::new(auth))
                    .serve_with_incoming_shutdown(TcpListenerStream(listener), async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .unwrap();
            });
            addr
        });

        rt.block_on(async {
            let url = format!("http://{addr}");
            let ch = BlockEngineRelayerHandler::connect_auth_channel(&url)
                .await
                .unwrap();
            let mut client = AuthServiceClient::new(ch);
            let kp = Arc::new(Keypair::new());
            let (access, refresh) = BlockEngineRelayerHandler::auth(&mut client, &kp)
                .await
                .unwrap();
            assert_eq!(access.value, "auth-1");

            let shared_access = Arc::new(Mutex::new(access));
            let exit = Arc::new(AtomicBool::new(false));
            let (mut events_rx, _task) = BlockEngineRelayerHandler::spawn_auth_refresh_task(
                client,
                Some(url),
                kp,
                refresh,
                shared_access.clone(),
                exit.clone(),
            )
            .unwrap();

            // Event 1 (~1.5s): refresh_access_token succeeds -> "refreshed-1".
            let ev1 = timeout(Duration::from_secs(5), events_rx.recv())
                .await
                .expect("timed out waiting for first refresh")
                .expect("refresh channel closed");
            assert!(ev1.is_ok());
            assert_eq!(shared_access.lock().unwrap().value, "refreshed-1");
            assert_eq!(refresh_calls.load(Ordering::Relaxed), 1);
            assert_eq!(auth_calls.load(Ordering::Relaxed), 1);

            // Event 2 (~1.5s later): refresh_access_token fails -> seamless full re-auth -> "auth-2".
            let ev2 = timeout(Duration::from_secs(5), events_rx.recv())
                .await
                .expect("timed out waiting for fallback re-auth")
                .expect("refresh channel closed");
            assert!(ev2.is_ok());
            assert_eq!(shared_access.lock().unwrap().value, "auth-2");
            assert_eq!(refresh_calls.load(Ordering::Relaxed), 2);
            assert_eq!(auth_calls.load(Ordering::Relaxed), 2);

            exit.store(true, Ordering::Relaxed);
        });

        let _ = shutdown_tx.send(());
    }

    struct MockHaqqIngress {
        received: Arc<Mutex<Vec<(Vec<u8>, u64, Option<String>)>>>,
    }

    #[tonic::async_trait]
    impl HaqqRelayer for MockHaqqIngress {
        async fn create_stream(
            &self,
            req: tonic::Request<Streaming<HaqqPacketBatchUpdate>>,
        ) -> Result<Response<()>, Status> {
            require_bearer(&req)?;
            let mut inbound = req.into_inner();
            let received = self.received.clone();
            while let Ok(Some(update)) = inbound.message().await {
                let mut guard = received.lock().unwrap();
                for entry in update.batches {
                    if let Some(batch) = entry.batch {
                        for packet in batch.packets {
                            let meta_size = packet.meta.as_ref().map_or(0, |m| m.size);
                            guard.push((packet.data, meta_size, packet.revshare_address));
                        }
                    }
                }
            }
            Ok(Response::new(()))
        }
    }

    #[test]
    fn test_haqq_protocol_stream_end_to_end() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let received = Arc::new(Mutex::new(Vec::new()));
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        let addr = rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let be_ingress = MockRouterIngress {
                received: Arc::new(Mutex::new(Vec::new())),
            };
            let haqq_ingress = MockHaqqIngress {
                received: received.clone(),
            };
            tokio::spawn(async move {
                Server::builder()
                    .add_service(AuthServiceServer::new(MockRouterAuth))
                    .add_service(BlockEngineRelayerServer::new(be_ingress))
                    .add_service(HaqqRelayerServer::new(haqq_ingress))
                    .serve_with_incoming_shutdown(TcpListenerStream(listener), async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .unwrap();
            });
            addr
        });

        let exit = Arc::new(AtomicBool::new(false));
        let is_connected = Arc::new(AtomicBool::new(false));
        let (tx, rx) = channel(16);
        let url = format!("http://{addr}");
        let revshare = Pubkey::new_unique().to_string();

        let handler = BlockEngineRelayerHandler::new(
            BlockEngineConfig {
                block_engine_url: url.clone(),
                auth_service_url: url,
                protocol: UpstreamProtocol::Haqq,
                revshare_address: Some(revshare.clone()),
                forward_all: true,
            },
            rx,
            Arc::new(Keypair::new()),
            exit.clone(),
            300,
            &is_connected,
            HashSet::new(),
        );

        let deadline = Instant::now() + Duration::from_secs(5);
        while !is_connected.load(Ordering::Relaxed) {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for haqq connect"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        let valid_v1 = large_v1_tx_bytes(Pubkey::new_unique());
        let vote_legacy = vote_tx_bytes_legacy_with_extra_ix();
        tx.blocking_send(BlockEnginePackets {
            banking_packet_batch: Arc::new(vec![PacketBatch::from(vec![
                packet_from_bytes(&vote_legacy, PacketFlags::empty()),
                packet_from_bytes(&valid_v1, PacketFlags::empty()),
            ])]),
            stamp: SystemTime::now(),
            expiration: 30,
        })
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while received.lock().unwrap().is_empty() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for haqq packet"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        std::thread::sleep(Duration::from_millis(100));
        exit.store(true, Ordering::Relaxed);
        drop(tx);
        handler.join();
        let _ = shutdown_tx.send(());

        let got = received.lock().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, valid_v1);
        assert_eq!(got[0].1, valid_v1.len() as u64);
        assert_eq!(got[0].2.as_deref(), Some(revshare.as_str()));
    }
}
