pub mod shm;

use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    thread::{self, Builder, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use jito_block_engine::block_engine::BlockEnginePackets;
use log::{debug, info, warn};
use solana_metrics::datapoint_info;
use solana_perf::packet::PacketBatch;
use tokio::sync::mpsc::{error::TrySendError, Sender};

use crate::shm::ShmReader;

const MAX_PACKETS_PER_BATCH: usize = 64;
const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(250);
const REOPEN_CHECK_INTERVAL: Duration = Duration::from_secs(2);
const IDLE_SLEEP: Duration = Duration::from_micros(200);
const ATTACH_RETRY_SLEEP: Duration = Duration::from_millis(250);
const METRICS_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Default)]
pub struct FiredancerBridgeState {
    pub shm_attached: AtomicBool,
    pub packets_forwarded: AtomicU64,
    pub packets_dropped_channel: AtomicU64,
    pub shm_overruns: AtomicU64,
}

pub fn start_shm_forwarder_thread(
    shm_path: PathBuf,
    packet_delay_ms: u32,
    block_engine_sender: Sender<BlockEnginePackets>,
    is_connected_to_block_engine: Arc<AtomicBool>,
    state: Arc<FiredancerBridgeState>,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("fd-shm-fwd".to_string())
        .spawn(move || {
            let mut reader: Option<ShmReader> = None;
            let mut last_attach_warn: Option<Instant> = None;
            let mut last_hb: Option<Instant> = None;
            let mut last_stat_check = Instant::now();
            let mut last_metrics = Instant::now();
            let mut last_connected = false;
            let mut packets_buf = Vec::with_capacity(MAX_PACKETS_PER_BATCH);

            let mut period_forwarded: u64 = 0;
            let mut period_overruns: u64 = 0;
            let mut period_dropped: u64 = 0;

            while !exit.load(Ordering::Relaxed) {
                if reader.is_none() {
                    match ShmReader::open(&shm_path) {
                        Ok(r) => {
                            info!("attached to Firedancer SHM at {}", shm_path.display());
                            state.shm_attached.store(true, Ordering::Relaxed);
                            let connected = is_connected_to_block_engine.load(Ordering::Relaxed);
                            r.set_heartbeat(connected, packet_delay_ms);
                            last_connected = connected;
                            last_hb = Some(Instant::now());
                            last_stat_check = Instant::now();
                            reader = Some(r);
                        }
                        Err(err) => {
                            state.shm_attached.store(false, Ordering::Relaxed);
                            if last_attach_warn
                                .is_none_or(|t| t.elapsed() >= Duration::from_secs(5))
                            {
                                warn!(
                                    "waiting for Firedancer SHM at {}: {err}",
                                    shm_path.display()
                                );
                                last_attach_warn = Some(Instant::now());
                            }
                            thread::sleep(ATTACH_RETRY_SLEEP);
                            continue;
                        }
                    }
                }

                let now = Instant::now();
                let connected = is_connected_to_block_engine.load(Ordering::Relaxed);

                if now.duration_since(last_stat_check) >= REOPEN_CHECK_INTERVAL {
                    last_stat_check = now;
                    if let Some(r) = reader.as_ref() {
                        if !r.has_same_file(&shm_path) {
                            info!(
                                "Firedancer SHM file replaced at {}; reopening",
                                shm_path.display()
                            );
                            reader = None;
                            state.shm_attached.store(false, Ordering::Relaxed);
                            continue;
                        }
                    }
                }

                let r = reader.as_mut().unwrap();
                if connected != last_connected
                    || last_hb.is_none_or(|t| now.duration_since(t) >= HEARTBEAT_INTERVAL)
                {
                    if connected != last_connected {
                        if connected {
                            info!(
                                "partner router connected; enabling {}ms Firedancer TPU hold",
                                packet_delay_ms
                            );
                            r.skip_to_head();
                        } else {
                            warn!(
                                "partner router disconnected; bypassing Firedancer TPU hold (0ms)"
                            );
                        }
                        last_connected = connected;
                    }
                    r.set_heartbeat(connected, packet_delay_ms);
                    last_hb = Some(now);
                }

                if !connected {
                    r.skip_to_head();
                    thread::sleep(Duration::from_millis(5));
                } else {
                    packets_buf.clear();
                    let outcome = r.drain_batch(MAX_PACKETS_PER_BATCH, &mut packets_buf);
                    if outcome.overrun > 0 {
                        period_overruns += outcome.overrun;
                        state
                            .shm_overruns
                            .fetch_add(outcome.overrun, Ordering::Relaxed);
                    }

                    if outcome.drained == 0 {
                        thread::sleep(IDLE_SLEEP);
                    } else {
                        let count = packets_buf.len() as u64;
                        let batch = std::mem::replace(
                            &mut packets_buf,
                            Vec::with_capacity(MAX_PACKETS_PER_BATCH),
                        );
                        let pkt_batch = BlockEnginePackets {
                            banking_packet_batch: Arc::new(vec![PacketBatch::from(batch)]),
                            stamp: SystemTime::now(),
                            expiration: outcome.expiry_ms,
                        };
                        match block_engine_sender.try_send(pkt_batch) {
                            Ok(()) => {
                                period_forwarded += count;
                                state.packets_forwarded.fetch_add(count, Ordering::Relaxed);
                            }
                            Err(TrySendError::Full(_)) => {
                                period_dropped += count;
                                state
                                    .packets_dropped_channel
                                    .fetch_add(count, Ordering::Relaxed);
                            }
                            Err(TrySendError::Closed(_)) => {
                                debug!(
                                    "block engine packet channel closed; stopping SHM forwarder"
                                );
                                break;
                            }
                        }
                    }
                }

                if last_metrics.elapsed() >= METRICS_INTERVAL {
                    datapoint_info!(
                        "firedancer_relayer-shm",
                        ("packets_forwarded", period_forwarded, i64),
                        ("shm_overruns", period_overruns, i64),
                        ("packets_dropped_channel", period_dropped, i64),
                        ("connected", connected, bool),
                    );
                    period_forwarded = 0;
                    period_overruns = 0;
                    period_dropped = 0;
                    last_metrics = Instant::now();
                }
            }

            drop(reader);
            state.shm_attached.store(false, Ordering::Relaxed);
        })
        .unwrap()
}

#[cfg(test)]
mod tests {
    use std::{
        fs::OpenOptions,
        io::Write,
        mem::size_of,
        pin::Pin,
        sync::{
            atomic::{fence, AtomicBool, Ordering},
            Arc, Mutex,
        },
        task::{Context, Poll},
        time::{Duration, Instant},
    };

    use jito_block_engine::block_engine::{
        BlockEngineConfig, BlockEngineRelayerHandler, UpstreamProtocol,
    };
    use jito_core::VOTE_PROGRAM_ID;
    use jito_protos::{
        auth::{
            auth_service_server::{AuthService, AuthServiceServer},
            GenerateAuthChallengeRequest, GenerateAuthChallengeResponse, GenerateAuthTokensRequest,
            GenerateAuthTokensResponse, RefreshAccessTokenRequest, RefreshAccessTokenResponse,
            Token,
        },
        block_engine::{
            block_engine_relayer_server::{BlockEngineRelayer, BlockEngineRelayerServer},
            packet_batch_update::Msg,
            AccountsOfInterestRequest, AccountsOfInterestUpdate, ExpiringPacketBatch,
            PacketBatchUpdate, ProgramsOfInterestRequest, ProgramsOfInterestUpdate,
            StartExpiringPacketStreamResponse,
        },
        shared::Heartbeat,
    };
    use prost_types::Timestamp;
    use solana_hash::Hash;
    use solana_instruction::Instruction;
    use solana_keypair::Keypair;
    use solana_message::{v0, Message, VersionedMessage};
    use solana_pubkey::Pubkey;
    use solana_signature::Signature;
    use solana_signer::Signer;
    use solana_transaction::versioned::VersionedTransaction;
    use tokio::sync::mpsc;
    use tokio_stream::{wrappers::ReceiverStream, Stream};
    use tonic::{transport::Server, Request, Response, Status, Streaming};

    use super::*;
    use crate::shm::{ShmRing, SHM_CAPACITY, SHM_MAGIC, SHM_MASK, SHM_MAX_PAYLOAD, SHM_VERSION};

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

    struct MockRouter {
        expected_pubkey: Pubkey,
        challenge: String,
        received: Arc<Mutex<Vec<ExpiringPacketBatch>>>,
    }

    #[tonic::async_trait]
    impl AuthService for MockRouter {
        async fn generate_auth_challenge(
            &self,
            request: Request<GenerateAuthChallengeRequest>,
        ) -> Result<Response<GenerateAuthChallengeResponse>, Status> {
            assert_eq!(request.into_inner().pubkey, self.expected_pubkey.to_bytes());
            Ok(Response::new(GenerateAuthChallengeResponse {
                challenge: self.challenge.clone(),
            }))
        }

        async fn generate_auth_tokens(
            &self,
            request: Request<GenerateAuthTokensRequest>,
        ) -> Result<Response<GenerateAuthTokensResponse>, Status> {
            let req = request.into_inner();
            let sig = Signature::try_from(req.signed_challenge.as_slice()).unwrap();
            let expected_msg = format!("{}-{}", self.expected_pubkey, self.challenge);
            assert!(sig.verify(self.expected_pubkey.as_ref(), expected_msg.as_bytes()));
            let exp = Some(Timestamp {
                seconds: 4_000_000_000,
                nanos: 0,
            });
            Ok(Response::new(GenerateAuthTokensResponse {
                access_token: Some(Token {
                    value: "fd-test-token".to_string(),
                    expires_at_utc: exp.clone(),
                }),
                refresh_token: Some(Token {
                    value: "fd-refresh-token".to_string(),
                    expires_at_utc: exp,
                }),
            }))
        }

        async fn refresh_access_token(
            &self,
            _request: Request<RefreshAccessTokenRequest>,
        ) -> Result<Response<RefreshAccessTokenResponse>, Status> {
            Err(Status::unimplemented("not needed"))
        }
    }

    #[tonic::async_trait]
    impl BlockEngineRelayer for MockRouter {
        type SubscribeAccountsOfInterestStream =
            ReceiverStream<Result<AccountsOfInterestUpdate, Status>>;
        type SubscribeProgramsOfInterestStream =
            ReceiverStream<Result<ProgramsOfInterestUpdate, Status>>;
        type StartExpiringPacketStreamStream =
            ReceiverStream<Result<StartExpiringPacketStreamResponse, Status>>;

        async fn subscribe_accounts_of_interest(
            &self,
            _request: Request<AccountsOfInterestRequest>,
        ) -> Result<Response<Self::SubscribeAccountsOfInterestStream>, Status> {
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(AccountsOfInterestUpdate {
                        accounts: vec!["*".to_string()],
                    }))
                    .await;
                std::future::pending::<()>().await;
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }

        async fn subscribe_programs_of_interest(
            &self,
            _request: Request<ProgramsOfInterestRequest>,
        ) -> Result<Response<Self::SubscribeProgramsOfInterestStream>, Status> {
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(ProgramsOfInterestUpdate {
                        programs: vec!["*".to_string()],
                    }))
                    .await;
                std::future::pending::<()>().await;
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }

        async fn start_expiring_packet_stream(
            &self,
            request: Request<Streaming<PacketBatchUpdate>>,
        ) -> Result<Response<Self::StartExpiringPacketStreamStream>, Status> {
            assert_eq!(
                request
                    .metadata()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok()),
                Some("Bearer fd-test-token")
            );
            let mut inbound = request.into_inner();
            let received = self.received.clone();
            let (tx, rx) = mpsc::channel(8);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(StartExpiringPacketStreamResponse {
                        heartbeat: Some(Heartbeat { count: 1 }),
                    }))
                    .await;
                while let Ok(Some(update)) = inbound.message().await {
                    if let Some(Msg::Batches(batch)) = update.msg {
                        received.lock().unwrap().push(batch);
                    }
                }
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }
    }

    fn write_shm_slot(ring: &ShmRing, msg_seq: u64, payload: &[u8], expiry_ms: u16, ipv4: [u8; 4]) {
        let idx = ((msg_seq - 1) & SHM_MASK) as usize;
        let slot = &ring.slots[idx];
        let odd = msg_seq * 2 - 1;
        let even = msg_seq * 2;

        slot.seq.store(odd, Ordering::Relaxed);
        fence(Ordering::Release);
        slot.payload_sz
            .store(payload.len() as u16, Ordering::Relaxed);
        slot.expiry_ms.store(expiry_ms, Ordering::Relaxed);
        slot.source_ipv4
            .store(u32::from_le_bytes(ipv4), Ordering::Relaxed);
        slot.source_tpu.store(1, Ordering::Relaxed);
        let mut padded = [0u8; SHM_MAX_PAYLOAD];
        padded[..payload.len()].copy_from_slice(payload);
        for w in 0..payload.len().div_ceil(8) {
            let word = u64::from_ne_bytes(padded[w * 8..(w + 1) * 8].try_into().unwrap());
            slot.payload[w].store(word, Ordering::Relaxed);
        }
        slot.seq.store(even, Ordering::Release);
        ring.hdr.write_seq.store(msg_seq, Ordering::Release);
    }

    fn init_shm_file(path: &std::path::Path) -> *mut ShmRing {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        file.set_len(size_of::<ShmRing>() as u64).unwrap();
        file.flush().unwrap();

        use std::os::unix::io::AsRawFd;
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size_of::<ShmRing>(),
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        assert_ne!(ptr, libc::MAP_FAILED);
        let ring = unsafe { &*(ptr.cast::<ShmRing>()) };
        ring.hdr.version.store(SHM_VERSION, Ordering::Relaxed);
        ring.hdr
            .capacity
            .store(SHM_CAPACITY as u32, Ordering::Relaxed);
        ring.hdr
            .slot_size
            .store(size_of::<crate::shm::ShmSlot>() as u32, Ordering::Relaxed);
        ring.hdr
            .max_payload_sz
            .store(SHM_MAX_PAYLOAD as u32, Ordering::Relaxed);
        ring.hdr.producer_epoch.store(2, Ordering::Release);
        ring.hdr.write_seq.store(0, Ordering::Release);
        ring.hdr.magic.store(SHM_MAGIC, Ordering::Release);
        ptr.cast()
    }

    #[test]
    fn test_firedancer_shm_to_router_e2e() {
        let shm_path = std::env::temp_dir().join(format!(
            "haqq-fd-tpu-test-{}-{}.shm",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let ring_ptr = init_shm_file(&shm_path);
        let ring = unsafe { &*ring_ptr };

        let rt = tokio::runtime::Runtime::new().unwrap();
        let keypair = Arc::new(Keypair::new());
        let received = Arc::new(Mutex::new(Vec::new()));
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        let addr = rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let router = MockRouter {
                expected_pubkey: keypair.pubkey(),
                challenge: "fd-challenge".to_string(),
                received: received.clone(),
            };
            let router2 = MockRouter {
                expected_pubkey: keypair.pubkey(),
                challenge: "fd-challenge".to_string(),
                received: received.clone(),
            };
            tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(AuthServiceServer::new(router))
                    .add_service(BlockEngineRelayerServer::new(router2))
                    .serve_with_incoming_shutdown(TcpListenerStream(listener), async {
                        let _ = shutdown_rx.await;
                    })
                    .await;
            });
            addr
        });

        let exit = Arc::new(AtomicBool::new(false));
        let is_connected = Arc::new(AtomicBool::new(false));
        let (pkt_tx, pkt_rx) = mpsc::channel(64);
        let bridge_state = Arc::new(FiredancerBridgeState::default());

        let be = BlockEngineRelayerHandler::new(
            BlockEngineConfig {
                block_engine_url: format!("http://{addr}"),
                auth_service_url: format!("http://{addr}"),
                protocol: UpstreamProtocol::BlockEngine,
                revshare_address: Some("FdRevshare11111111111111111111111111111111".to_string()),
                forward_all: true,
            },
            pkt_rx,
            keypair,
            exit.clone(),
            300,
            &is_connected,
            std::collections::HashSet::new(),
        );

        let shm_thread = start_shm_forwarder_thread(
            shm_path.clone(),
            30,
            pkt_tx,
            is_connected.clone(),
            bridge_state.clone(),
            exit.clone(),
        );

        // Wait for sidecar to connect to the mock router and advertise hold_delay_ms=30 + heartbeat.
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if is_connected.load(Ordering::Relaxed)
                && ring.hdr.hold_delay_ms.load(Ordering::Acquire) == 30
                && ring.hdr.sidecar_heartbeat_seq.load(Ordering::Acquire) > 0
            {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert!(is_connected.load(Ordering::Relaxed));
        assert_eq!(ring.hdr.hold_delay_ms.load(Ordering::Acquire), 30);
        assert!(ring.hdr.sidecar_heartbeat_seq.load(Ordering::Acquire) >= 1);

        // Cross-check Rust VOTE_PROGRAM_ID bytes against the C constant in firedancer/haqq-tpu-hold.patch.
        assert_eq!(
            VOTE_PROGRAM_ID.to_bytes(),
            [
                0x07, 0x61, 0x48, 0x1d, 0x35, 0x74, 0x74, 0xbb, 0x7c, 0x4d, 0x76, 0x24, 0xeb, 0xd3,
                0xbd, 0xb3, 0xd8, 0x35, 0x5e, 0x73, 0xd1, 0x10, 0x43, 0xfc, 0x0d, 0xa3, 0x53, 0x80,
                0x00, 0x00, 0x00, 0x00,
            ]
        );

        // Build one non-vote v0 tx, one vote tx (dropped), and one post-restart (epoch 4) tx.
        let payer = Keypair::new();
        let user_program = Pubkey::new_unique();
        let user_msg = v0::Message::try_compile(
            &payer.pubkey(),
            &[Instruction::new_with_bytes(
                user_program,
                &[1, 2, 3, 4],
                vec![],
            )],
            &[],
            Hash::new_unique(),
        )
        .unwrap();
        let user_tx =
            VersionedTransaction::try_new(VersionedMessage::V0(user_msg), &[&payer]).unwrap();
        let user_bytes = wincode::serialize(&user_tx).unwrap();

        let vote_msg = Message::new(
            &[Instruction::new_with_bytes(
                VOTE_PROGRAM_ID,
                &[0u8; 4],
                vec![],
            )],
            Some(&payer.pubkey()),
        );
        let vote_tx =
            VersionedTransaction::try_new(VersionedMessage::Legacy(vote_msg), &[&payer]).unwrap();
        let vote_bytes = wincode::serialize(&vote_tx).unwrap();

        write_shm_slot(ring, 1, &vote_bytes, 30, [10, 0, 0, 1]);
        write_shm_slot(ring, 2, &user_bytes, 30, [10, 20, 30, 40]);

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if !received.lock().unwrap().is_empty() {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(received.lock().unwrap().len(), 1);

        let user_msg2 = v0::Message::try_compile(
            &payer.pubkey(),
            &[Instruction::new_with_bytes(
                user_program,
                &[9, 8, 7, 6],
                vec![],
            )],
            &[],
            Hash::new_unique(),
        )
        .unwrap();
        let user_tx2 =
            VersionedTransaction::try_new(VersionedMessage::V0(user_msg2), &[&payer]).unwrap();
        let user_bytes2 = wincode::serialize(&user_tx2).unwrap();

        // Simulate Firedancer restarting in place (epoch 2 -> odd 3 init -> even 4 live)
        // with a bypassed (expiry_ms=0) packet to verify 0ms expiry is preserved.
        ring.hdr.magic.store(0, Ordering::Release);
        ring.hdr.producer_epoch.store(3, Ordering::Release);
        ring.hdr.write_seq.store(0, Ordering::Release);
        ring.hdr.producer_epoch.store(4, Ordering::Release);
        ring.hdr.magic.store(SHM_MAGIC, Ordering::Release);
        write_shm_slot(ring, 1, &user_bytes2, 0, [10, 20, 30, 41]);

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let total: usize = received
                .lock()
                .unwrap()
                .iter()
                .filter_map(|b| b.batch.as_ref())
                .map(|b| b.packets.len())
                .sum();
            if total >= 2 {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }

        exit.store(true, Ordering::Relaxed);
        shm_thread.join().unwrap();
        be.join();
        let _ = shutdown_tx.send(());

        assert_eq!(ring.hdr.hold_delay_ms.load(Ordering::Acquire), 0);

        let batches = received.lock().unwrap();
        let all_pkts: Vec<_> = batches
            .iter()
            .filter_map(|b| b.batch.as_ref())
            .flat_map(|b| b.packets.iter())
            .collect();
        assert_eq!(
            all_pkts.len(),
            2,
            "vote tx must be dropped; both epoch-2 and epoch-4 user txns delivered"
        );
        assert_eq!(all_pkts[0].data, user_bytes);
        assert_eq!(
            all_pkts[0].revshare_address,
            "FdRevshare11111111111111111111111111111111"
        );
        assert_eq!(all_pkts[0].meta.as_ref().unwrap().addr, "10.20.30.40");
        assert_eq!(all_pkts[1].data, user_bytes2);
        assert_eq!(all_pkts[1].meta.as_ref().unwrap().addr, "10.20.30.41");
        assert_eq!(batches[0].expiry_ms, 30);
        assert_eq!(batches[1].expiry_ms, 0);

        unsafe {
            libc::munmap(ring_ptr.cast(), size_of::<ShmRing>());
        }
        let _ = std::fs::remove_file(&shm_path);
    }
}
