use solana_metrics::datapoint_info;

#[derive(Default)]
pub(crate) struct BlockEngineStats {
    pub(crate) heartbeat_count: u64,
    pub(crate) heartbeat_elapsed_us: u64,
    pub(crate) server_heartbeat_count: u64,
    pub(crate) aoi_update_count: u64,
    pub(crate) aoi_update_elapsed_us: u64,
    pub(crate) aoi_accounts_received: u64,
    pub(crate) poi_update_count: u64,
    pub(crate) poi_update_elapsed_us: u64,
    pub(crate) poi_accounts_received: u64,
    pub(crate) num_packets_received: u64,
    pub(crate) num_votes_filtered: u64,
    pub(crate) packet_filter_elapsed_us: u64,
    pub(crate) packet_forward_elapsed_us: u64,
    pub(crate) block_engine_packet_sender_len: u64,
    pub(crate) auth_refresh_count: u64,
    pub(crate) refresh_auth_elapsed_us: u64,
    pub(crate) packet_forward_count: u64,
    pub(crate) metrics_delay_us: u64,
    pub(crate) accounts_of_interest_len: u64,
    pub(crate) programs_of_interest_len: u64,
    pub(crate) flush_elapsed_us: u64,
}

impl BlockEngineStats {
    pub(crate) fn report(&self) {
        datapoint_info!(
            "block_engine_relayer-loop_stats",
            ("heartbeat_count", self.heartbeat_count, i64),
            ("heartbeat_elapsed_us", self.heartbeat_elapsed_us, i64),
            ("server_heartbeat_count", self.server_heartbeat_count, i64),
            ("aoi_update_count", self.aoi_update_count, i64),
            ("aoi_update_elapsed_us", self.aoi_update_elapsed_us, i64),
            ("aoi_accounts_received", self.aoi_accounts_received, i64),
            ("poi_update_count", self.poi_update_count, i64),
            ("poi_update_elapsed_us", self.poi_update_elapsed_us, i64),
            ("poi_accounts_received", self.poi_accounts_received, i64),
            ("num_packets_received", self.num_packets_received, i64),
            ("num_votes_filtered", self.num_votes_filtered, i64),
            (
                "packet_filter_elapsed_us",
                self.packet_filter_elapsed_us,
                i64
            ),
            (
                "packet_forward_elapsed_us",
                self.packet_forward_elapsed_us,
                i64
            ),
            (
                "block_engine_packet_sender_len",
                self.block_engine_packet_sender_len,
                i64
            ),
            ("auth_refresh_count", self.auth_refresh_count, i64),
            ("refresh_auth_elapsed_us", self.refresh_auth_elapsed_us, i64),
            ("packet_forward_count", self.packet_forward_count, i64),
            ("metrics_delay_us", self.metrics_delay_us, i64),
            (
                "accounts_of_interest_len",
                self.accounts_of_interest_len,
                i64
            ),
            (
                "programs_of_interest_len",
                self.programs_of_interest_len,
                i64
            ),
            ("flush_elapsed_us", self.flush_elapsed_us, i64),
        )
    }
}
