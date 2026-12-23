//! Global constants and default values.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

/// Fallback socket address when backend address is unknown.
/// Used in error messages when the real address is not available.
pub const UNKNOWN_SOCKET_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0);

/// Default internal `PostgreSQL` port.
///
/// Single source of truth for `Config::pg_internal_port`'s serde default
/// and for any address-derivation path that needs the internal PG port
/// (e.g. from Raft membership which only stores `raft_addr`).
///
/// WARNING: address derivation may be wrong if a node uses a non-standard
/// internal port — prefer explicit join/peer config.
pub const DEFAULT_PG_INTERNAL_PORT: u16 = 5434;

/// Default Prometheus metrics port — single source of truth for the
/// `PeerConfig::get_metrics_addr` fallback when `metrics_addr` is unset.
pub const DEFAULT_METRICS_PORT: u16 = 9090;

/// Default management API port — single source of truth for the
/// `PeerConfig::get_mgmt_addr` fallback when `mgmt_addr` is unset.
pub const DEFAULT_MGMT_PORT: u16 = 9091;

/// `PostgreSQL` major whose grammar the gateway's embedded SQL parser
/// (`pg_query`, see Cargo.toml) carries.
///
/// Bump together with the `pg_query` major, which is the PG major it embeds. A
/// server ahead of this still works — the analyzer fails closed on syntax
/// it cannot parse — but the startup probe warns so the gap is visible.
pub const EMBEDDED_PARSER_PG_MAJOR: u32 = 18;

/// Gateway buffer size (64KB)
pub const GATEWAY_BUFFER_SIZE: usize = 65536;

/// Maximum gateway buffer size (16MB) - prevents OOM from malicious large queries
pub const MAX_GATEWAY_BUFFER_SIZE: usize = 16 * 1024 * 1024;

/// Default cap on concurrent client connections.
///
/// Each holds two buffers and two file descriptors, so an unbounded accept
/// loop can exhaust memory or descriptors. Excess connections are dropped
/// until a slot frees; tunable via `max_connections`.
pub const DEFAULT_MAX_GATEWAY_CONNECTIONS: usize = 5_000;

/// Default connection timeout in milliseconds
pub const DEFAULT_CONNECTION_TIMEOUT_MS: u64 = 5_000;

/// Default idle timeout in milliseconds
pub const DEFAULT_IDLE_TIMEOUT_MS: u64 = 300_000; // 5 minutes

/// Max acceptable replication lag in bytes
pub const MAX_REPLICATION_LAG_BYTES: u64 = 16 * 1024 * 1024; // 16 MB

/// Max acceptable replication lag in seconds
pub const MAX_REPLICATION_LAG_SECONDS: f64 = 5.0;

/// Interval for checking replica health
pub const REPLICA_CHECK_INTERVAL_MS: u64 = 1_000;

/// Default timeout (ms) before a missing replica is dropped from
/// `synchronous_standby_names`.
///
/// 30 s tolerates a GC pause or transient network blip without widening
/// the RPO window. Operators with stricter RTO requirements can lower it
/// via `replica_disconnect_timeout_ms` in the TOML config; operators with
/// high-latency replicas can raise it.
pub const REPLICA_DISCONNECT_TIMEOUT_MS: u64 = 30_000;

/// Default Raft election timeout in milliseconds.
///
/// Source of truth for `Config::election_timeout_ms` default — see
/// `default_election_timeout` in `config::types`.
pub const DEFAULT_ELECTION_TIMEOUT_MS: u64 = 1_000;

/// Default Raft heartbeat interval in milliseconds.
///
/// Source of truth for `Config::heartbeat_interval_ms` default — see
/// `default_heartbeat_interval` in `config::types`. Must satisfy
/// `heartbeat * 2 < election_timeout` (enforced by `Config::validate`).
pub const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 250;

/// Wait time for fence lifting when a leader exists (leader failover in progress).
pub const FENCE_WAIT_TIMEOUT_SECS: u64 = 30;

/// Wait time for fence lifting when no leader is known (quorum loss — fail fast).
pub const FENCE_WAIT_NO_LEADER_TIMEOUT_SECS: u64 = 5;

/// Sync wait timeout in milliseconds
pub const SYNC_WAIT_TIMEOUT_MS: u64 = 5_000;

/// Sync check interval in milliseconds
pub const SYNC_CHECK_INTERVAL_MS: u64 = 100;

/// Bootstrap timeout in seconds
pub const BOOTSTRAP_TIMEOUT_SECS: u64 = 300; // 5 minutes

/// Bootstrap probe interval in milliseconds
pub const BOOTSTRAP_PROBE_INTERVAL_MS: u64 = 500;

/// Quorum detection threshold in milliseconds
pub const QUORUM_TIMEOUT_MS: u64 = 1_000;

/// Maximum Raft message size (64MB)
pub const MAX_RAFT_MESSAGE_SIZE: u64 = 64 * 1024 * 1024;

/// LSN catchup threshold for promotion under SYNC replication mode.
///
/// One `PostgreSQL` WAL block (8 KiB). Under `FIRST k (...)` sync
/// replication, the leader's last-acked LSN equals the slowest sync
/// replica's LSN by construction — there can be at most ~one in-flight
/// WAL block of divergence between them. A larger threshold would let an
/// async-lagged replica win an election while a sync replica with the
/// actual acked data is still recoverable, silently losing every write
/// committed in the lag window.
///
/// Trade-off vs liveness: a sync replica that's momentarily 9 KiB behind
/// (e.g. network blip during fsync) would be refused promotion. In
/// practice this is rare because the leader BLOCKS commits until sync
/// ack, so the sync replica's LSN tracks the leader's continuously. The
/// brief "leader wrote WAL but sync hasn't seen it" window is bounded by
/// one WAL block; the 8 KiB tolerance covers it without opening data-loss
/// space.
pub const LSN_CATCHUP_THRESHOLD_BYTES_SYNC: u64 = 8_192;

/// LSN catchup threshold for promotion under ASYNC replication mode.
///
/// 16 MB. With no sync replica, the cluster has a published RPO equal to
/// the maximum replication lag we'd accept (`MAX_REPLICATION_LAG_BYTES`).
/// Within 16 MB of a voter's WAL is the boundary at which a replica is
/// "fresh enough" to win its vote under a fully-async durability contract.
/// Tighter here would deadlock async clusters under transient lag; looser
/// would silently extend the published RPO.
pub const LSN_CATCHUP_THRESHOLD_BYTES_ASYNC: u64 = 16_000_000;

/// Pick the catch-up threshold matching the local node's current sync
/// replication mode.
///
/// The local view is the best we have — a voter that
/// thinks sync is on will reject more strictly than one that thinks it's
/// off, and rejection is final on that voter (the candidate still needs
/// a majority to be elected, so the strictest voter sets the floor).
#[must_use]
pub const fn lsn_catchup_threshold_for(sync_active: bool) -> u64 {
    if sync_active {
        LSN_CATCHUP_THRESHOLD_BYTES_SYNC
    } else {
        LSN_CATCHUP_THRESHOLD_BYTES_ASYNC
    }
}

/// Metrics sync interval in milliseconds.
/// Batches atomic counter updates to Prometheus gauges.
pub const METRICS_SYNC_INTERVAL_MS: u64 = 250;

/// Replication lag threshold for "synced" status (1MB).
/// Nodes within this lag are considered synchronized with leader.
pub const SYNC_LAG_THRESHOLD_BYTES: u64 = 1_048_576;

/// Management API default rate limit (requests per second per IP).
pub const MGMT_API_RATE_LIMIT_RPS: u64 = 100;

/// Management API max join retries for transient membership conflicts.
pub const MGMT_API_JOIN_MAX_RETRIES: u32 = 10;

/// Management API join retry delay in milliseconds.
pub const MGMT_API_JOIN_RETRY_DELAY_MS: u64 = 100;

/// Membership apply wait timeout in seconds.
pub const MEMBERSHIP_APPLY_TIMEOUT_SECS: u64 = 5;

/// How often leader should verify/create replication slots for cluster members.
/// Slot checks are relatively expensive (psql shell-out), so keep this coarse.
pub const REPLICATION_SLOT_ENSURE_INTERVAL_SECS: u64 = 30;

/// Maximum `pg_rewind` retry attempts.
/// Used when rewinding a divergent timeline - the source may not be immediately available.
pub const PG_REWIND_MAX_RETRIES: u32 = 10;

/// Delay between `pg_rewind` retry attempts in milliseconds.
pub const PG_REWIND_RETRY_DELAY_MS: u64 = 1_000;

/// How long a transfer holds writes closed for the target to flush the last of
/// this node's WAL.
pub const LEADERSHIP_TRANSFER_DRAIN_MS: u64 = 2_000;

/// How long a transfer waits to see a new leader.
pub const LEADERSHIP_TRANSFER_WAIT_MS: u64 = 10_000;

/// How long this node may be Raft leader without its `PostgreSQL` being primary
/// before it hands leadership to a peer that can serve.
///
/// A leader whose standby never reaches a consistent recovery state cannot be
/// promoted by any means — the probe fails, `pg_ctl promote` refuses, and
/// nothing readable on the node distinguishes it from a healthy primary — so
/// yielding is the only recovery that does not touch data. See
/// [`crate::governor::promotion_watchdog`].
///
/// Well past any legitimate promotion, which is a `pg_controldata` read, an LSN
/// probe and a `pg_ctl promote`, and past a cold start with `pg_rewind`'s
/// [`PG_REWIND_MAX_RETRIES`] x [`PG_REWIND_RETRY_DELAY_MS`] of retries. Short
/// enough that a wedge is a minute of lost writes rather than an outage nobody
/// bounded.
pub const LEADER_WITHOUT_PRIMARY_YIELD_MS: u64 = 60_000;

/// Client timeout for the yield's call to this node's own transfer-leadership
/// endpoint. Exceeds the management API's own request timeout, so the yield
/// hears the endpoint's decision.
pub const LEADERSHIP_YIELD_CLIENT_TIMEOUT_SECS: u64 = 35;

/// Minimum spacing between yields driven by
/// [`LEADER_WITHOUT_PRIMARY_YIELD_MS`]: a peer that could not take over a
/// moment ago usually still cannot.
pub const LEADER_YIELD_COOLDOWN_MS: u64 = 15_000;

/// Max supervisor-lock wait in `/internal/elect-readiness`; `pg_rewind` and
/// restart-to-follow hold the lock for seconds.
pub const ELECT_READINESS_SUPERVISOR_WAIT_SECS: u64 = 10;

/// Client timeout for the readiness call. Must exceed
/// [`ELECT_READINESS_SUPERVISOR_WAIT_SECS`] so a busy target answers rather
/// than times out.
pub const ELECT_READINESS_CLIENT_TIMEOUT_SECS: u64 = 12;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;
    use std::hint::black_box;

    #[test]
    fn test_buffer_sizes_are_sensible() {
        let gateway_buffer_size = black_box(GATEWAY_BUFFER_SIZE);
        let max_gateway_buffer_size = black_box(MAX_GATEWAY_BUFFER_SIZE);
        let max_raft_message_size = black_box(MAX_RAFT_MESSAGE_SIZE);

        // Gateway buffer should be smaller than max
        assert!(gateway_buffer_size < max_gateway_buffer_size);

        // Max buffer should be at least 1MB (to handle large queries)
        assert!(max_gateway_buffer_size >= 1024 * 1024);

        // Max Raft message should be large enough for snapshots
        assert!(max_raft_message_size >= max_gateway_buffer_size as u64);
    }

    #[test]
    fn test_timeout_relationships() {
        let default_heartbeat_interval_ms = black_box(DEFAULT_HEARTBEAT_INTERVAL_MS);
        let default_election_timeout_ms = black_box(DEFAULT_ELECTION_TIMEOUT_MS);
        let sync_check_interval_ms = black_box(SYNC_CHECK_INTERVAL_MS);
        let sync_wait_timeout_ms = black_box(SYNC_WAIT_TIMEOUT_MS);
        let bootstrap_probe_interval_ms = black_box(BOOTSTRAP_PROBE_INTERVAL_MS);
        let bootstrap_timeout_secs = black_box(BOOTSTRAP_TIMEOUT_SECS);

        // Heartbeat must be smaller than election timeout to allow multiple heartbeats
        // before election timeout triggers. At least 2 heartbeats should fit.
        assert!(
            default_heartbeat_interval_ms * 2 < default_election_timeout_ms,
            "Should fit at least 2 heartbeats in election timeout"
        );

        // Sync check should be smaller than sync wait timeout
        assert!(sync_check_interval_ms * 10 < sync_wait_timeout_ms);

        // Bootstrap probe should be much smaller than bootstrap timeout
        assert!(bootstrap_probe_interval_ms * 100 < bootstrap_timeout_secs * 1000);
    }

    #[test]
    #[allow(
        clippy::similar_names,
        reason = "binding names mirror the constant names they wrap (sync vs async)"
    )]
    fn test_replication_thresholds() {
        let sync_lag_threshold_bytes = black_box(SYNC_LAG_THRESHOLD_BYTES);
        let lsn_catchup_threshold_bytes_sync = black_box(LSN_CATCHUP_THRESHOLD_BYTES_SYNC);
        let lsn_catchup_threshold_bytes_async = black_box(LSN_CATCHUP_THRESHOLD_BYTES_ASYNC);
        let max_replication_lag_bytes = black_box(MAX_REPLICATION_LAG_BYTES);

        // Sync lag threshold should be less than max replication lag
        assert!(sync_lag_threshold_bytes < max_replication_lag_bytes);

        // The sync-mode catch-up threshold must be much tighter than the
        // async one — otherwise an async-lagged replica can win an
        // election while a sync replica with the actual ack'd data is
        // still recoverable. Both thresholds drifting toward each other
        // reopens that silent data-loss window.
        assert!(lsn_catchup_threshold_bytes_sync < lsn_catchup_threshold_bytes_async / 100);

        // Async catch-up threshold should be reasonable (not larger than
        // max lag), matching the published RPO under async durability.
        assert!(lsn_catchup_threshold_bytes_async <= max_replication_lag_bytes);

        // Helper picks the right one per mode.
        assert_eq!(
            lsn_catchup_threshold_for(true),
            lsn_catchup_threshold_bytes_sync,
        );
        assert_eq!(
            lsn_catchup_threshold_for(false),
            lsn_catchup_threshold_bytes_async,
        );
    }

    #[test]
    fn test_port_uniqueness() {
        // The three canonical defaults must be distinct — a serde-default
        // collision would mean two services bind the same port without any
        // operator action.
        let ports = [
            DEFAULT_PG_INTERNAL_PORT,
            DEFAULT_METRICS_PORT,
            DEFAULT_MGMT_PORT,
        ];

        for (i, port) in ports.iter().enumerate() {
            for (j, other) in ports.iter().enumerate() {
                if i != j {
                    assert_ne!(port, other, "Ports at indices {i} and {j} are identical");
                }
            }
        }
    }

    #[test]
    fn test_a_transfer_answers_within_the_request_timeout() {
        assert!(
            black_box(ELECT_READINESS_CLIENT_TIMEOUT_SECS)
                > black_box(ELECT_READINESS_SUPERVISOR_WAIT_SECS),
            "a busy target must answer before its caller gives up"
        );
        let worst_ms = black_box(ELECT_READINESS_CLIENT_TIMEOUT_SECS) * 1_000
            + black_box(LEADERSHIP_TRANSFER_DRAIN_MS)
            + black_box(LEADERSHIP_TRANSFER_WAIT_MS);
        assert!(
            worst_ms < crate::observability::management_api::MGMT_API_REQUEST_TIMEOUT_SECS * 1_000,
            "readiness, drain and handover ({worst_ms} ms) must fit in one request"
        );
    }

    #[test]
    fn test_retry_parameters_sensible() {
        let mgmt_api_join_retry_delay_ms = black_box(MGMT_API_JOIN_RETRY_DELAY_MS);
        let mgmt_api_join_max_retries = black_box(MGMT_API_JOIN_MAX_RETRIES);

        // Retry delay should not be too short (avoid CPU spinning)
        assert!(mgmt_api_join_retry_delay_ms >= 50);

        // Max retries should give reasonable total wait time
        let total_wait = u64::from(mgmt_api_join_max_retries) * mgmt_api_join_retry_delay_ms;
        assert!(total_wait >= 500, "Total retry time too short");
        assert!(total_wait <= 10_000, "Total retry time too long");
    }
}
