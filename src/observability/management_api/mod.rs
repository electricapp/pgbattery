//! Management API server for cluster operations.
//!
//! Provides HTTP endpoints for:
//! - Cluster membership management (join, promote, remove)
//! - Leader discovery
//! - Health checks
//! - Backup management
//!
//! # Security Note
//!
//! For production deployments, this API should be protected by:
//! - Network isolation (only accessible from internal network)
//! - TLS termination via reverse proxy
//! - Rate limiting via reverse proxy
//! - Authentication via mTLS or API tokens
//!
//! Built-in auth support:
//! - `management_api_token` is required for mutating endpoints.
//! - If unset, mutating routes return `503 Service Unavailable`.
//!
//! Use a reverse proxy like `nginx`, `HAProxy`, or `envoy` for TLS termination and rate limiting.

mod backup;
mod cluster;
mod cutover;
mod debug;
mod discovery;
mod lsn;
mod upgrade;

use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Serialize;
use std::time::Duration as StdDuration;
use tower_http::timeout::TimeoutLayer;

use openraft::alias::StoredMembershipOf;
use openraft::async_runtime::WatchReceiver as _;
use parking_lot::{Mutex, RwLock};
use tokio::sync::watch;
use tracing::info;

use crate::config::RedactedSecret;
use crate::governor::pg_control::DrainSession;
use crate::governor::raft::{Raft, TypeConfig, known_leader};
use crate::governor::state_machine::{ClusterState, NodeId};
use crate::observability::debug_events::DebugEventBuffer;

// Re-export types used externally
pub use backup::{
    BackupCreateResponse, BackupItemResponse, BackupListResponse, BackupRestoreResponse,
};
pub use cluster::{MemberInfo, MembershipResponse, TransferResponse};
pub use cutover::{
    AdvanceSequencesRequest, AdvanceSequencesResponse, CutoverActionResponse,
    CutoverStatusResponse, DonorRetentionResponse, DonorRisk, SchemaDigestResponse, SequenceValue,
    SequenceValuesResponse, SubscriptionProgressResponse, donor_wal_risk,
};
pub use discovery::{
    ClusterIdentityResponse, JoinInfoResponse, LeaderResponse, NodeDiscoveryInfo, NodesResponse,
    PeerInfo, VersionResponse,
};
pub use lsn::{LagResponse, ReportLsnRequest, ReportLsnResponse};
pub use upgrade::{
    BlueGreenPreflightHttpResponse, BlueGreenPreflightReport, BlueGreenPreflightRequest,
    PostgresBinDirInfo, PostgresBinsResponse, PostgresStatusResponse, PostgresUpgradeApplyRequest,
    PostgresUpgradeApplyResponse, PostgresUpgradeConfirmRequest, PostgresUpgradeConfirmResponse,
    PostgresUpgradePreflightRequest, PostgresUpgradePreflightResponse,
    PostgresUpgradeRejoinRequest, PostgresUpgradeRejoinResponse, PostgresUpgradeRollbackRequest,
    PostgresUpgradeRollbackResponse, SelfUpgradeHttpRequest, SelfUpgradeResponse,
    UpgradeRecordResponse, UpgradeRecordStep,
};

/// Re-export `JoinRequest` from cluster module
pub use crate::cluster::JoinRequest;

/// Shared state for the management API
pub struct ManagementApiState {
    pub node_id: NodeId,
    pub raft: Arc<Raft>,
    /// The local server, whose writes a transfer drains to its target.
    pub drain: Box<dyn DrainSession>,
    pub cluster_state: Arc<RwLock<ClusterState>>,
    /// This node's lease, which carries the promotion hold-down anchor.
    pub lease: crate::governor::SharedLeaseState,
    /// Members' WAL positions as this node last heard them (soft state).
    pub wal_positions: crate::governor::wal_positions::SharedWalPositions,
    /// `PostgreSQL` manager for creating replication slots (`None` for witness nodes)
    pub postgres_manager: Option<Arc<tokio::sync::Mutex<crate::supervisor::Supervisor>>>,
    /// Backup manager (None for witness nodes or if backups disabled)
    pub backup_manager: Option<Arc<crate::supervisor::BackupManager>>,
    /// Shared token for protected mutating endpoints.
    pub management_api_token: Option<RedactedSecret>,
    /// Debug event buffer for state transitions
    /// Shared with the transition observer in `app.rs`, which is what actually
    /// fills it. Held as its own `Arc` rather than inline because this struct
    /// is moved into `start_management_api`: an inline buffer is reachable only
    /// by the HTTP handlers that read it, so every emitter would be
    /// uncallable and the endpoint would always return an empty list.
    pub debug_events: Arc<DebugEventBuffer>,
    /// One leadership transfer at a time; a second is refused.
    pub transfer_lock: tokio::sync::Mutex<()>,
    /// One membership change at a time. A newcomer commits its addresses and
    /// then its membership entry, and any other membership entry applied in
    /// between drops the addresses of a node that is no member yet.
    pub membership_lock: tokio::sync::Mutex<()>,
    /// Where a change of voters waits for the reconciler to allow it.
    pub voter_change: crate::governor::voter_change::SharedVoterChange,
    /// Serializes backup create/restore: two restores (or a restore racing a
    /// create) on the same PGDATA corrupt it, and the supervisor lock doesn't
    /// cover dump restores or create. `try_lock` fast-fails the second request.
    pub backup_lock: tokio::sync::Mutex<()>,
    /// Serializes self-upgrade: two concurrent replace-and-restart races would
    /// leave the on-disk binary indeterminate.
    pub upgrade_lock: tokio::sync::Mutex<()>,
    /// Process-level shutdown sender — self-upgrade signals this after the
    /// binary is replaced so the supervisor/container restarts into the new
    /// binary (same channel lease-enforcement uses).
    pub shutdown_tx: watch::Sender<bool>,
    /// Fixed 1s-window count of auth *failures*, to throttle brute force.
    /// Valid tokens bypass it, so a legitimate caller is never limited.
    pub auth_failures: Mutex<(std::time::Instant, u64)>,
    /// Where this node's `PostgreSQL` lives, for the identity endpoint.
    ///
    /// Paths rather than the supervisor handle: reading the control file must
    /// not queue behind a demote holding the supervisor lock, which can run
    /// for minutes. `None` on a witness, which has no `PostgreSQL`.
    /// Interior mutability so Track B can retarget after `pg_upgrade`.
    pub pg_paths: Mutex<Option<PgPaths>>,
    /// The config file this process was started from. Track B retargets
    /// rewrite its `pg_bin_dir` / `pg_data_dir` keys so the active-PG pointer
    /// survives a restart; `None` means there is no file to rewrite and every
    /// retarget site must warn the operator loudly instead.
    pub config_path: Option<std::path::PathBuf>,
    /// Gateway/lease fence watch — Track B sets `upgrade_frozen` here so every
    /// gateway connection refuses queries without a second channel.
    pub fence_tx: watch::Sender<crate::governor::raft::FenceState>,
    /// `Config::cluster_id` — the identity cutover authority records name.
    pub cluster_id: Arc<str>,
    /// `Config::awaits_write_authority_from` — the recipient-side boot fence.
    /// Config speaks only until this cluster's own log records an authority
    /// entry; handlers must read authority through
    /// `Governor::cutover_authority_projection`, never the raw log state.
    pub awaits_write_authority_from: Option<Arc<str>>,
    /// `Config::client_fence_roles`, for the seed to fence in its own
    /// transaction what its restore grants.
    pub client_fence_roles: Vec<String>,
    /// `Config::accept_unverified_self_upgrade`.
    pub accept_unverified_self_upgrade: bool,
}

/// The two paths needed to read a data directory's control file, plus Track B
/// dual-bin-dir map and optional WAL archive root.
#[derive(Debug, Clone)]
pub struct PgPaths {
    pub bin_dir: std::path::PathBuf,
    pub data_dir: std::path::PathBuf,
    pub bin_dirs: std::collections::BTreeMap<String, std::path::PathBuf>,
    pub wal_archive_dir: Option<std::path::PathBuf>,
}

impl ManagementApiState {
    /// The leader as this node knows it ([`known_leader`]).
    fn leader(&self) -> Option<NodeId> {
        known_leader(&self.raft.metrics().borrow_watched())
    }

    fn leads(&self) -> bool {
        self.leader() == Some(self.node_id)
    }

    /// The leader and the membership, read at one instant.
    fn leader_and_membership(&self) -> (Option<NodeId>, Arc<StoredMembershipOf<TypeConfig>>) {
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        (known_leader(&m), Arc::clone(&m.membership_config))
    }
}

impl std::fmt::Debug for ManagementApiState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagementApiState")
            .field("node_id", &self.node_id)
            .field("has_postgres_manager", &self.postgres_manager.is_some())
            .field("has_backup_manager", &self.backup_manager.is_some())
            .field("auth_required", &self.management_api_token.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Serialize)]
struct AuthErrorResponse {
    success: bool,
    message: String,
}

/// Constant-time byte comparison.
///
/// Returns `true` if the two slices have equal length and identical contents.
/// The loop always walks the longer input and accumulates bitwise differences
/// so the observed runtime does not depend on *where* the first mismatch
/// occurs — preventing a network attacker from recovering the expected token
/// byte-by-byte via timing side-channel. This is the `subtle` crate's
/// `ConstantTimeEq` semantics, inlined here to avoid adding a dependency
/// just for a single ~10-line function.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn parse_bearer_token(header_value: &str) -> Option<&str> {
    let trimmed = header_value.trim();
    let (scheme, token) = trimmed.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    if token.is_empty() {
        return None;
    }
    Some(token)
}

fn request_token(headers: &axum::http::HeaderMap) -> Option<Cow<'_, str>> {
    // An empty header value is no token, mirroring `parse_bearer_token`'s
    // emptiness check. Treating it as a candidate would let it match an
    // (invalidly) empty configured token and authenticate everyone.
    if let Some(raw) = headers.get("x-pgbattery-token")
        && let Ok(value) = raw.to_str()
        && !value.is_empty()
    {
        return Some(Cow::Borrowed(value));
    }
    if let Some(raw) = headers.get(header::AUTHORIZATION)
        && let Ok(value) = raw.to_str()
        && let Some(token) = parse_bearer_token(value)
    {
        return Some(Cow::Owned(token.to_string()));
    }
    None
}

/// Run the handler in a task of its own: a client that disconnects drops the
/// request's future, and with it whatever the handler had half done.
async fn run_to_completion(request: Request, next: Next) -> Response {
    tokio::spawn(next.run(request)).await.unwrap_or_else(|e| {
        tracing::error!(error = %e, "Management handler panicked");
        StatusCode::INTERNAL_SERVER_ERROR.into_response()
    })
}

async fn require_management_token(
    State(state): State<Arc<ManagementApiState>>,
    request: Request,
    next: Next,
) -> Response {
    let Some(expected_token) = state
        .management_api_token
        .as_ref()
        .map(RedactedSecret::as_str)
    else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(AuthErrorResponse {
                success: false,
                message:
                    "Mutating management API routes are disabled. Set PGBATTERY_MANAGEMENT_API_TOKEN (or `management_api_token` in pgbattery.toml) on the server, then restart."
                        .to_string(),
            }),
        )
            .into_response();
    };

    let provided = request_token(request.headers());
    let matches = provided
        .as_deref()
        .is_some_and(|p| constant_time_eq(p.as_bytes(), expected_token.as_bytes()));
    if matches {
        return next.run(request).await;
    }

    metrics::counter!("pgbattery_management_api_auth_failures").increment(1);

    // Throttle brute force: cap auth failures per 1s window. Valid tokens
    // return above, so this never limits a legitimate caller.
    let now = std::time::Instant::now();
    let over_limit = {
        let mut window = state.auth_failures.lock();
        if now.duration_since(window.0) >= StdDuration::from_secs(1) {
            *window = (now, 0);
        }
        window.1 = window.1.saturating_add(1);
        window.1 > crate::config::constants::MGMT_API_RATE_LIMIT_RPS
    };
    if over_limit {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(AuthErrorResponse {
                success: false,
                message: "Too many failed authentication attempts; slow down".to_string(),
            }),
        )
            .into_response();
    }

    (
        StatusCode::UNAUTHORIZED,
        Json(AuthErrorResponse {
            success: false,
            message: "Unauthorized: missing or invalid management API token".to_string(),
        }),
    )
        .into_response()
}

/// 1 MiB request-body cap is comfortably above the largest legitimate payload
/// (a `JoinRequest` with TLS-cert metadata is < 8 KiB) and well below the level
/// where an unauthenticated caller could OOM the process. Without this, axum's
/// default cap (2 MiB) applies — still bounded, but make the policy explicit at
/// the configuration site.
const MGMT_API_BODY_LIMIT_BYTES: usize = 1024 * 1024;

/// 30 s per-request timeout catches slowloris-style stalls on the HTTP layer;
/// individual handlers that need longer (e.g. transfer-leadership) already
/// implement their own internal budgets, and the timeout layer applies to the
/// request lifecycle as observed by axum, not to in-flight work after a
/// streaming response has begun.
pub(crate) const MGMT_API_REQUEST_TIMEOUT_SECS: u64 = 30;

/// The wedge watchdog calls transfer-leadership on this node's own API. A
/// caller that gives up first turns the endpoint's refusal into a timeout, and
/// the watchdog would then retry against an answer it never read.
const _: () = assert!(
    crate::config::constants::LEADERSHIP_YIELD_CLIENT_TIMEOUT_SECS > MGMT_API_REQUEST_TIMEOUT_SECS,
    "the leadership-yield client must outlast the management API's request timeout"
);

/// Start the management API server.
///
/// # Errors
/// Returns an error if the listener cannot bind to `addr` or the server exits
/// with a fatal error.
#[allow(clippy::too_many_lines, reason = "route table is one readable block")]
pub async fn start_management_api(
    addr: SocketAddr,
    state: Arc<ManagementApiState>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    // Token-protected routes. Mutations *and* the debug endpoints sit here:
    // `/debug/events` and `/debug/state` leak cluster membership + recent
    // state-transition events, which is enough for an attacker on the
    // management network to map the cluster and time attacks against
    // leadership transfers. They are still useful for chaos testing and
    // for-cause troubleshooting, but neither is appropriate for an
    // unauthenticated caller.
    let protected_routes = Router::new()
        .route(
            "/api/v1/cluster/transfer-leadership/{target_node_id}",
            post(cluster::transfer_leadership),
        )
        .route("/internal/elect-readiness", post(cluster::elect_readiness))
        .route("/api/v1/cluster/join", post(cluster::join_cluster))
        // LSN reporting is a write path (updates Raft state), so protect it too.
        .route("/api/v1/cluster/report-lsn", post(lsn::report_lsn))
        .route(
            "/api/v1/cluster/promote/{node_id}",
            post(cluster::promote_node),
        )
        .route(
            "/api/v1/cluster/remove/{node_id}",
            post(cluster::remove_node),
        )
        // Backup inventory is token-gated: it leaks absolute filesystem paths,
        // the backup schedule, and database sizes (recon), and drives a
        // recursive stat walk of every full-backup tree — an unauthenticated
        // disk-I/O amplification vector. It is a diagnostic, not a discovery
        // endpoint, so it belongs behind the token like the debug endpoints.
        .route("/api/v1/backup/list", get(backup::list_backups))
        // Token-gated like backup/list and for the same reasons: both leak
        // absolute filesystem paths (recon) and the bins probe spawns a
        // `postgres --version` per configured bindir per request — an
        // unauthenticated subprocess-amplification vector.
        .route("/api/v1/postgres/bins", get(upgrade::get_postgres_bins))
        .route("/api/v1/postgres/status", get(upgrade::get_postgres_status))
        // Debug endpoints (for chaos testing and troubleshooting). GET-only
        // but still token-gated — see comment block above.
        .route("/debug/events", get(debug::get_events))
        .route("/debug/state", get(debug::get_state))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_management_token,
        ));

    // Token-protected like the routes above, but each runs to its end whatever
    // the request does: exempt from the shared request timeout, and detached
    // from the client (`run_to_completion`). A full restore holds the
    // supervisor lock across stop() -> restore -> start(); cancelled between
    // the two, it would release the lock over a stopped PostgreSQL and a
    // directory its copy thread is still writing. A multi-GB restore
    // legitimately exceeds 30 s; these handlers bound their own work.
    let backup_routes = Router::new()
        .route("/api/v1/backup/create", post(backup::create_backup))
        .route("/api/v1/backup/restore", post(backup::restore_backup))
        // Self-upgrade downloads a multi-hundred-MB binary under cosign verify;
        // same timeout exemption as backup restore.
        .route("/api/v1/admin/self-upgrade", post(upgrade::self_upgrade))
        .route(
            "/api/v1/cluster/finalize-upgrade",
            post(cluster::finalize_upgrade),
        )
        .route(
            "/api/v1/admin/postgres-upgrade/preflight",
            post(upgrade::postgres_upgrade_preflight),
        )
        .route(
            "/api/v1/admin/postgres-upgrade/blue-green/preflight",
            post(upgrade::blue_green_preflight),
        )
        .route("/api/v1/admin/cutover/arm", post(cutover::cutover_arm))
        .route("/api/v1/admin/cutover/seal", post(cutover::cutover_seal))
        .route(
            "/api/v1/admin/cutover/drain-observed",
            post(cutover::cutover_drain_observed),
        )
        .route(
            "/api/v1/admin/cutover/transfer",
            post(cutover::cutover_transfer),
        )
        .route("/api/v1/admin/cutover/abort", post(cutover::cutover_abort))
        .route(
            "/api/v1/admin/cutover/force-transfer",
            post(cutover::cutover_force_transfer),
        )
        .route(
            "/api/v1/admin/cutover/receive-authority",
            post(cutover::cutover_receive_authority),
        )
        .route("/api/v1/admin/cutover/seed", post(cutover::seed_recipient))
        .route(
            "/api/v1/cutover/subscription-progress",
            get(cutover::get_subscription_progress),
        )
        .route(
            "/api/v1/cutover/donor-retention",
            get(cutover::get_donor_retention),
        )
        .route(
            "/api/v1/cutover/schema-digest",
            get(cutover::get_schema_digest),
        )
        .route(
            "/api/v1/cutover/sequence-values",
            get(cutover::get_sequence_values),
        )
        .route(
            "/api/v1/admin/cutover/advance-sequences",
            post(cutover::advance_sequences),
        )
        .route(
            "/api/v1/admin/postgres-upgrade/record",
            post(upgrade::commit_upgrade_step).get(upgrade::get_upgrade_record),
        )
        .route("/api/v1/admin/postgres/stop", post(upgrade::stop_postgres))
        .route(
            "/api/v1/admin/postgres-upgrade/apply",
            post(upgrade::postgres_upgrade_apply),
        )
        .route(
            "/api/v1/admin/postgres-upgrade/rejoin",
            post(upgrade::postgres_upgrade_rejoin),
        )
        .route(
            "/api/v1/admin/postgres-upgrade/confirm",
            post(upgrade::postgres_upgrade_confirm),
        )
        .route(
            "/api/v1/admin/postgres-upgrade/rollback",
            post(upgrade::postgres_upgrade_rollback),
        )
        .route_layer(middleware::from_fn(run_to_completion))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_management_token,
        ));

    // Fast routes (public discovery + the bounded protected mutations) carry
    // the slowloris timeout; the timeout is applied here, before merging the
    // exempt backup routes, so it wraps only these.
    let timed_routes = Router::new()
        // Health check
        .route("/health", get(health_check))
        // This node's binary + wire/store schema versions (Track A preflight SoT)
        .route("/api/v1/version", get(discovery::get_version))
        .route("/api/v1/cutover/status", get(cutover::get_cutover_status))
        // Leader discovery
        .route("/api/v1/cluster/leader", get(discovery::get_leader))
        // Node discovery (for CLI auto-discovery)
        .route("/api/v1/cluster/nodes", get(discovery::get_nodes))
        // Which cluster this node's data belongs to, so a starting node can
        // tell whether the cluster answering it is its own before acting on
        // what it says.
        .route(
            "/api/v1/cluster/identity",
            get(discovery::get_cluster_identity),
        )
        // Join info (for simplified join command)
        .route("/api/v1/cluster/join-info", get(discovery::get_join_info))
        // Replication lag (for health-based promotion)
        .route("/api/v1/cluster/node/{node_id}/lag", get(lsn::get_node_lag))
        // Membership operations
        .route("/api/v1/cluster/members", get(cluster::list_members))
        .merge(protected_routes)
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            StdDuration::from_secs(MGMT_API_REQUEST_TIMEOUT_SECS),
        ));

    let promoter_state = Arc::clone(&state);
    let app = timed_routes
        .merge(backup_routes)
        // Body limit applies to every route (create/restore bodies are tiny).
        .layer(DefaultBodyLimit::max(MGMT_API_BODY_LIMIT_BYTES))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    // Lives and dies with the server: it acts through the same state and
    // membership lock as the /promote handler.
    let promoter = tokio::spawn(cluster::promote_intended_voters(
        promoter_state,
        shutdown_rx.clone(),
    ));
    info!(
        addr = %addr,
        "Management API server started (use reverse proxy for rate limiting in production)"
    );

    let served = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.changed().await;
        })
        .await;
    promoter.abort();
    served?;

    info!("Management API server stopped");
    Ok(())
}

/// Health check endpoint
async fn health_check() -> &'static str {
    "OK"
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use axum::http::HeaderMap;

    use super::*;

    // ── parse_bearer_token ────────────────────────────────────────────────────

    #[test]
    fn test_parse_bearer_valid() {
        assert_eq!(parse_bearer_token("Bearer abc123"), Some("abc123"));
    }

    #[test]
    fn test_parse_bearer_case_insensitive() {
        assert_eq!(parse_bearer_token("bearer my-token"), Some("my-token"));
        assert_eq!(parse_bearer_token("BEARER my-token"), Some("my-token"));
    }

    #[test]
    fn test_parse_bearer_wrong_scheme() {
        assert_eq!(parse_bearer_token("Basic abc123"), None);
        assert_eq!(parse_bearer_token("Token abc123"), None);
    }

    #[test]
    fn test_parse_bearer_empty_token() {
        assert_eq!(parse_bearer_token("Bearer "), None);
    }

    #[test]
    fn test_parse_bearer_no_space() {
        assert_eq!(parse_bearer_token("Bearertoken"), None);
    }

    #[test]
    fn test_parse_bearer_empty_string() {
        assert_eq!(parse_bearer_token(""), None);
    }

    // ── request_token ────────────────────────────────────────────────────────

    #[test]
    fn test_request_token_x_pgbattery_header() {
        let mut headers = HeaderMap::new();
        headers.insert("x-pgbattery-token", "secret".parse().unwrap());
        assert_eq!(request_token(&headers).as_deref(), Some("secret"));
    }

    #[test]
    fn test_request_token_authorization_bearer() {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer secret".parse().unwrap());
        assert_eq!(request_token(&headers).as_deref(), Some("secret"));
    }

    #[test]
    fn test_request_token_no_headers() {
        let headers = HeaderMap::new();
        assert!(request_token(&headers).is_none());
    }

    #[test]
    fn test_request_token_wrong_scheme() {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Basic dXNlcjpwYXNz".parse().unwrap());
        assert!(request_token(&headers).is_none());
    }

    #[test]
    fn test_request_token_empty_x_header_is_no_token() {
        let mut headers = HeaderMap::new();
        headers.insert("x-pgbattery-token", "".parse().unwrap());
        assert!(request_token(&headers).is_none());
    }

    #[test]
    fn test_request_token_empty_x_header_falls_through_to_bearer() {
        let mut headers = HeaderMap::new();
        headers.insert("x-pgbattery-token", "".parse().unwrap());
        headers.insert(header::AUTHORIZATION, "Bearer secret".parse().unwrap());
        assert_eq!(request_token(&headers).as_deref(), Some("secret"));
    }

    #[test]
    fn test_constant_time_eq_matches_std_equality() {
        assert!(constant_time_eq(b"", b""));
        assert!(constant_time_eq(b"token", b"token"));
        assert!(!constant_time_eq(b"token", b"Token"));
        assert!(!constant_time_eq(b"tokenx", b"token"));
        assert!(!constant_time_eq(b"", b"a"));
        assert!(!constant_time_eq(b"a", b""));
        // Early vs late mismatch should both return false without short-circuiting.
        assert!(!constant_time_eq(
            b"aaaaaaaaaaaaaaaaaaaa",
            b"baaaaaaaaaaaaaaaaaaa"
        ));
        assert!(!constant_time_eq(
            b"aaaaaaaaaaaaaaaaaaaa",
            b"aaaaaaaaaaaaaaaaaaab"
        ));
    }

    #[test]
    fn test_request_token_x_header_takes_precedence() {
        let mut headers = HeaderMap::new();
        headers.insert("x-pgbattery-token", "from-x-header".parse().unwrap());
        headers.insert(header::AUTHORIZATION, "Bearer from-bearer".parse().unwrap());
        // x-pgbattery-token is checked first
        assert_eq!(request_token(&headers).as_deref(), Some("from-x-header"));
    }

    /// Ctrl-C in `pgbattery backup restore` must not leave a half-restored
    /// directory behind an unlocked supervisor.
    #[tokio::test]
    async fn a_handler_outlives_the_client_that_asked_for_it() {
        use axum::routing::post;
        use tokio::sync::Notify;
        use tower::ServiceExt as _;

        let (done_tx, mut done_rx) = tokio::sync::mpsc::channel(1);
        let (began, client_gone) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (begins, waits_for) = (Arc::clone(&began), Arc::clone(&client_gone));
        let restore = move || async move {
            begins.notify_one();
            waits_for.notified().await;
            done_tx.send(()).await.unwrap();
        };
        let app = Router::<()>::new()
            .route("/restore", post(restore))
            .route_layer(middleware::from_fn(run_to_completion));
        let request = Request::post("/restore")
            .body(axum::body::Body::empty())
            .unwrap();

        // The request is dropped with the handler in the middle of its work.
        tokio::select! {
            answer = app.oneshot(request) => panic!("answered early: {answer:?}"),
            () = began.notified() => {}
        }
        client_gone.notify_one();
        assert_eq!(done_rx.recv().await, Some(()));
    }

    /// The layering the backup-timeout exemption depends on: a `TimeoutLayer`
    /// applied to a sub-router *before* it is merged must NOT wrap the routes
    /// merged in afterwards. If this ever regresses (e.g. the timeout moves onto
    /// the combined router), a long restore could be cancelled between `stop()`
    /// and `start()` and self-shutdown the node mid-restore.
    #[tokio::test(start_paused = true)]
    async fn timeout_scoped_before_merge_does_not_wrap_merged_routes() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use axum::routing::get;
        use std::time::Duration as StdDuration;
        use tower::ServiceExt as _;

        async fn slow() -> &'static str {
            tokio::time::sleep(StdDuration::from_millis(250)).await;
            "ok"
        }

        // Fast group carries a short timeout, applied before the merge — exactly
        // how `start_management_api` scopes the request timeout to `timed_routes`.
        let timed =
            Router::<()>::new()
                .route("/timed", get(slow))
                .layer(TimeoutLayer::with_status_code(
                    StatusCode::REQUEST_TIMEOUT,
                    StdDuration::from_millis(50),
                ));
        // Exempt group (the backup routes) merged in afterwards.
        let exempt = Router::<()>::new().route("/exempt", get(slow));
        let app = timed.merge(exempt);

        let timed_status = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/timed")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status();
        assert_eq!(
            timed_status,
            StatusCode::REQUEST_TIMEOUT,
            "the timed route's slow handler must be cut off by the timeout"
        );

        let exempt_status = app
            .oneshot(
                Request::builder()
                    .uri("/exempt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status();
        assert_eq!(
            exempt_status,
            StatusCode::OK,
            "the merged-in route must NOT inherit the timeout"
        );
    }
}
