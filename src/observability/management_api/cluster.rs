//! Endpoints that hand leadership to a chosen node, and say whether this one
//! could take it.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
};
use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver as _;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::config::constants::{
    ELECT_READINESS_CLIENT_TIMEOUT_SECS, ELECT_READINESS_SUPERVISOR_WAIT_SECS,
    LEADERSHIP_TRANSFER_DRAIN_MS,
};
use crate::governor::state_machine::NodeId;
use crate::governor::transfer::{Drain, StillLeading, hand_leadership_to};

use super::ManagementApiState;

/// Query parameters for leadership transfer
#[derive(Debug, Deserialize)]
pub(super) struct TransferQuery {
    #[serde(default = "drains")]
    drain: bool,
}

const fn drains() -> bool {
    true
}

/// Response for leadership transfer
#[derive(Debug, Serialize, Deserialize)]
pub struct TransferResponse {
    pub success: bool,
    pub message: String,
    pub new_leader_id: Option<u64>,
}

type ClusterMembership = openraft::Membership<NodeId, BasicNode>;

/// Why this node could not serve as leader right now, or `None` if it can.
async fn elect_blocker(state: &ManagementApiState, lock_wait: Duration) -> Option<String> {
    let Some(pg) = state.postgres_manager.as_ref() else {
        // A witness has no database, so electing it would route clients
        // nowhere.
        return Some("node runs no PostgreSQL (witness)".to_string());
    };
    let Ok(mut pg) = tokio::time::timeout(lock_wait, pg.lock()).await else {
        return Some(format!(
            "supervisor busy for >{}ms (demote/rewind in progress?)",
            lock_wait.as_millis()
        ));
    };
    let liveness = pg.is_alive();
    drop(pg);
    match liveness {
        Ok(true) => None,
        Ok(false) => Some("PostgreSQL not running".to_string()),
        // Unknown PG state — not-ready rather than lead on a broken node.
        Err(e) => Some(format!("PostgreSQL liveness probe failed: {e}")),
    }
}

/// Report whether this node can take leadership, without taking it. The leader
/// asks while it still takes writes, so this wait costs nothing.
pub(super) async fn elect_readiness(
    State(state): State<Arc<ManagementApiState>>,
) -> impl IntoResponse {
    let wait = Duration::from_secs(ELECT_READINESS_SUPERVISOR_WAIT_SECS);
    elect_blocker(&state, wait).await.map_or_else(
        || StatusCode::OK.into_response(),
        |reason| {
            warn!(
                node_id = state.node_id,
                reason, "Not ready to take leadership"
            );
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        },
    )
}

/// Resolve the transfer target's management address, or return the response to
/// send back to the client.
///
/// Enforces (in order): we are the leader, the target is not already us, the
/// target is a voter, and we know its management address. An `Err` carrying a
/// `success: true` response means the target is already the leader (a no-op).
fn resolve_transfer_target(
    state: &ManagementApiState,
    current_leader: Option<NodeId>,
    membership: &ClusterMembership,
    target_node_id: NodeId,
) -> Result<std::net::SocketAddr, (StatusCode, Json<TransferResponse>)> {
    if current_leader != Some(state.node_id) {
        return Err((
            StatusCode::MISDIRECTED_REQUEST,
            Json(TransferResponse {
                success: false,
                message: format!("Not the leader. Current leader: {current_leader:?}"),
                new_leader_id: current_leader,
            }),
        ));
    }

    if target_node_id == state.node_id {
        return Err((
            StatusCode::OK,
            Json(TransferResponse {
                success: true,
                message: format!("Node {target_node_id} is already the leader"),
                new_leader_id: Some(state.node_id),
            }),
        ));
    }

    if !membership.voter_ids().any(|id| id == target_node_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(TransferResponse {
                success: false,
                message: format!("Node {target_node_id} is not a voter"),
                new_leader_id: Some(state.node_id),
            }),
        ));
    }

    state
        .cluster_state
        .read()
        .nodes
        .get(&target_node_id)
        .map(|n| n.mgmt_addr)
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                Json(TransferResponse {
                    success: false,
                    message: format!("No known management address for node {target_node_id}"),
                    new_leader_id: Some(state.node_id),
                }),
            )
        })
}

/// Refuse a transfer this leader keeps leading through.
fn transfer_refused(
    state: &ManagementApiState,
    status: StatusCode,
    message: String,
) -> (StatusCode, Json<TransferResponse>) {
    warn!(message, "Refusing leadership transfer");
    (
        status,
        Json(TransferResponse {
            success: false,
            message,
            new_leader_id: Some(state.node_id),
        }),
    )
}

/// Transfer leadership to `target_node_id`: stop this node's writes, let the
/// target flush all of its WAL, then have openraft hand over.
///
/// A target that still trails a writing primary could not be cleared, and would
/// hand the leadership straight back. Without a `drain` nobody waits for it: a
/// leader asks for that once it has found that a majority goes on with the
/// target as it is.
pub(super) async fn transfer_leadership(
    State(state): State<Arc<ManagementApiState>>,
    Path(target_node_id): Path<u64>,
    Query(TransferQuery { drain }): Query<TransferQuery>,
) -> impl IntoResponse {
    info!(
        target_node_id,
        drain, "Processing leadership transfer request"
    );

    let Ok(_transfer_guard) = state.transfer_lock.try_lock() else {
        return (
            StatusCode::CONFLICT,
            Json(TransferResponse {
                success: false,
                message: "Another leadership transfer is in progress; retry shortly".to_string(),
                new_leader_id: None,
            }),
        );
    };

    // A concurrent `remove` could drop the target. Always taken after
    // `transfer_lock`.
    let _membership_guard = state.roster.lock.lock().await;

    let term = state.raft.metrics().borrow_watched().current_term;
    let (current_leader, membership_config) = state.roster.leader_and_membership();
    let target_mgmt_addr = match resolve_transfer_target(
        &state,
        current_leader,
        membership_config.membership(),
        target_node_id,
    ) {
        Ok(addr) => addr,
        Err(response) => return response,
    };

    // A target whose database is being copied is not ready, and goes on with
    // what it has once it leads.
    if drain
        && let Err(e) =
            confirm_target_ready(target_mgmt_addr, state.management_api_token.as_deref()).await
    {
        return transfer_refused(
            &state,
            transfer_refusal_status(&e),
            format!("Node {target_node_id} cannot take leadership: {e}"),
        );
    }

    let handed_over = hand_leadership_to(
        target_node_id,
        if drain {
            Drain::ToTarget
        } else {
            Drain::Nothing
        },
        term,
        &state.raft,
        &state.lease,
        &state.fence_tx,
        &*state.roster.primary,
    )
    .await;
    match handed_over {
        Ok(new_leader) => transfer_outcome(target_node_id, new_leader),
        Err(StillLeading::Behind(target)) => {
            let why =
                format!("The target cannot take over yet: {target}. Retry once it has caught up");
            transfer_refused(&state, StatusCode::CONFLICT, why)
        }
        Err(StillLeading::NotDrained) => transfer_refused(
            &state,
            StatusCode::CONFLICT,
            format!(
                "Target node {target_node_id} did not flush the last of this node's WAL within \
                 {LEADERSHIP_TRANSFER_DRAIN_MS} ms; retry after replication converges"
            ),
        ),
        Err(StillLeading::Raft(e)) => transfer_refused(
            &state,
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Raft could not start the transfer: {e}"),
        ),
    }
}

/// `success` means the requested target leads; any other outcome names the
/// leader there is.
fn transfer_outcome(
    target: NodeId,
    new_leader: Option<NodeId>,
) -> (StatusCode, Json<TransferResponse>) {
    let message = match new_leader {
        Some(leader) if leader == target => format!("Leadership transferred to node {target}"),
        Some(leader) => format!("Node {leader} leads (target was {target})"),
        None => "Leadership transfer timed out with no leader".to_string(),
    };
    (
        StatusCode::OK,
        Json(TransferResponse {
            success: new_leader == Some(target),
            message,
            new_leader_id: new_leader,
        }),
    )
}

/// Why a transfer target is not ready to lead.
#[derive(Debug)]
enum NotReady {
    /// It could not be reached.
    Transport(reqwest::Error),
    /// It answered "not yet", as while its supervisor is busy demoting.
    Refused(StatusCode),
}

/// "Not yet" is a conflict the caller retries; unreachable is not.
const fn transfer_refusal_status(error: &NotReady) -> StatusCode {
    match error {
        NotReady::Refused(_) => StatusCode::CONFLICT,
        NotReady::Transport(_) => StatusCode::BAD_GATEWAY,
    }
}

impl std::fmt::Display for NotReady {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(e) => write!(f, "transport error: {e}"),
            Self::Refused(s) => write!(f, "target returned HTTP {s}"),
        }
    }
}

/// Ask the target whether it can take leadership.
async fn confirm_target_ready(
    target_mgmt_addr: std::net::SocketAddr,
    token: Option<&str>,
) -> Result<(), NotReady> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    let mut req = CLIENT
        .get_or_init(reqwest::Client::new)
        .post(format!(
            "http://{target_mgmt_addr}/internal/elect-readiness"
        ))
        .timeout(Duration::from_secs(ELECT_READINESS_CLIENT_TIMEOUT_SECS));
    if let Some(t) = token {
        req = req.header("x-pgbattery-token", t);
    }
    let status = req.send().await.map_err(NotReady::Transport)?.status();
    if status.is_success() {
        return Ok(());
    }
    Err(NotReady::Refused(status))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The caller retries a conflict, and a target still demoting from the
    /// last transfer is one.
    #[test]
    fn a_target_that_refuses_is_a_conflict_not_a_bad_gateway() {
        assert_eq!(
            transfer_refusal_status(&NotReady::Refused(StatusCode::SERVICE_UNAVAILABLE)),
            StatusCode::CONFLICT
        );
    }
}
