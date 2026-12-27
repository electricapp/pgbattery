//! Endpoints that list, change and survey the cluster's members.
//!
//! Every change goes through [`crate::governor::roster::Roster`]; here is only
//! what HTTP makes of it, and the replication slot that goes with a member.

use std::sync::Arc;
use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::ManagementApiState;
use crate::cluster::{FinalizeUpgradeResponse, JoinRequest, MemberRole};
use crate::governor::propose::{Finalized, ProposeError, finalize_feature_level};
use crate::governor::roster::{Refusal, Roster};
use crate::governor::state_machine::NodeId;

/// Response for membership operations
#[derive(Debug, Serialize, Deserialize)]
pub struct MembershipResponse {
    pub success: bool,
    pub message: String,
    /// By id, as this node knows them.
    #[serde(default)]
    pub members: Vec<MemberInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInfo {
    pub node_id: u64,
    pub addr: String,
    pub role: MemberRole,
    /// Where its own management API listens.
    #[serde(default)]
    pub mgmt_addr: Option<String>,
}

type MembershipHttpResponse = (StatusCode, Json<MembershipResponse>);

/// The members as `roster`'s node knows them.
pub(crate) fn members(roster: &Roster) -> Vec<MemberInfo> {
    let (_, stored) = roster.leader_and_membership();
    let membership = stored.membership();
    let voters = membership.voter_ids().map(|id| (id, MemberRole::Voter));
    let learners = membership
        .non_write_voter_ids()
        .map(|id| (id, MemberRole::Learner));
    let state = roster.cluster_state.read();
    let mut members: Vec<MemberInfo> = voters
        .chain(learners)
        .map(|(node_id, role)| MemberInfo {
            node_id,
            addr: membership
                .get_node(&node_id)
                .map_or_default(|n| n.addr.clone()),
            role,
            mgmt_addr: state.nodes.get(&node_id).map(|n| n.mgmt_addr.to_string()),
        })
        .collect();
    drop(state);
    members.sort_by_key(|m| m.node_id);
    members
}

fn done(state: &ManagementApiState, message: String) -> MembershipHttpResponse {
    respond(state, StatusCode::OK, message)
}

const fn status_of(refusal: &Refusal) -> StatusCode {
    match refusal {
        Refusal::NotLeader(_) => StatusCode::MISDIRECTED_REQUEST,
        Refusal::Invalid(_) => StatusCode::BAD_REQUEST,
        Refusal::NotAMember(_) => StatusCode::NOT_FOUND,
        Refusal::Conflict(_) => StatusCode::CONFLICT,
        Refusal::NotCommitted(_) => StatusCode::INTERNAL_SERVER_ERROR,
        Refusal::NotApplied(_) => StatusCode::GATEWAY_TIMEOUT,
    }
}

fn refused(state: &ManagementApiState, refusal: &Refusal) -> MembershipHttpResponse {
    warn!(%refusal, "Membership change refused");
    respond(state, status_of(refusal), refusal.to_string())
}

fn respond(
    state: &ManagementApiState,
    status: StatusCode,
    message: String,
) -> MembershipHttpResponse {
    (
        status,
        Json(MembershipResponse {
            success: status.is_success(),
            message,
            members: members(&state.roster),
        }),
    )
}

/// List cluster members
pub(super) async fn list_members(
    State(state): State<Arc<ManagementApiState>>,
) -> Json<MembershipResponse> {
    let members = members(&state.roster);

    Json(MembershipResponse {
        success: true,
        message: format!("{} members in cluster", members.len()),
        members,
    })
}

/// Join cluster as learner
pub(super) async fn join_cluster(
    State(state): State<Arc<ManagementApiState>>,
    Json(req): Json<JoinRequest>,
) -> MembershipHttpResponse {
    info!(node_id = req.node_id, raft_addr = %req.raft_addr, "Processing join request");
    if let Err(refusal) = state.roster.join(&req).await {
        return refused(&state, &refusal);
    }
    if let Some(postgres) = &state.postgres_manager
        && let Err(e) = postgres
            .lock()
            .await
            .create_replication_slot(req.node_id)
            .await
    {
        // The reconciler's next sweep makes it.
        warn!(node_id = req.node_id, error = %e, "Failed to create the joiner's replication slot");
    }
    done(&state, format!("Node {} admitted", req.node_id))
}

/// Promote learner to voter
pub(super) async fn promote_node(
    State(state): State<Arc<ManagementApiState>>,
    Path(node_id): Path<u64>,
) -> MembershipHttpResponse {
    info!(node_id, "Processing promote request");
    let ids = [node_id].into();
    match state.roster.promote(&ids).await {
        Ok(()) => done(&state, format!("Promoted {ids:?} to voter")),
        Err(refusal) => refused(&state, &refusal),
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct RemoveQuery {
    /// The node is lost for good. Only a leader that has not opened goes by it.
    #[serde(default)]
    accept_write_loss: bool,
}

/// Remove node from cluster
pub(super) async fn remove_node(
    State(state): State<Arc<ManagementApiState>>,
    Path(node_id): Path<u64>,
    Query(query): Query<RemoveQuery>,
) -> MembershipHttpResponse {
    info!(node_id, "Processing remove request");
    let removed = state.roster.remove(node_id, query.accept_write_loss).await;
    let removed = match removed {
        Ok(removed) => removed,
        Err(refusal) => return refused(&state, &refusal),
    };
    if let Some(postgres) = &state.postgres_manager
        && let Err(e) = postgres.lock().await.drop_replication_slot(node_id).await
    {
        // The reconciler's next sweep drops it.
        warn!(node_id, error = %e, "Failed to drop the removed node's replication slot");
    }
    done(
        &state,
        format!(
            "Node {node_id} removed from cluster{}{}",
            what_two_voters_mean(removed.voters_left),
            what_it_cost(removed.given_up.as_deref())
        ),
    )
}

/// What the operator gave up who let go of a lost voter, for the answer.
fn what_it_cost(given_up: Option<&str>) -> String {
    given_up.map_or_default(|given_up| format!(". {given_up}"))
}

/// What the operator who took a voter out of three has now, for the answer.
const fn what_two_voters_mean(voters_left: Option<usize>) -> &'static str {
    if matches!(voters_left, Some(2)) {
        ". Two voters are left: writes stop when either is down. Add a voter to have one to spare"
    } else {
        ""
    }
}

/// How long one member has to report its feature level to a finalize survey.
const FEATURE_SURVEY_TIMEOUT: Duration = Duration::from_secs(3);

/// Raise the committed feature level to the highest every member decodes.
///
/// Each member reports its own support at `/api/v1/version`; one that does
/// not answer blocks the raise. The membership lock is held across survey and
/// commit, so no node joins in between with a lower level.
pub(super) async fn finalize_upgrade(
    State(state): State<Arc<ManagementApiState>>,
) -> impl IntoResponse {
    let _membership_guard = state.roster.lock.lock().await;
    let (current_leader, membership_config) = state.roster.leader_and_membership();
    let member_ids: Vec<NodeId> = membership_config.nodes().map(|(id, _)| *id).collect();
    let respond = |status: StatusCode, raised: bool, message: Option<String>| {
        (
            status,
            Json(FinalizeUpgradeResponse {
                success: status == StatusCode::OK,
                committed_feature_level: state.cluster_state.read().feature_level,
                raised,
                message,
            }),
        )
    };
    if current_leader != Some(state.node_id) {
        let refusal = Refusal::NotLeader(current_leader);
        return respond(status_of(&refusal), false, Some(refusal.to_string()));
    }

    let members = survey_feature_levels(&state, &member_ids).await;
    match finalize_feature_level(&state.raft, &state.cluster_state, &members).await {
        Ok(Finalized::Raised(level)) => {
            info!(level, "Committed cluster feature level");
            respond(StatusCode::OK, true, None)
        }
        Ok(Finalized::AlreadyAt(_)) => respond(StatusCode::OK, false, None),
        Err(e @ ProposeError::MembersNotReady(_)) => {
            respond(StatusCode::CONFLICT, false, Some(e.to_string()))
        }
        Err(e) => respond(StatusCode::SERVICE_UNAVAILABLE, false, Some(e.to_string())),
    }
}

/// Each member's reported feature level; `None` for one that did not answer
/// or has no known management address.
async fn survey_feature_levels(
    state: &ManagementApiState,
    member_ids: &[NodeId],
) -> Vec<(NodeId, Option<u32>)> {
    let client = reqwest::Client::builder()
        .timeout(FEATURE_SURVEY_TIMEOUT)
        .build()
        .unwrap_or_default();
    let addrs: Vec<(NodeId, Option<std::net::SocketAddr>)> = {
        let cluster = state.cluster_state.read();
        member_ids
            .iter()
            .map(|id| (*id, cluster.nodes.get(id).map(|n| n.mgmt_addr)))
            .collect()
    };
    let mut pending = Vec::with_capacity(addrs.len());
    for (id, addr) in addrs {
        if id == state.node_id {
            pending.push((id, None));
            continue;
        }
        let client = client.clone();
        pending.push((
            id,
            addr.map(|addr| tokio::spawn(member_feature_level(client, addr))),
        ));
    }
    let mut levels = Vec::with_capacity(pending.len());
    for (id, task) in pending {
        let level = if id == state.node_id {
            Some(crate::governor::state_machine::FEATURE_LEVEL)
        } else {
            match task {
                Some(task) => task.await.ok().flatten(),
                None => None,
            }
        };
        levels.push((id, level));
    }
    levels
}

async fn member_feature_level(client: reqwest::Client, addr: std::net::SocketAddr) -> Option<u32> {
    let url = format!("http://{addr}/api/v1/version");
    let response = client.get(url).send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    let version: super::discovery::VersionResponse = response.json().await.ok()?;
    Some(version.feature_level)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Three voters to two ends synchronous replication, by design. The answer
    /// is the last place to say so.
    #[test]
    fn whoever_is_left_with_two_voters_is_told_what_that_means() {
        assert!(what_two_voters_mean(Some(2)).contains("either is down"));
        assert_eq!(what_two_voters_mean(Some(3)), "");
        assert_eq!(what_two_voters_mean(None), "");
    }

    /// Scripts and the CLI go by the status.
    #[test]
    fn a_refusal_keeps_its_status() {
        let of = |refusal| status_of(&refusal).as_u16();
        let why = String::new;
        assert_eq!(of(Refusal::NotLeader(Some(2))), 421);
        assert_eq!(of(Refusal::Invalid(why())), 400);
        assert_eq!(of(Refusal::NotAMember(9)), 404);
        assert_eq!(of(Refusal::Conflict(why())), 409);
        assert_eq!(of(Refusal::NotCommitted(why())), 500);
        assert_eq!(of(Refusal::NotApplied(why())), 504);
    }
}
