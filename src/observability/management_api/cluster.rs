//! Cluster membership management endpoints.
//!
//! Provides endpoints for:
//! - Joining the cluster as a learner
//! - Promoting learners to voters
//! - Removing nodes from the cluster
//! - Listing cluster members
//! - Transferring leadership

use std::collections::BTreeSet;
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
use tracing::{debug, error, info, warn};

use crate::cluster::{AdvertisedAddresses, FinalizeUpgradeResponse, JoinRequest, MemberRole};
use crate::config::constants::{
    ELECT_READINESS_CLIENT_TIMEOUT_SECS, ELECT_READINESS_SUPERVISOR_WAIT_SECS,
    LEADERSHIP_TRANSFER_DRAIN_MS, LSN_CATCHUP_THRESHOLD_BYTES_ASYNC, MEMBERSHIP_APPLY_TIMEOUT_SECS,
};
use crate::governor::membership::{self, Standing};
use crate::governor::propose::{ProposeError, propose};
use crate::governor::raft::Raft;
use crate::governor::state_machine::NodeId;
use crate::governor::transfer::{StillLeading, hand_leadership_to};
use crate::governor::voter_change::Held;

use super::ManagementApiState;

/// Response for membership operations
#[derive(Debug, Serialize, Deserialize)]
pub struct MembershipResponse {
    pub success: bool,
    pub message: String,
    #[serde(default)]
    pub members: Vec<MemberInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInfo {
    pub node_id: u64,
    pub addr: String,
    pub role: MemberRole,
}

/// Response for leadership transfer
#[derive(Debug, Serialize)]
pub struct TransferResponse {
    pub success: bool,
    pub message: String,
    pub new_leader_id: Option<u64>,
}

/// Expected role after a membership change
#[derive(Debug, Clone, Copy, PartialEq)]
enum ExpectedRole {
    Voter,
    Learner,
    Removed,
}

type MembershipHttpResponse = (StatusCode, Json<MembershipResponse>);
type ClusterMembership = openraft::Membership<NodeId, BasicNode>;

impl ExpectedRole {
    fn of(membership: &ClusterMembership, node_id: NodeId) -> Self {
        if membership.voter_ids().any(|id| id == node_id) {
            Self::Voter
        } else if membership.non_write_voter_ids().any(|id| id == node_id) {
            Self::Learner
        } else {
            Self::Removed
        }
    }
}

/// Wait until this node's metrics show the membership change.
async fn wait_for_membership_applied(
    raft: &Raft,
    node_id: NodeId,
    expected: ExpectedRole,
    timeout: Duration,
) -> bool {
    let applied = raft
        .wait(Some(timeout))
        .metrics(
            |m| ExpectedRole::of(m.membership_config.membership(), node_id) == expected,
            "membership change applied",
        )
        .await;
    if let Err(e) = &applied {
        error!(node_id, ?expected, error = %e, "Membership change not applied");
    }
    applied.is_ok()
}

fn get_current_members(state: &ManagementApiState) -> Vec<MemberInfo> {
    let (_, membership_config) = state.leader_and_membership();
    let membership = membership_config.membership();

    let mut members = Vec::new();

    for voter_id in membership.voter_ids() {
        let addr = membership
            .get_node(&voter_id)
            .map_or_default(|n| n.addr.clone());
        members.push(MemberInfo {
            node_id: voter_id,
            addr,
            role: MemberRole::Voter,
        });
    }

    for learner_id in membership.non_write_voter_ids() {
        let addr = membership
            .get_node(&learner_id)
            .map_or_default(|n| n.addr.clone());
        members.push(MemberInfo {
            node_id: learner_id,
            addr,
            role: MemberRole::Learner,
        });
    }

    members.sort_by_key(|m| m.node_id);
    members
}

fn membership_response(
    status: StatusCode,
    success: bool,
    message: impl Into<String>,
    members: Vec<MemberInfo>,
) -> MembershipHttpResponse {
    (
        status,
        Json(MembershipResponse {
            success,
            message: message.into(),
            members,
        }),
    )
}

fn validate_join_request(
    state: &ManagementApiState,
    req: &JoinRequest,
) -> Result<AdvertisedAddresses, MembershipHttpResponse> {
    let current_leader = state.leader();
    if current_leader != Some(state.node_id) {
        return Err(membership_response(
            StatusCode::MISDIRECTED_REQUEST,
            false,
            format!("Not the leader. Current leader: {current_leader:?}"),
            vec![],
        ));
    }

    let Some(addrs) = req.to_advertised() else {
        return Err(membership_response(
            StatusCode::BAD_REQUEST,
            false,
            "Invalid address in join request",
            vec![],
        ));
    };

    let committed = state.cluster_state.read().feature_level;
    if let Some(why) = req.feature_level_refusal(committed) {
        return Err(membership_response(
            StatusCode::CONFLICT,
            false,
            why,
            vec![],
        ));
    }

    if let Standing::Elsewhere { registered } = standing(state, req) {
        return Err(membership_response(
            StatusCode::CONFLICT,
            false,
            format!(
                "Node {} is already a member at raft_addr {registered}, which does not match {}; \
                 remove the node before re-joining with different addresses",
                req.node_id, req.raft_addr
            ),
            get_current_members(state),
        ));
    }
    Ok(addrs)
}

/// Commit the node's addresses, and that it is meant to vote, before its
/// membership entry: applying that entry looks the member up, and a voter that
/// starts over as a learner is promoted again from its intent.
async fn record_member(
    state: &ManagementApiState,
    req: &JoinRequest,
    addrs: &AdvertisedAddresses,
    standing: &Standing,
) -> Result<(), ProposeError> {
    use crate::governor::state_machine::{ClusterCommand, NodeInfo, NodeRole};

    let node_info = NodeInfo {
        id: req.node_id,
        pg_addr: addrs.pg_addr,
        raft_addr: addrs.raft_addr,
        mgmt_addr: addrs.mgmt_addr,
        metrics_addr: addrs.metrics_addr,
        role: NodeRole::Follower,
        last_seen: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    };
    let commit = |command| propose(&state.raft, &state.cluster_state, command);
    commit(ClusterCommand::AddNode(node_info)).await?;
    if req.voter || *standing == Standing::Voter {
        let node_id = req.node_id;
        commit(ClusterCommand::IntendVoter { node_id }).await?;
    }

    tracing::info!(
        node_id = req.node_id,
        raft_addr = %addrs.raft_addr,
        pg_addr = %addrs.pg_addr,
        mgmt_addr = %addrs.mgmt_addr,
        metrics_addr = %addrs.metrics_addr,
        "Replicated node info through Raft"
    );
    Ok(())
}

async fn create_replication_slot_for_joined_node(state: &ManagementApiState, node_id: NodeId) {
    if let Some(pg_manager) = &state.postgres_manager {
        let pg_guard = pg_manager.lock().await;
        if let Err(err) = pg_guard.create_replication_slot(node_id).await {
            // Log but don't fail - slot might already exist
            tracing::warn!(node_id = node_id, error = %err, "Failed to create replication slot (may already exist)");
        } else {
            tracing::info!(node_id = node_id, "Created replication slot for new node");
        }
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
    use crate::governor::propose::{Finalized, ProposeError, finalize_feature_level};

    let _membership_guard = state.membership_lock.lock().await;
    let (current_leader, membership_config) = state.leader_and_membership();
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
        return respond(
            StatusCode::MISDIRECTED_REQUEST,
            false,
            Some(format!(
                "Not the leader. Current leader: {current_leader:?}"
            )),
        );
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

/// List cluster members
pub(super) async fn list_members(
    State(state): State<Arc<ManagementApiState>>,
) -> Json<MembershipResponse> {
    let members = get_current_members(&state);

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
) -> impl IntoResponse {
    info!(
        node_id = req.node_id,
        raft_addr = %req.raft_addr,
        "Processing join request"
    );

    // Nothing commits without one of two voters, so its return never waits for
    // another change: the change may be waiting for its vote.
    let guard = if standing(&state, &req) == Standing::OneOfTwo {
        None
    } else {
        Some(state.membership_lock.lock().await)
    };
    let addrs = match validate_join_request(&state, &req) {
        Ok(addrs) => addrs,
        Err(resp) => return resp,
    };
    let standing = standing(&state, &req);

    state.wal_positions.forget(req.node_id);
    if standing != Standing::OneOfTwo
        && let Err(err) = record_member(&state, &req, &addrs, &standing).await
    {
        error!(node_id = req.node_id, error = %err, "Failed to record the joining node");
        return membership_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            false,
            format!("Failed to replicate node metadata in Raft: {err}"),
            get_current_members(&state),
        );
    }
    let held = if standing == Standing::Voter {
        let (_, membership) = state.leader_and_membership();
        let stay = membership.voter_ids().filter(|id| *id != req.node_id);
        match hold_voter_change(&state, stay.collect(), false).await {
            Ok(held) => Some(held),
            Err(refusal) => return refusal,
        }
    } else {
        None
    };
    let admitted = membership::admit(&state.raft, req.node_id, &req.raft_addr, held.as_ref()).await;
    if let Err(err) = admitted {
        error!(node_id = req.node_id, error = %err, "Failed to admit node");
        return membership_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            false,
            format!("Failed to admit node: {err}"),
            get_current_members(&state),
        );
    }
    info!(node_id = req.node_id, was = ?standing, "Admitted node");
    drop((held, guard));

    create_replication_slot_for_joined_node(&state, req.node_id).await;
    membership_response(
        StatusCode::OK,
        true,
        format!("Node {} admitted", req.node_id),
        get_current_members(&state),
    )
}

/// Wait until the voters may become `voters` at the cost of no acknowledged
/// write, but for those an operator accepts to lose. Keep what this returns
/// until the change has been applied.
async fn hold_voter_change(
    state: &ManagementApiState,
    voters: BTreeSet<NodeId>,
    accept_write_loss: bool,
) -> Result<Held<'_>, MembershipHttpResponse> {
    let by = *state.raft.metrics().borrow_watched().vote.leader_id();
    let held = state.voter_change.hold(by, voters, accept_write_loss).await;
    held.map_err(|why| {
        warn!(%why, "Refusing a change of voters");
        membership_response(
            StatusCode::CONFLICT,
            false,
            why.to_string(),
            get_current_members(state),
        )
    })
}

fn standing(state: &ManagementApiState, req: &JoinRequest) -> Standing {
    let (_, membership) = state.leader_and_membership();
    Standing::of(membership.membership(), req.node_id, &req.raft_addr)
}

/// Whether this leader may promote `node_id`: a member whose WAL is within the
/// catch-up threshold.
fn validate_promote_membership(
    state: &ManagementApiState,
    current_leader: Option<NodeId>,
    membership: &ClusterMembership,
    node_id: NodeId,
) -> Result<(), MembershipHttpResponse> {
    if current_leader != Some(state.node_id) {
        return Err((
            StatusCode::MISDIRECTED_REQUEST,
            Json(MembershipResponse {
                success: false,
                message: format!("Not the leader. Current leader: {current_leader:?}"),
                members: vec![],
            }),
        ));
    }

    let (lsn_ok, lsn_reason) = wal_caught_up(state, node_id);
    if !lsn_ok {
        warn!(
            node_id = node_id,
            reason = lsn_reason,
            "LSN check FAILED - rejecting promote to prevent data loss"
        );
        return Err((
            StatusCode::CONFLICT,
            Json(MembershipResponse {
                success: false,
                message: format!(
                    "Node {node_id} is too far behind cluster WAL position ({lsn_reason}). \
                     Wait for replication to catch up before promoting."
                ),
                members: get_current_members(state),
            }),
        ));
    }

    if ExpectedRole::of(membership, node_id) == ExpectedRole::Removed {
        warn!(
            node_id = node_id,
            "Refusing promote: node is neither a voter nor a learner — call /join first"
        );
        return Err((
            StatusCode::CONFLICT,
            Json(MembershipResponse {
                success: false,
                message: format!(
                    "Node {node_id} is not a member of the cluster; call POST /api/v1/cluster/join first"
                ),
                members: get_current_members(state),
            }),
        ));
    }

    Ok(())
}

/// Promote learner to voter
pub(super) async fn promote_node(
    State(state): State<Arc<ManagementApiState>>,
    Path(node_id): Path<u64>,
) -> impl IntoResponse {
    info!(node_id = node_id, "Processing promote request");
    promote(&state, &[node_id].into()).await
}

/// How often the leader looks for intended voters still waiting as learners.
const VOTER_INTENT_INTERVAL: Duration = Duration::from_secs(2);

/// The intended voters that are learners now, in intent order.
fn intended_learners(intent: &[NodeId], learners: &BTreeSet<NodeId>) -> Vec<NodeId> {
    intent
        .iter()
        .copied()
        .filter(|id| learners.contains(id))
        .collect()
}

/// Which of `ready` to promote in one change, of a cluster of so many voters.
///
/// One or two elect nobody without the leader and may grow at once: one at a
/// time, a lone voter passes through two, which need both. Three or more take
/// one: a second new voter raises the copies a write needs, and those would all
/// have to be among the old ones, a dead one perhaps with them.
fn next_voters(voters: usize, ready: Vec<NodeId>) -> BTreeSet<NodeId> {
    let at_once = if voters <= 2 { ready.len() } else { 1 };
    ready.into_iter().take(at_once).collect()
}

/// Carry out the committed voter intent: promote each intended voter that is
/// a learner, through the same gate as `/promote`.
///
/// Runs on every node and acts only while this node leads, so the intent is
/// carried out whichever node leads and survives the joiner that asked for
/// it. A gate refusal — the learner's WAL still behind — waits for the next
/// pass.
pub(super) async fn promote_intended_voters(
    state: Arc<ManagementApiState>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            () = tokio::time::sleep(VOTER_INTENT_INTERVAL) => {}
            _ = shutdown_rx.changed() => return,
        }
        let (leader, membership_config) = state.leader_and_membership();
        if leader != Some(state.node_id) {
            continue;
        }
        let learners: BTreeSet<NodeId> = membership_config
            .membership()
            .non_write_voter_ids()
            .collect();
        let intent = state.cluster_state.read().voter_intent.clone();
        let ready = intended_learners(&intent, &learners)
            .into_iter()
            .filter(|id| wal_caught_up(&state, *id).0)
            .collect();
        let ready = next_voters(membership_config.voter_ids().count(), ready);
        if ready.is_empty() {
            continue;
        }
        let (status, Json(resp)) = promote(&state, &ready).await;
        if status.is_success() {
            info!(?ready, "Intended voters promoted");
        } else {
            debug!(?ready, %status, message = %resp.message, "Intended voters not promoted yet");
        }
    }
}

/// Validate and commit the promotion of `ids`, all in one change.
async fn promote(
    state: &ManagementApiState,
    ids: &BTreeSet<NodeId>,
) -> (StatusCode, Json<MembershipResponse>) {
    let _membership_guard = state.membership_lock.lock().await;

    let (current_leader, membership_config) = state.leader_and_membership();
    for id in ids {
        let membership = membership_config.membership();
        if let Err(refusal) = validate_promote_membership(state, current_leader, membership, *id) {
            return refusal;
        }
    }
    let voters = membership_config.voter_ids().chain(ids.iter().copied());
    let held = match hold_voter_change(state, voters.collect(), false).await {
        Ok(held) => held,
        Err(refusal) => return refusal,
    };
    if let Err(e) = membership::promote(&state.raft, ids.clone(), &held).await {
        error!(error = %e, ?ids, "Failed to promote");
        return membership_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            false,
            format!("Failed to promote {ids:?}: {e}"),
            vec![],
        );
    }
    info!(?ids, "Promoted to voter");
    for id in ids {
        let applied = wait_for_membership_applied(
            &state.raft,
            *id,
            ExpectedRole::Voter,
            Duration::from_secs(MEMBERSHIP_APPLY_TIMEOUT_SECS),
        );
        if !applied.await {
            return membership_response(
                StatusCode::GATEWAY_TIMEOUT,
                false,
                format!("Node {id} promote timed out waiting for membership apply"),
                get_current_members(state),
            );
        }
    }
    membership_response(
        StatusCode::OK,
        true,
        format!("Promoted {ids:?} to voter"),
        get_current_members(state),
    )
}

/// What the operator who took a voter out of three has now, for the answer.
fn what_two_voters_mean(was_voter: bool, left: &[MemberInfo]) -> &'static str {
    let voters = left.iter().filter(|m| m.role == MemberRole::Voter).count();
    if was_voter && voters == 2 {
        ". Two voters are left: writes stop when either is down, and the leader now acknowledges \
         them without waiting for the other, so losing the leader's disk loses what the other \
         had yet to receive. Add a voter to get both back"
    } else {
        ""
    }
}

/// Refuse a removal that would drop quorum safety below an acceptable
/// threshold.
fn validate_remove_membership(
    membership: &ClusterMembership,
    node_id: NodeId,
) -> Result<(), MembershipHttpResponse> {
    let current_voter_count = membership.voter_ids().count();
    let post_remove = membership.voter_ids().filter(|id| *id != node_id).count();

    // Two-stage guard:
    //   1. Never drop to zero voters — the original safety net.
    //   2. Never drop *below 2* voters from a >= 2-voter cluster: a single
    //      remaining voter has no fault tolerance, and back-to-back remove
    //      calls (3 → 2 → 1) reach this state silently. Sole-voter clusters
    //      that legitimately exist (single-node dev rigs) are not regressed
    //      because `current_voter_count == 1` skips this check.
    if post_remove == 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(MembershipResponse {
                success: false,
                message: "Cannot remove last voter from cluster".to_string(),
                members: vec![],
            }),
        ));
    }
    if current_voter_count >= 2 && post_remove < 2 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(MembershipResponse {
                success: false,
                message: format!(
                    "Refusing remove: would leave a single voter, destroying \
                     fault tolerance (current voters: {current_voter_count}). \
                     If this is intentional, transfer leadership to that node \
                     and re-bootstrap as a single-node cluster."
                ),
                members: vec![],
            }),
        ));
    }
    if current_voter_count >= 3 && post_remove < 3 {
        // Going from N≥3 → 2 is allowed but worth a loud signal: the cluster
        // loses HA after this point (one more failure causes loss of quorum).
        tracing::warn!(
            node_id,
            current_voter_count,
            post_remove,
            "Cluster will lose HA after this removal (will have {post_remove} voters)"
        );
    }
    Ok(())
}

/// Drop the removed node's replication slot. Best-effort: a stale slot
/// only wastes WAL retention; failing the request would be worse than
/// leaving cleanup to the next reconcile.
async fn drop_replication_slot_for_removed(state: &Arc<ManagementApiState>, node_id: NodeId) {
    let Some(pg_manager) = state.postgres_manager.as_ref() else {
        return;
    };
    let pg_guard = pg_manager.lock().await;
    if let Err(e) = pg_guard.drop_replication_slot(node_id).await {
        tracing::warn!(
            node_id,
            error = %e,
            "Failed to drop replication slot during node removal"
        );
    } else {
        tracing::info!(node_id, "Dropped replication slot for removed node");
    }
}

/// Drop a removed node's replicated record: its `NodeInfo`, its voter intent
/// and any upgrade's wait for its rejoin.
///
/// Changing membership takes the node out of the voter set and nothing else.
/// `ClusterState` keeps its own map, so without this the node is served by
/// `/api/v1/cluster/nodes` forever, and the leader keeps promoting it from its
/// voter intent.
///
/// Best-effort and logged: the membership change has already committed by the
/// time this runs, so failing here must not turn a completed removal into an
/// error. The next removal attempt re-issues it.
async fn forget_removed_node(state: &Arc<ManagementApiState>, node_id: NodeId) {
    let command = crate::governor::state_machine::ClusterCommand::RemoveNode(node_id);
    match propose(&state.raft, &state.cluster_state, command).await {
        Ok(_) => tracing::info!(node_id, "Dropped replicated record for removed node"),
        Err(e) => tracing::warn!(
            node_id,
            error = %e,
            "Removed from membership but its replicated record remains; \
             /cluster/nodes will still list it and its LSN still counts"
        ),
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
) -> impl IntoResponse {
    info!(node_id = node_id, "Processing remove request");

    let _membership_guard = state.membership_lock.lock().await;

    let (current_leader, membership_config) = state.leader_and_membership();
    if current_leader != Some(state.node_id) {
        return (
            StatusCode::MISDIRECTED_REQUEST,
            Json(MembershipResponse {
                success: false,
                message: format!("Not the leader. Current leader: {current_leader:?}"),
                members: vec![],
            }),
        );
    }

    // Cannot remove ourselves
    if node_id == state.node_id {
        return (
            StatusCode::BAD_REQUEST,
            Json(MembershipResponse {
                success: false,
                message: "Cannot remove the current leader. Transfer leadership first.".to_string(),
                members: vec![],
            }),
        );
    }

    let membership = membership_config.membership();
    let is_voter = membership.voter_ids().any(|id| id == node_id);
    let is_learner = membership.non_write_voter_ids().any(|id| id == node_id);

    // A no-op membership change on a nonexistent id would commit and report
    // success, making a typo'd id look like a completed removal.
    if !is_voter && !is_learner {
        return (
            StatusCode::NOT_FOUND,
            Json(MembershipResponse {
                success: false,
                message: format!("Node {node_id} is not a member of the cluster"),
                members: get_current_members(&state),
            }),
        );
    }

    let held = if is_voter {
        if let Err(refusal) = validate_remove_membership(membership, node_id) {
            return refusal;
        }
        let stay = membership.voter_ids().filter(|id| *id != node_id);
        match hold_voter_change(&state, stay.collect(), query.accept_write_loss).await {
            Ok(held) => Some(held),
            Err(refusal) => return refusal,
        }
    } else {
        None
    };

    match membership::remove(&state.raft, node_id, &membership_config, held.as_ref()).await {
        Ok(()) => {
            info!(node_id = node_id, "Node removed from cluster");
            let applied = wait_for_membership_applied(
                &state.raft,
                node_id,
                ExpectedRole::Removed,
                Duration::from_secs(MEMBERSHIP_APPLY_TIMEOUT_SECS),
            )
            .await;
            if !applied {
                return (
                    StatusCode::GATEWAY_TIMEOUT,
                    Json(MembershipResponse {
                        success: false,
                        message: format!(
                            "Node {node_id} remove timed out waiting for membership apply"
                        ),
                        members: get_current_members(&state),
                    }),
                );
            }
            drop_replication_slot_for_removed(&state, node_id).await;
            forget_removed_node(&state, node_id).await;
            let members = get_current_members(&state);
            (
                StatusCode::OK,
                Json(MembershipResponse {
                    success: true,
                    message: format!(
                        "Node {node_id} removed from cluster{}",
                        what_two_voters_mean(is_voter, &members)
                    ),
                    members,
                }),
            )
        }
        Err(e) => {
            error!(error = %e, node_id = node_id, "Failed to remove node");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(MembershipResponse {
                    success: false,
                    message: format!("Failed to remove node: {e}"),
                    members: vec![],
                }),
            )
        }
    }
}

/// Whether `node`'s last reported WAL position is fresh and within the
/// committed sync mode's threshold of every fresh position this leader holds.
/// Advisory: the voters' live check decides any election that follows.
fn wal_caught_up(state: &ManagementApiState, node: NodeId) -> (bool, &'static str) {
    let threshold = state.cluster_state.read().lsn_catchup_threshold_bytes();
    let now = state.lease.read().now();
    state.wal_positions.caught_up(node, threshold, now)
}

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
/// hand the leadership straight back.
pub(super) async fn transfer_leadership(
    State(state): State<Arc<ManagementApiState>>,
    Path(target_node_id): Path<u64>,
) -> impl IntoResponse {
    info!(target_node_id, "Processing leadership transfer request");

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
    let _membership_guard = state.membership_lock.lock().await;

    let term = state.raft.metrics().borrow_watched().current_term;
    let (current_leader, membership_config) = state.leader_and_membership();
    let target_mgmt_addr = match resolve_transfer_target(
        &state,
        current_leader,
        membership_config.membership(),
        target_node_id,
    ) {
        Ok(addr) => addr,
        Err(response) => return response,
    };

    // Cheap refusals first, while this node still takes writes. Reports are a
    // second old, so under load only a gap the drain cannot close counts.
    let now = state.lease.read().now();
    let (caught_up, reason) =
        state
            .wal_positions
            .caught_up(target_node_id, LSN_CATCHUP_THRESHOLD_BYTES_ASYNC, now);
    if !caught_up {
        return transfer_refused(
            &state,
            StatusCode::CONFLICT,
            format!(
                "Target node {target_node_id} is behind on WAL ({reason}); retry after replication converges"
            ),
        );
    }
    if let Err(e) =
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
        term,
        &state.raft,
        &state.lease,
        &state.fence_tx,
        &*state.drain,
    )
    .await;
    match handed_over {
        Ok(new_leader) => transfer_outcome(target_node_id, new_leader),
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
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// Only an intended voter that is a learner now is promoted: a voter is
    /// already what was intended, and a node not yet a member has nothing to
    /// promote.
    #[test]
    fn only_intended_voters_that_are_learners_are_promoted() {
        let learners = BTreeSet::from([4, 5]);
        assert_eq!(intended_learners(&[2, 4, 7], &learners), vec![4]);
        assert_eq!(intended_learners(&[], &learners), Vec::<NodeId>::new());
    }

    /// Three voters to two ends synchronous replication, by design. The answer
    /// is the last place to say so.
    #[test]
    fn whoever_is_left_with_two_voters_is_told_what_that_means() {
        let voters = |ids: &[u64]| -> Vec<MemberInfo> {
            let member = |id: &u64| MemberInfo {
                node_id: *id,
                addr: String::new(),
                role: MemberRole::Voter,
            };
            ids.iter().map(member).collect()
        };
        assert!(what_two_voters_mean(true, &voters(&[1, 2])).contains("without waiting"));
        assert_eq!(what_two_voters_mean(true, &voters(&[1, 2, 3])), "");
        assert_eq!(what_two_voters_mean(false, &voters(&[1, 2])), "");
    }

    #[test]
    fn a_lone_voter_grows_at_once_and_three_by_one() {
        assert_eq!(next_voters(1, vec![2, 3]), [2, 3].into());
        assert_eq!(next_voters(3, vec![5, 4]), [5].into());
        assert_eq!(next_voters(3, Vec::new()), BTreeSet::new());
    }

    /// The caller retries a conflict, and a target still demoting from the
    /// last transfer is one.
    #[test]
    fn a_target_that_refuses_is_a_conflict_not_a_bad_gateway() {
        assert_eq!(
            transfer_refusal_status(&NotReady::Refused(StatusCode::SERVICE_UNAVAILABLE)),
            StatusCode::CONFLICT
        );
    }

    /// Build a membership with the given voters and `(id, raft_addr)` learners.
    /// Voter addresses follow the `10.0.0.{id}:5433` convention.
    fn membership(voters: &[NodeId], learners: &[(NodeId, &str)]) -> ClusterMembership {
        let voter_set: BTreeSet<NodeId> = voters.iter().copied().collect();
        let mut nodes: BTreeMap<NodeId, BasicNode> = voters
            .iter()
            .map(|id| {
                (
                    *id,
                    BasicNode {
                        addr: format!("10.0.0.{id}:5433"),
                    },
                )
            })
            .collect();
        for (id, addr) in learners {
            nodes.insert(
                *id,
                BasicNode {
                    addr: (*addr).to_string(),
                },
            );
        }
        ClusterMembership::new(vec![voter_set], nodes).unwrap()
    }

    #[test]
    fn a_node_that_asks_to_join_is_what_the_membership_says() {
        let of = |voters: &[NodeId], id| {
            let m = membership(voters, &[(9, "10.0.0.9:5433")]);
            Standing::of(&m, id, &format!("10.0.0.{id}:5433"))
        };
        assert_eq!(of(&[1, 2, 3], 4), Standing::Newcomer);
        assert_eq!(of(&[1, 2, 3], 9), Standing::Learner);
        assert_eq!(of(&[1, 2, 3], 3), Standing::Voter);
        assert_eq!(of(&[1, 2], 2), Standing::OneOfTwo);

        let registered = "10.0.0.2:5433".to_string();
        assert_eq!(
            Standing::of(&membership(&[1, 2, 3], &[]), 2, "10.0.0.7:5433"),
            Standing::Elsewhere { registered }
        );
    }

    #[test]
    fn test_validate_remove_membership_voter_from_three() {
        assert!(validate_remove_membership(&membership(&[1, 2, 3], &[]), 3).is_ok());
    }

    #[test]
    fn test_validate_remove_membership_refuses_single_voter_result() {
        let m = membership(&[1, 2], &[]);
        let err = validate_remove_membership(&m, 2).unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_validate_remove_membership_refuses_last_voter() {
        let m = membership(&[1], &[]);
        let err = validate_remove_membership(&m, 1).unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
    }
}
