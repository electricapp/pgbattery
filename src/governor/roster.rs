//! The leader's side of every membership change: who asks, whether it may
//! happen now, and what is committed with it.
//!
//! The Raft entries themselves are [`super::membership`]'s.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use openraft::BasicNode;
use openraft::alias::StoredMembershipOf;
use openraft::async_runtime::WatchReceiver as _;
use parking_lot::RwLock;
use tokio::sync::watch;
use tracing::{debug, info, warn};

use super::SharedLeaseState;
use super::membership::{self, Standing};
use super::propose::{ProposeError, propose};
use super::raft::{Raft, TypeConfig, known_leader};
use super::state_machine::{ClusterCommand, ClusterState, NodeId, NodeInfo, NodeRole};
use super::voter_change::{Held, SharedVoterChange};
use super::wal_positions::SharedWalPositions;
use crate::cluster::{AdvertisedAddresses, JoinRequest};
use crate::config::constants::MEMBERSHIP_APPLY_TIMEOUT_SECS;

/// How often the leader looks for intended voters still waiting as learners.
const VOTER_INTENT_INTERVAL: Duration = Duration::from_secs(2);

type Membership = openraft::Membership<NodeId, BasicNode>;

/// Why a membership change did not happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// Another node leads, or none this one knows of.
    NotLeader(Option<NodeId>),
    /// The request is wrong whenever it is asked.
    Invalid(String),
    NotAMember(NodeId),
    /// The cluster's state forbids it for now.
    Conflict(String),
    NotCommitted(String),
    /// It committed, and this node did not apply it in time.
    NotApplied(String),
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotLeader(leader) => write!(f, "Not the leader. Current leader: {leader:?}"),
            Self::NotAMember(id) => write!(f, "Node {id} is not a member of the cluster"),
            Self::Invalid(why)
            | Self::Conflict(why)
            | Self::NotCommitted(why)
            | Self::NotApplied(why) => write!(f, "{why}"),
        }
    }
}

/// What a member is after a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Voter,
    Learner,
    Removed,
}

impl Role {
    fn of(membership: &Membership, id: NodeId) -> Self {
        if membership.voter_ids().any(|voter| voter == id) {
            Self::Voter
        } else if membership.non_write_voter_ids().any(|other| other == id) {
            Self::Learner
        } else {
            Self::Removed
        }
    }
}

/// Every change this node makes to the membership while it leads.
pub struct Roster {
    pub node_id: NodeId,
    pub raft: Arc<Raft>,
    pub cluster_state: Arc<RwLock<ClusterState>>,
    pub lease: SharedLeaseState,
    /// Members' WAL positions as this node last heard them (soft state).
    pub wal_positions: SharedWalPositions,
    /// Where a change of voters waits for the reconciler to allow it.
    pub voter_change: SharedVoterChange,
    /// One change at a time. A newcomer commits its addresses and then its
    /// membership entry, and any other membership entry applied in between
    /// drops the addresses of a node that is no member yet.
    pub lock: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for Roster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Roster")
            .field("node_id", &self.node_id)
            .finish_non_exhaustive()
    }
}

impl Roster {
    /// The leader as this node knows it and the membership, at one instant.
    #[must_use]
    pub fn leader_and_membership(&self) -> (Option<NodeId>, Arc<StoredMembershipOf<TypeConfig>>) {
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        (known_leader(&m), Arc::clone(&m.membership_config))
    }

    /// The membership, if it is this node's to change.
    fn led(&self) -> Result<Arc<StoredMembershipOf<TypeConfig>>, Refusal> {
        let (leader, membership) = self.leader_and_membership();
        if leader == Some(self.node_id) {
            Ok(membership)
        } else {
            Err(Refusal::NotLeader(leader))
        }
    }

    /// Take in a node that has no Raft log, as a learner. Never waits for the
    /// node itself.
    ///
    /// # Errors
    /// The node may not join, or a step of it did not commit. Asking again is
    /// safe.
    pub async fn join(&self, req: &JoinRequest) -> Result<(), Refusal> {
        // Nothing commits without one of two voters, so its return never waits
        // for another change: the change may be waiting for its vote.
        let _guard = if self.standing(req) == Standing::OneOfTwo {
            None
        } else {
            Some(self.lock.lock().await)
        };
        self.led()?;
        let standing = self.standing(req);
        let addrs = self.may_join(req, &standing)?;

        self.wal_positions.forget(req.node_id);
        if standing != Standing::OneOfTwo {
            self.record(req, &addrs, &standing).await.map_err(|e| {
                Refusal::NotCommitted(format!("Failed to replicate node metadata in Raft: {e}"))
            })?;
        }
        let held = if standing == Standing::Voter {
            let (_, membership) = self.leader_and_membership();
            let stay = membership.voter_ids().filter(|id| *id != req.node_id);
            Some(self.hold(stay.collect(), false).await?)
        } else {
            None
        };
        membership::admit(&self.raft, req.node_id, &req.raft_addr, held.as_ref())
            .await
            .map_err(|e| Refusal::NotCommitted(format!("Failed to admit node: {e}")))?;
        info!(node_id = req.node_id, was = ?standing, "Admitted node");
        Ok(())
    }

    /// Wait until the voters may become `voters` at the cost of no acknowledged
    /// write, but for those an operator accepts to lose. Keep what this returns
    /// until the change has been applied.
    async fn hold(
        &self,
        voters: BTreeSet<NodeId>,
        accept_write_loss: bool,
    ) -> Result<Held<'_>, Refusal> {
        let by = *self.raft.metrics().borrow_watched().vote.leader_id();
        let held = self.voter_change.hold(by, voters, accept_write_loss).await;
        held.map_err(|why| Refusal::Conflict(why.to_string()))
    }

    fn standing(&self, req: &JoinRequest) -> Standing {
        let (_, membership) = self.leader_and_membership();
        Standing::of(membership.membership(), req.node_id, &req.raft_addr)
    }

    fn may_join(
        &self,
        req: &JoinRequest,
        standing: &Standing,
    ) -> Result<AdvertisedAddresses, Refusal> {
        let Some(addrs) = req.to_advertised() else {
            return Err(Refusal::Invalid(
                "Invalid address in join request".to_string(),
            ));
        };
        let committed = self.cluster_state.read().feature_level;
        if let Some(why) = req.feature_level_refusal(committed) {
            return Err(Refusal::Conflict(why));
        }
        if let Standing::Elsewhere { registered } = standing {
            return Err(Refusal::Conflict(format!(
                "Node {} is already a member at raft_addr {registered}, which does not match {}; \
                 remove the node before re-joining with different addresses",
                req.node_id, req.raft_addr
            )));
        }
        Ok(addrs)
    }

    /// Commit the node's addresses, and that it is meant to vote, before its
    /// membership entry: applying that entry looks the member up, and a voter
    /// that starts over as a learner is promoted again from its intent.
    async fn record(
        &self,
        req: &JoinRequest,
        addrs: &AdvertisedAddresses,
        standing: &Standing,
    ) -> Result<(), ProposeError> {
        let node_id = req.node_id;
        self.commit(ClusterCommand::AddNode(NodeInfo {
            id: node_id,
            pg_addr: addrs.pg_addr,
            raft_addr: addrs.raft_addr,
            mgmt_addr: addrs.mgmt_addr,
            metrics_addr: addrs.metrics_addr,
            role: NodeRole::Follower,
            last_seen: 0,
        }))
        .await?;
        if req.voter || *standing == Standing::Voter {
            self.commit(ClusterCommand::IntendVoter { node_id }).await?;
        }
        info!(node_id, ?addrs, "Replicated node info through Raft");
        Ok(())
    }

    async fn commit(&self, command: ClusterCommand) -> Result<(), ProposeError> {
        propose(&self.raft, &self.cluster_state, command)
            .await
            .map(drop)
    }

    /// Whether `node`'s last reported WAL position is fresh and within the
    /// committed sync mode's threshold of every fresh position this leader
    /// holds. Advisory: the voters' live check decides any election that
    /// follows.
    fn wal_caught_up(&self, node: NodeId) -> (bool, &'static str) {
        let threshold = self.cluster_state.read().lsn_catchup_threshold_bytes();
        let now = self.lease.read().now();
        self.wal_positions.caught_up(node, threshold, now)
    }

    /// Make members whose WAL is within the catch-up threshold voters, all in
    /// one change.
    ///
    /// # Errors
    /// One of them may not vote yet, or the change did not commit.
    pub async fn promote(&self, ids: &BTreeSet<NodeId>) -> Result<(), Refusal> {
        let _guard = self.lock.lock().await;
        let membership = self.led()?;
        for &id in ids {
            let (caught_up, reason) = self.wal_caught_up(id);
            if !caught_up {
                return Err(Refusal::Conflict(format!(
                    "Node {id} is too far behind cluster WAL position ({reason}). Wait for \
                     replication to catch up before promoting."
                )));
            }
            if Role::of(membership.membership(), id) == Role::Removed {
                return Err(Refusal::Conflict(format!(
                    "Node {id} is not a member of the cluster; call POST /api/v1/cluster/join first"
                )));
            }
        }
        let voters = membership.voter_ids().chain(ids.iter().copied());
        let held = self.hold(voters.collect(), false).await?;
        membership::promote(&self.raft, ids.clone(), &held)
            .await
            .map_err(|e| Refusal::NotCommitted(format!("Failed to promote {ids:?}: {e}")))?;
        info!(?ids, "Promoted to voter");
        for &id in ids {
            if !self.applied(id, Role::Voter).await {
                return Err(Refusal::NotApplied(format!(
                    "Node {id} promote timed out waiting for membership apply"
                )));
            }
        }
        Ok(())
    }

    /// Carry out the committed voter intent: promote each intended voter that
    /// is a learner, through the same gate as an operator's promotion.
    ///
    /// Runs on every node and acts only while this node leads, so the intent
    /// is carried out whichever node leads and survives the joiner that asked
    /// for it. A learner whose WAL is still behind waits for the next look.
    pub async fn promote_intended_voters(&self, mut shutdown_rx: watch::Receiver<bool>) {
        loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => return,
                () = tokio::time::sleep(VOTER_INTENT_INTERVAL) => {}
            }
            let Ok(membership) = self.led() else {
                continue;
            };
            let learners = membership.membership().non_write_voter_ids().collect();
            let intent = self.cluster_state.read().voter_intent.clone();
            let ready = intended_learners(&intent, &learners)
                .into_iter()
                .filter(|id| self.wal_caught_up(*id).0)
                .collect();
            let ready = next_voters(membership.voter_ids().count(), ready);
            if ready.is_empty() {
                continue;
            }
            match self.promote(&ready).await {
                Ok(()) => info!(?ready, "Intended voters promoted"),
                Err(why) => debug!(?ready, %why, "Intended voters not promoted yet"),
            }
        }
    }

    /// Take a member out, with its replicated record. Returns how many voters
    /// are left, if it was one.
    ///
    /// # Errors
    /// It may not be removed, or the change did not commit.
    pub async fn remove(
        &self,
        id: NodeId,
        accept_write_loss: bool,
    ) -> Result<Option<usize>, Refusal> {
        let _guard = self.lock.lock().await;
        let seen = self.led()?;
        if id == self.node_id {
            return Err(Refusal::Invalid(
                "Cannot remove the current leader. Transfer leadership first.".to_string(),
            ));
        }
        let membership = seen.membership();
        let (left, held) = match Role::of(membership, id) {
            // A no-op change would commit and report success, making a
            // mistyped id look like a completed removal.
            Role::Removed => return Err(Refusal::NotAMember(id)),
            Role::Voter => {
                may_remove_voter(membership, id)?;
                let stay = membership.voter_ids().filter(|voter| *voter != id);
                let stay: BTreeSet<NodeId> = stay.collect();
                let left = stay.len();
                (Some(left), Some(self.hold(stay, accept_write_loss).await?))
            }
            Role::Learner => (None, None),
        };
        membership::remove(&self.raft, id, &seen, held.as_ref())
            .await
            .map_err(|e| Refusal::NotCommitted(format!("Failed to remove node: {e}")))?;
        info!(node_id = id, "Node removed from cluster");
        if !self.applied(id, Role::Removed).await {
            return Err(Refusal::NotApplied(format!(
                "Node {id} remove timed out waiting for membership apply"
            )));
        }
        self.forget(id).await;
        Ok(left)
    }

    /// Drop a removed node's voter intent and any upgrade's wait for its
    /// rejoin, or the leader promotes it from the one and waits for the other
    /// for good. The removal has committed, so a failure here is only logged;
    /// removing the node again drops them.
    async fn forget(&self, id: NodeId) {
        match self.commit(ClusterCommand::RemoveNode(id)).await {
            Ok(()) => info!(node_id = id, "Dropped replicated record for removed node"),
            Err(e) => warn!(
                node_id = id,
                error = %e,
                "Removed from membership but its replicated record remains; \
                 /cluster/nodes will still list it"
            ),
        }
    }

    /// Wait until this node's metrics show `id` in its new role.
    async fn applied(&self, id: NodeId, role: Role) -> bool {
        let limit = Duration::from_secs(MEMBERSHIP_APPLY_TIMEOUT_SECS);
        let watch = self.raft.wait(Some(limit));
        let applied = watch.metrics(
            |m| Role::of(m.membership_config.membership(), id) == role,
            "membership change applied",
        );
        applied.await.is_ok()
    }
}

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

/// Refuse a removal that leaves a cluster of several voters with one: it has
/// no fault tolerance, and back-to-back removals reach it silently.
fn may_remove_voter(membership: &Membership, id: NodeId) -> Result<(), Refusal> {
    let voters = membership.voter_ids().count();
    match voters.saturating_sub(1) {
        0 => Err(Refusal::Invalid(
            "Cannot remove last voter from cluster".to_string(),
        )),
        1 => Err(Refusal::Invalid(format!(
            "Refusing remove: would leave a single voter, destroying fault tolerance (current \
             voters: {voters}). If this is intentional, transfer leadership to that node and \
             re-bootstrap as a single-node cluster."
        ))),
        2 => {
            warn!(
                node_id = id,
                "Cluster will lose HA after this removal (will have 2 voters)"
            );
            Ok(())
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// Voters and learners at `10.0.0.{id}:5433`.
    fn membership(voters: &[NodeId], learners: &[NodeId]) -> Membership {
        let nodes: BTreeMap<NodeId, BasicNode> = voters
            .iter()
            .chain(learners)
            .map(|id| (*id, BasicNode::new(format!("10.0.0.{id}:5433"))))
            .collect();
        Membership::new(vec![voters.iter().copied().collect()], nodes).unwrap()
    }

    /// Only an intended voter that is a learner now is promoted: a voter is
    /// already what was intended, and a node not yet a member has nothing to
    /// promote.
    #[test]
    fn only_intended_voters_that_are_learners_are_promoted() {
        let learners = BTreeSet::from([4, 5]);
        assert_eq!(intended_learners(&[2, 4, 7], &learners), vec![4]);
        assert_eq!(intended_learners(&[], &learners), Vec::<NodeId>::new());
    }

    #[test]
    fn a_lone_voter_grows_at_once_and_three_by_one() {
        assert_eq!(next_voters(1, vec![2, 3]), [2, 3].into());
        assert_eq!(next_voters(3, vec![5, 4]), [5].into());
        assert_eq!(next_voters(3, Vec::new()), BTreeSet::new());
    }

    #[test]
    fn a_node_that_asks_to_join_is_what_the_membership_says() {
        let of = |voters: &[NodeId], id| {
            let addr = format!("10.0.0.{id}:5433");
            Standing::of(&membership(voters, &[9]), id, &addr)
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
    fn a_removal_never_leaves_one_voter() {
        assert_eq!(may_remove_voter(&membership(&[1, 2, 3], &[]), 3), Ok(()));
        for voters in [vec![1, 2], vec![1]] {
            let refused = may_remove_voter(&membership(&voters, &[]), 1);
            assert!(matches!(refused, Err(Refusal::Invalid(_))), "{voters:?}");
        }
    }
}
