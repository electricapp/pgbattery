//! Who is in the cluster, and who may vote: every membership change goes
//! through here.
//!
//! A node votes only with the log it voted with. One that lost its Raft store
//! asks to join again, and until it holds the log anew it is no voter.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use openraft::alias::StoredMembershipOf;
use openraft::async_runtime::WatchReceiver as _;
use openraft::errors::{ChangeMembershipError, ClientWriteError, RaftError};
use openraft::raft::Precondition;
use openraft::{BasicNode, ChangeMembers, Membership};

use super::raft::{Raft, TypeConfig};
use super::state_machine::NodeId;
use super::voter_change::Held;
use crate::config::constants::{MGMT_API_JOIN_MAX_RETRIES, MGMT_API_JOIN_RETRY_DELAY_MS};
use crate::error::{Error, Result};

#[cfg(kani)]
mod proofs;

/// What a node that asks to join already is to the cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Standing {
    Newcomer,
    Learner,
    /// One voter of several: the others commit without it.
    Voter,
    /// One of two voters. Nothing commits without it, and the leader alone
    /// holds everything that did.
    OneOfTwo,
    /// The id belongs to a member at another address.
    Elsewhere {
        registered: String,
    },
}

impl Standing {
    #[must_use]
    pub fn of(membership: &Membership<NodeId, BasicNode>, id: NodeId, raft_addr: &str) -> Self {
        let registered = membership.get_node(&id).map(|node| node.addr.as_str());
        let voters: BTreeSet<NodeId> = membership.voter_ids().collect();
        Self::from_record(registered, raft_addr, voters.contains(&id), voters.len())
    }

    /// `registered` is the address the membership has for the node, if any.
    fn from_record(
        registered: Option<&str>,
        raft_addr: &str,
        is_voter: bool,
        voter_count: usize,
    ) -> Self {
        match (registered, is_voter, voter_count) {
            (None, ..) => Self::Newcomer,
            (Some(registered), ..) if registered != raft_addr => Self::Elsewhere {
                registered: registered.to_string(),
            },
            (Some(_), false, _) => Self::Learner,
            (Some(_), true, 2) => Self::OneOfTwo,
            (Some(_), true, _) => Self::Voter,
        }
    }
}

/// Take in a node with an empty log. Never waits for the node itself: it
/// starts Raft only once this has answered.
///
/// # Errors
/// Returns an error if the change does not commit, or if `id` is a member at
/// another address.
pub async fn admit(
    raft: &Raft,
    id: NodeId,
    raft_addr: &str,
    weighed: Option<&Held<'_>>,
) -> Result<()> {
    let membership = Arc::clone(&raft.metrics().borrow_watched().membership_config);
    match Standing::of(membership.membership(), id, raft_addr) {
        Standing::Newcomer => {
            let node = BTreeMap::from([(id, BasicNode::new(raft_addr))]);
            return change(raft, ChangeMembers::AddNodes(node), None).await;
        }
        Standing::Elsewhere { registered } => {
            return Err(Error::Raft(format!(
                "node {id} is a member at {registered}, not {raft_addr}"
            )));
        }
        Standing::Voter => {
            let Some(weighed) = weighed else {
                return Err(Error::Raft(format!("node {id} is a voter again")));
            };
            let demotion = ChangeMembers::RemoveVoters([id].into());
            change(raft, demotion, Some(weighed)).await?;
        }
        Standing::Learner | Standing::OneOfTwo => {}
    }
    raft.trigger()
        .allow_next_revert(&id, true)
        .await
        .map_err(|e| Error::Raft(e.to_string()))?
        .map_err(|e| Error::Raft(e.to_string()))
}

/// Make learners voters, in one change, as `weighed`.
///
/// # Errors
/// Returns an error if the change does not commit.
pub async fn promote(raft: &Raft, ids: BTreeSet<NodeId>, weighed: &Held<'_>) -> Result<()> {
    change(raft, ChangeMembers::AddVoterIds(ids), Some(weighed)).await
}

/// Take `id` out, a voter only as `weighed`. `seen` is the membership that
/// allowed it: any change since then refuses this one.
///
/// # Errors
/// Returns an error if the change does not commit.
pub async fn remove(
    raft: &Raft,
    id: NodeId,
    seen: &StoredMembershipOf<TypeConfig>,
    weighed: Option<&Held<'_>>,
) -> Result<()> {
    let change = ChangeMembers::Batch(vec![
        ChangeMembers::RemoveVoters([id].into()),
        ChangeMembers::RemoveNodes([id].into()),
    ]);
    let unchanged = Precondition::LastMembershipLogId {
        last_membership_log_id: *seen.log_id(),
    };
    let same_leader = weighed.map(Held::precondition);
    let preconditions = std::iter::once(unchanged).chain(same_leader);
    raft.change_membership_if(change, true, preconditions)
        .await
        .map_err(|e| Error::Raft(e.to_string()))?;
    Ok(())
}

/// Commit one change, waiting out the one before it; one of the voters only
/// while the leader that weighed it leads.
async fn change(
    raft: &Raft,
    change: ChangeMembers<NodeId, BasicNode>,
    weighed: Option<&Held<'_>>,
) -> Result<()> {
    let mut retries = MGMT_API_JOIN_MAX_RETRIES;
    loop {
        let same_leader = weighed.map(Held::precondition);
        match raft
            .change_membership_if(change.clone(), true, same_leader)
            .await
        {
            Ok(_) => return Ok(()),
            Err(RaftError::APIError(ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::InProgress(_)
                | ChangeMembershipError::UncommittedLeaderLog(_),
            ))) if retries > 0 => {
                retries -= 1;
                tokio::time::sleep(Duration::from_millis(MGMT_API_JOIN_RETRY_DELAY_MS)).await;
            }
            Err(e) => return Err(Error::Raft(e.to_string())),
        }
    }
}
