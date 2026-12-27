//! A change of voters waits for the WAL.
//!
//! Raft commits a change on a majority of the new voters, and its own log with
//! it. An acknowledged write is only on as many servers as the voters of its
//! time needed, and those can be too few of the new ones: a removal takes a
//! copy away, and an addition can raise the number. So the change is made only
//! once enough of the new voters hold it, and nobody proposes it to Raft
//! before that: made first and proven later, the leader could die in between.
//!
//! Whoever changes the membership asks here. The leader's reconciler, which
//! sets the sync list and sees what the standbys flush, answers.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use openraft::impls::leader_id_adv::LeaderId;
use openraft::raft::Precondition;
use parking_lot::Mutex;
use tokio::sync::watch;

use super::raft::TypeConfig;
use super::state_machine::NodeId;

/// How long a change waits. The endpoint that asked has to answer within its
/// own timeout, and the change has yet to commit.
const PATIENCE: Duration = Duration::from_secs(10);

/// A change of voters somebody wants to make.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Asked {
    /// The leadership it is to be made under, and no later one.
    pub by: LeaderId<u64, NodeId>,
    /// The voters there are to be.
    pub voters: BTreeSet<NodeId>,
    /// An operator lets go of what only a voter to go holds, which is lost for
    /// good. Counts with a leader that is not cleared, and with no other.
    pub accept_write_loss: bool,
}

/// A voter to be that lacks what the leader has flushed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Behind {
    pub node: NodeId,
    /// `None` when it does not stream from the leader.
    pub bytes: Option<u64>,
}

impl std::fmt::Display for Behind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.bytes {
            Some(bytes) => write!(f, "node {} is {bytes} bytes behind", self.node),
            None => write!(f, "node {} does not stream from the leader", self.node),
        }
    }
}

/// Why a change was not made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    voters: BTreeSet<NodeId>,
    why: Answer,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { voters, why } = self;
        let behind = match why {
            Answer::Closed {
                known,
                let_go: false,
            } => {
                return write!(
                    f,
                    "Nothing was changed: this leader has not opened, because it may lack \
                     acknowledged writes. {known} Any of these nodes may be the last to hold them: \
                     bring back every one whose disk is intact. Only if one is gone for good, \
                     remove it with --accept-write-loss. That gives up all that was confirmed past \
                     the end of this leader's WAL, whichever of them confirmed it, and that no node \
                     still has."
                );
            }
            Answer::Closed {
                known,
                let_go: true,
            } => {
                return write!(
                    f,
                    "No node was removed yet. The loss is accepted, and this leader opens once \
                     every other voter has said what it holds: ask again then. {known}"
                );
            }
            Answer::NoQuorum(silent) => {
                return write!(
                    f,
                    "Nothing was changed: of voters {voters:?}, {silent:?} do not answer the \
                     leader, and without a majority the cluster would stop. Bring them back \
                     first. One that is gone for good can be removed itself."
                );
            }
            Answer::Waits(behind) => behind.as_slice(),
            Answer::None | Answer::Allowed => &[],
        };
        write!(
            f,
            "Nothing was changed: voters {voters:?} could elect a leader without writes this one \
             acknowledged. "
        )?;
        if behind.is_empty() {
            return write!(
                f,
                "This leader's PostgreSQL has not said what its standbys hold; try again."
            );
        }
        let behind: Vec<String> = behind.iter().map(ToString::to_string).collect();
        write!(
            f,
            "Of them, {}. Try again once enough have caught up. If none of the voters streams, the \
             leader falls back to async and then allows this, at a price: writes it acknowledged \
             that none of them holds are lost if it fails.",
            behind.join(", ")
        )
    }
}

/// How the reconciler stands on the change asked for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Answer {
    #[default]
    None,
    Waits(Vec<Behind>),
    /// These of the new voters do not answer the leader, and the rest are no
    /// majority.
    NoQuorum(BTreeSet<NodeId>),
    /// The leader is not cleared, and `known` is what it can say of the writes
    /// it may lack. An operator may have `let_go` of those already.
    Closed {
        known: String,
        let_go: bool,
    },
    Allowed,
}

/// The change of voters in hand on this node, if any.
#[derive(Debug, Default)]
pub struct VoterChange {
    asked: watch::Sender<Option<Asked>>,
    answer: watch::Sender<Answer>,
    /// What was given up with each voter an operator let go of here, for
    /// whoever takes it out in the end.
    accepted: Mutex<BTreeMap<NodeId, String>>,
}

/// Shared handle.
pub type SharedVoterChange = Arc<VoterChange>;

/// While this lives, the sync list serves both the voters there are and those
/// there are to be. Keep it until the change has been applied.
#[derive(Debug)]
#[must_use]
pub struct Held<'a> {
    change: &'a VoterChange,
    by: LeaderId<u64, NodeId>,
}

impl VoterChange {
    /// Ask that the voters become `voters`, and wait until that costs no
    /// acknowledged write. One at a time: the caller holds the membership lock.
    ///
    /// # Errors
    /// Too few of them held the leader's WAL in time.
    pub async fn hold(
        &self,
        by: LeaderId<u64, NodeId>,
        voters: BTreeSet<NodeId>,
        accept_write_loss: bool,
    ) -> Result<Held<'_>, Refused> {
        let mut answers = self.answer.subscribe();
        let held = Held { change: self, by };
        self.ask(Asked {
            by,
            voters: voters.clone(),
            accept_write_loss,
        });
        let allowed = async {
            let allowed = answers.wait_for(|answer| *answer == Answer::Allowed);
            allowed.await.is_ok()
        };
        if tokio::time::timeout(PATIENCE, allowed)
            .await
            .unwrap_or(false)
        {
            return Ok(held);
        }
        let why = self.answer.borrow().clone();
        Err(Refused { voters, why })
    }

    pub(super) fn ask(&self, asked: Asked) {
        self.answer.send_replace(Answer::None);
        self.asked.send_replace(Some(asked));
    }

    pub(super) fn asked(&self) -> Option<Asked> {
        self.asked.borrow().clone()
    }

    pub(super) fn is_allowed(&self) -> bool {
        *self.answer.borrow() == Answer::Allowed
    }

    /// Let `asked` go, if it is still what is asked.
    pub(super) fn allow(&self, asked: &Asked) {
        self.answer(asked, Answer::Allowed);
    }

    /// Say whom `asked` waits for.
    pub(super) fn wait_for(&self, asked: &Asked, behind: Vec<Behind>) {
        if !self.is_allowed() {
            self.answer(asked, Answer::Waits(behind));
        }
    }

    /// Say which of the voters of `asked` do not answer, too many for Raft ever
    /// to commit it.
    pub(super) fn stay_with_a_quorum(&self, asked: &Asked, silent: BTreeSet<NodeId>) {
        if !self.is_allowed() {
            self.answer(asked, Answer::NoQuorum(silent));
        }
    }

    /// An operator lets go of `node`, and of what `given_up` says.
    pub(super) fn accept(&self, node: NodeId, given_up: &str) {
        self.accepted.lock().insert(node, given_up.to_string());
    }

    /// Only `let_go` are let go of still: one that answered after all was not
    /// lost, nor what it held.
    pub(super) fn only_accept(&self, let_go: &BTreeSet<NodeId>) {
        let mut accepted = self.accepted.lock();
        accepted.retain(|node, _| let_go.contains(node));
    }

    /// What was given up with `node`, which is taken out. Said once.
    pub(super) fn given_up_with(&self, node: NodeId) -> Option<String> {
        self.accepted.lock().remove(&node)
    }

    /// Say what a leader that is not cleared knows of the writes it may lack.
    pub(super) fn stay_closed(&self, asked: &Asked, known: String, let_go: bool) {
        self.answer(asked, Answer::Closed { known, let_go });
    }

    fn answer(&self, asked: &Asked, answer: Answer) {
        if self.asked.borrow().as_ref() == Some(asked) {
            self.answer.send_replace(answer);
        }
    }
}

impl Held<'_> {
    /// Raft makes the change only under the leadership that was asked: another,
    /// even of this node, has acknowledged writes nobody weighed.
    pub(super) const fn precondition(&self) -> Precondition<TypeConfig> {
        Precondition::CommittedLeaderId {
            committed_leader_id: self.by,
        }
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.change.asked.send_replace(None);
        self.change.answer.send_replace(Answer::None);
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    const LEADER: LeaderId<u64, NodeId> = LeaderId {
        term: 3,
        node_id: 1,
    };

    /// The operator learns which nodes to look at, and how far off they are.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_names_who_is_behind_and_by_how_much() {
        let change = VoterChange::default();
        let behind = |node, bytes| Behind { node, bytes };
        let answer = async {
            let asked = change.asked().unwrap();
            change.wait_for(&asked, vec![behind(4, Some(1_234)), behind(5, None)]);
        };
        let (held, ()) = tokio::join!(change.hold(LEADER, [1, 4, 5].into(), false), answer);
        let refused = held.unwrap_err().to_string();
        assert!(refused.contains("node 4 is 1234 bytes behind"), "{refused}");
        assert!(refused.contains("node 5 does not stream"), "{refused}");
        assert!(refused.contains("are lost if it fails"), "{refused}");
        assert_eq!(change.asked(), None, "still planned for");
    }

    /// Whoever asked for the wrong node learns which one is down.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_names_who_does_not_answer() {
        let change = VoterChange::default();
        let answer = async {
            let asked = change.asked().unwrap();
            change.stay_with_a_quorum(&asked, [3].into());
        };
        let (held, ()) = tokio::join!(change.hold(LEADER, [1, 3].into(), false), answer);
        let refused = held.unwrap_err().to_string();
        assert!(refused.contains("{3} do not answer"), "{refused}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_change_is_held_from_its_answer_until_it_is_done() {
        let change = VoterChange::default();
        let answer = async {
            let asked = change.asked().unwrap();
            // The answer to a question that is no longer asked counts for
            // nothing.
            let other = Asked {
                voters: [1, 2, 3].into(),
                ..asked
            };
            change.allow(&other);
            assert!(!change.is_allowed());
            change.allow(&asked);
            // Nor does an allowed change wait again.
            change.wait_for(&asked, Vec::new());
        };
        let (held, ()) = tokio::join!(change.hold(LEADER, [1, 4, 5].into(), false), answer);
        let held = held.unwrap();
        assert!(change.asked().is_some());
        drop(held);
        assert_eq!((change.asked(), change.is_allowed()), (None, false));
    }
}
