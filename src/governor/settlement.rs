//! What a new leader must know before its primary opens: where the WAL of a
//! majority ends for good. Raft's term check, which `PostgreSQL` lacks.
//!
//! A write acknowledged under sync is on nodes that meet every majority. A
//! voter that has settled under the leader of a term confirms nothing to an
//! older one, so once a majority has, each such write is on one of them. The
//! leader opens only when it has all the WAL of such a majority, and a voter
//! that has more is handed the leadership. An election weighs no WAL.
//! `tla/clearance.tla` checks it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parking_lot::RwLock;
use pgbattery_core::{NodeId, WalEnd};
use serde::{Deserialize, Serialize};

/// A leader's question to every member: where does your WAL end in my term?
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskSettled {
    pub term: u64,
    /// It has all the WAL of a majority, so others may attach to it.
    pub cleared: bool,
}

/// Where a node's WAL ends once it takes none from a leader before `term`'s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settled {
    pub term: u64,
    /// `None` for a node with no data directory, which holds nothing.
    pub wal: Option<WalEnd>,
    /// It gave that WAL up with its data directory and has yet to get it back.
    pub given_up: bool,
}

/// Why a node has yet to settle under the leader that asks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Unsettled {
    /// Its reconciler has yet to look, in this term.
    #[default]
    Unseen,
    /// It may still confirm a commit of an older leader.
    Attached,
    /// It restarted, and says where its WAL ends once it has replayed it all.
    Replaying,
    /// Its `PostgreSQL` does not answer.
    NoServer,
}

pub type Reply = Result<Settled, Unsettled>;

/// Between this node's reconciler and the leaders that ask it.
#[derive(Debug, Default)]
pub struct Following {
    /// Its answer, for the newest term it settled in.
    pub settled: Option<Settled>,
    /// What keeps it from settling in a newer one.
    pub unsettled: Unsettled,
    /// The newest term whose leader said it is cleared.
    pub cleared: u64,
}

pub type SharedFollowing = Arc<RwLock<Following>>;

impl Following {
    /// # Errors
    /// Why this node has not settled in the term of the leader that asks.
    pub fn answer(&mut self, ask: AskSettled) -> Reply {
        if ask.cleared {
            self.cleared = self.cleared.max(ask.term);
        }
        let settled = self.settled.filter(|settled| settled.term == ask.term);
        settled.ok_or(self.unsettled)
    }
}

/// What asking a voter came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    Settled(Option<WalEnd>),
    /// Settled on WAL it no longer has, so it cannot lead with it.
    GaveUp(WalEnd),
    NotYet(Unsettled),
    Silent,
}

/// Whether a leader's primary may open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Judgement {
    /// It has all the WAL of a majority that has settled.
    Cleared,
    /// `ahead` holds the most WAL this leader lacks, and is who should lead
    /// once nobody else is left `to_hear` from.
    Waiting {
        ahead: Option<NodeId>,
        to_hear: bool,
    },
}

/// Whether a leader whose WAL ends at `own` has all a voter holds.
///
/// Timelines order first, as Raft orders a log's last term before its length:
/// a later one was begun by a leader this rule cleared, so what an earlier one
/// holds past that fork was never acknowledged, however far its LSN runs.
#[must_use]
pub const fn covers(own: WalEnd, voter: Option<WalEnd>) -> bool {
    let Some(voter) = voter else {
        return true;
    };
    own.timeline > voter.timeline || (own.timeline == voter.timeline && own.lsn >= voter.lsn)
}

/// Judge a leader by its voters' answers. `configs` are the voter sets that
/// may elect, more than one while a membership change is under way.
///
/// `own` is `None` for a leader that gave up what it held: it covers nobody,
/// and any voter with WAL is ahead of it.
#[must_use]
pub fn judge(
    leader: NodeId,
    own: Option<WalEnd>,
    configs: &[BTreeSet<NodeId>],
    answers: &BTreeMap<NodeId, Answer>,
) -> Judgement {
    let covered = |id: &NodeId| {
        own.is_some_and(|own| {
            *id == leader
                || match answers.get(id) {
                    Some(Answer::Settled(wal)) => covers(own, *wal),
                    Some(Answer::GaveUp(wal)) => covers(own, Some(*wal)),
                    Some(Answer::NotYet(_) | Answer::Silent) | None => false,
                }
        })
    };
    let majority = |voters: &BTreeSet<NodeId>| {
        2 * voters.iter().filter(|id| covered(id)).count() > voters.len()
    };
    if configs.iter().all(majority) {
        return Judgement::Cleared;
    }
    let voters: BTreeSet<NodeId> = configs.iter().flatten().copied().collect();
    let ahead = voters
        .iter()
        .filter(|id| !covered(id))
        .filter_map(|id| match answers.get(id) {
            Some(Answer::Settled(Some(wal))) => Some((*wal, *id)),
            _ => None,
        })
        .max()
        .map(|(_, id)| id);
    let to_hear = voters
        .iter()
        .any(|id| *id != leader && matches!(answers.get(id), None | Some(Answer::NotYet(_))));
    Judgement::Waiting { ahead, to_hear }
}

#[cfg(test)]
#[allow(
    clippy::indexing_slicing,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const fn at(timeline: u32, lsn: u64) -> WalEnd {
        WalEnd { timeline, lsn }
    }

    const fn settled(timeline: u32, lsn: u64) -> Answer {
        Answer::Settled(Some(at(timeline, lsn)))
    }

    /// Node 1 leads three voters with WAL to 100 on timeline 2.
    fn judged(node2: Answer, node3: Answer) -> Judgement {
        let answers = BTreeMap::from([(2, node2), (3, node3)]);
        judge(1, Some(at(2, 100)), &[[1, 2, 3].into()], &answers)
    }

    #[test]
    fn one_covered_voter_of_three_clears_the_leader() {
        let gave_up = Answer::GaveUp(at(2, 100));
        for covered in [settled(2, 100), Answer::Settled(None), gave_up] {
            assert_eq!(judged(covered, Answer::Silent), Judgement::Cleared);
        }
    }

    /// Node 2 was cloning a leader that is lost. It may have confirmed a write
    /// this one lacks, and has nothing to lead with itself.
    #[test]
    fn wal_that_was_given_up_is_waited_for_and_not_handed_over_to() {
        let gave_up = Answer::GaveUp(at(2, 101));
        for (node3, ahead) in [(Answer::Silent, None), (settled(3, 0), Some(3))] {
            let to_hear = false;
            assert_eq!(
                judged(gave_up, node3),
                Judgement::Waiting { ahead, to_hear }
            );
        }
    }

    /// Elected with its own directory given up, it leaves to whoever has most,
    /// and is not handed the leadership back.
    #[test]
    fn a_leader_with_nothing_to_lead_with_hands_over() {
        let configs = [[1, 2, 3].into()];
        let judged = |answers: [Answer; 2]| {
            let answers = (2..).zip(answers).collect();
            judge(1, None, &configs, &answers)
        };
        let to_hear = false;
        for (answers, ahead) in [
            ([settled(2, 7), Answer::Silent], Some(2)),
            ([settled(2, 7), settled(2, 8)], Some(3)),
            ([Answer::GaveUp(at(2, 9)), settled(2, 8)], Some(3)),
            ([Answer::GaveUp(at(2, 9)), Answer::Settled(None)], None),
        ] {
            assert_eq!(judged(answers), Judgement::Waiting { ahead, to_hear });
        }
    }

    /// Elle `asymmetric_partition`, term 4: a deposed primary's shutdown
    /// checkpoint, which archiving puts at the start of a fresh segment, ran
    /// past the acknowledged writes of the timeline after it.
    #[test]
    fn an_earlier_timeline_holds_nothing_back_however_far_its_lsn_runs() {
        assert_eq!(
            judged(settled(1, u64::MAX), Answer::Silent),
            Judgement::Cleared
        );
        assert!(!covers(at(1, u64::MAX), Some(at(2, 0))));
    }

    /// The one byte may be an acknowledged commit only that voter holds.
    #[test]
    fn a_leader_one_byte_short_waits_for_the_others_and_then_hands_over() {
        let replaying = Answer::NotYet(Unsettled::Replaying);
        for (node3, to_hear) in [(replaying, true), (Answer::Silent, false)] {
            let ahead = Some(2);
            assert_eq!(
                judged(settled(2, 101), node3),
                Judgement::Waiting { ahead, to_hear }
            );
        }
    }

    #[test]
    fn leadership_goes_to_whoever_holds_the_most() {
        let (ahead, to_hear) = (Some(3), false);
        assert_eq!(
            judged(settled(2, 101), settled(3, 5)),
            Judgement::Waiting { ahead, to_hear }
        );
    }

    #[test]
    fn silence_clears_nobody_but_a_sole_voter() {
        let (ahead, to_hear) = (None, false);
        assert_eq!(
            judged(Answer::Silent, Answer::Silent),
            Judgement::Waiting { ahead, to_hear }
        );
        assert_eq!(
            judge(1, Some(at(1, 0)), &[[1].into()], &BTreeMap::new()),
            Judgement::Cleared
        );
    }

    #[test]
    fn a_membership_change_needs_a_majority_of_both_sets() {
        let configs = [[1, 2, 3].into(), [1, 4, 5].into()];
        let judged = |heard: &[NodeId]| {
            let answers = heard.iter().map(|id| (*id, settled(2, 1))).collect();
            judge(1, Some(at(2, 100)), &configs, &answers)
        };
        assert_ne!(judged(&[2, 3]), Judgement::Cleared);
        assert_eq!(judged(&[2, 5]), Judgement::Cleared);
    }

    #[test]
    fn an_answer_is_for_one_term() {
        let settled = Settled {
            term: 4,
            wal: None,
            given_up: false,
        };
        let mut following = Following {
            settled: Some(settled),
            unsettled: Unsettled::Replaying,
            cleared: 0,
        };
        let ask = |term, cleared| AskSettled { term, cleared };
        let not_yet = Err(Unsettled::Replaying);
        assert_eq!(following.answer(ask(3, true)), not_yet);
        assert_eq!(following.answer(ask(5, false)), not_yet);
        assert_eq!(following.answer(ask(4, false)), Ok(settled));
        assert_eq!(following.cleared, 3);
        // An older leader's late question takes nothing back.
        assert_eq!(following.answer(ask(2, true)), not_yet);
        assert_eq!(following.cleared, 3);
    }

    proptest! {
        /// Leadership moves only to a node with more WAL than the one before,
        /// and where theirs ends is settled, so it passes each node once.
        #[test]
        fn a_hand_over_always_goes_up(
            ends in proptest::collection::vec((1u32..4, 0u64..50), 5),
            heard in proptest::collection::vec(any::<bool>(), 5),
            first in 0u64..5,
        ) {
            let ends: BTreeMap<NodeId, WalEnd> =
                (0..).zip(ends).map(|(id, (t, l))| (id, at(t, l))).collect();
            let configs = [ends.keys().copied().collect()];
            let mut leader = first;
            for _ in 0..5 {
                let answers = (0..).zip(&heard).map(|(id, heard)| {
                    let wal = Answer::Settled(ends.get(&id).copied());
                    (id, if *heard { wal } else { Answer::Silent })
                });
                let own = Some(ends[&leader]);
                let judged = judge(leader, own, &configs, &answers.collect());
                let Judgement::Waiting { ahead: Some(next), .. } = judged else {
                    return Ok(());
                };
                prop_assert!(ends[&next] > ends[&leader]);
                leader = next;
            }
            prop_assert!(false, "leadership went round");
        }
    }
}
