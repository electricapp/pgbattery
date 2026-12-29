//! What a new leader must know before its primary opens: where the WAL of a
//! majority ends for good. Raft's term check, which `PostgreSQL` lacks.
//!
//! A write acknowledged under sync is on nodes that meet every majority. A
//! voter that has settled under the leader of a term confirms nothing to an
//! older one, so once a majority has, each such write is on one of them. The
//! leader opens only when it has all the WAL of such a majority, or when every
//! voter has said that it has no more. One that has more is handed the
//! leadership. An election weighs no WAL. `tla/clearance.tla` checks it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parking_lot::RwLock;
use pgbattery_core::{NodeId, WalEnd};
use serde::{Deserialize, Serialize};

#[cfg(kani)]
mod proofs;

/// A leader's question to every member: where does your WAL end in my term?
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskSettled {
    pub term: u64,
    /// It is cleared to open, so others may attach to it.
    pub cleared: bool,
}

/// Why a node has yet to settle under the leader that asks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Unsettled {
    /// Its reconciler has yet to look, in this term.
    #[default]
    Unseen,
    /// It may still confirm a commit of an older leader.
    Attached,
    /// It restarted, and says where its WAL ends once it has replayed it all. If
    /// a disk lost some of that, it never does, and only a cleared leader helps.
    Replaying,
    /// Its `PostgreSQL` does not answer.
    NoServer,
}

/// What asking a voter came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    /// Its WAL ends here, and it takes none from an older leader. `None` for a
    /// node whose data the log says is superseded, by an upgrade.
    Settled(Option<WalEnd>),
    /// It gave this WAL up with its data directory, and has yet to show whether
    /// it holds it again: it cannot lead with it.
    GaveUp(WalEnd),
    /// It gave this much up, if it can say, and has it no more.
    Gone(Option<WalEnd>),
    NotYet(Unsettled),
    Silent,
}

/// Between this node's reconciler and the leaders that ask it.
#[derive(Debug, Default)]
pub struct Following {
    /// The newest term it settled in, and its answer there.
    pub settled: Option<(u64, Answer)>,
    /// What keeps it from settling in a newer one.
    pub unsettled: Unsettled,
    /// The newest term whose leader said it is cleared.
    pub cleared: u64,
    /// Its server runs, and holds all that this node gave its word for.
    pub serves: bool,
}

pub type SharedFollowing = Arc<RwLock<Following>>;

impl Following {
    /// What this node says to the leader of `ask.term`.
    pub fn answer(&mut self, ask: AskSettled) -> Answer {
        if ask.cleared {
            self.cleared = self.cleared.max(ask.term);
        }
        match self.settled {
            Some((term, answer)) if term == ask.term => answer,
            _ => Answer::NotYet(self.unsettled),
        }
    }
}

/// Whether a leader's primary may open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Judgement {
    /// It has all the WAL of a majority that has settled, or all that any voter
    /// still has.
    Cleared,
    /// `ahead` hold WAL this leader lacks, whoever has the most first. One of
    /// them should lead once nobody else is left `to_hear` from.
    Waiting { ahead: Vec<NodeId>, to_hear: bool },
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

/// A voter, as far as the leader that asks knows.
#[derive(Debug, Clone, Copy)]
struct Voter {
    id: NodeId,
    leads: bool,
    answer: Option<Answer>,
    /// An operator said that it is lost for good.
    let_go: bool,
}

impl Voter {
    /// Whether a leader whose WAL ends at `own` has all this one holds or held.
    const fn is_covered(&self, own: WalEnd) -> bool {
        self.leads
            || match self.answer {
                Some(Answer::Settled(wal)) => covers(own, wal),
                Some(Answer::GaveUp(wal) | Answer::Gone(Some(wal))) => covers(own, Some(wal)),
                Some(Answer::Gone(None) | Answer::NotYet(_) | Answer::Silent) | None => false,
            }
    }

    const fn has_no_more(&self, own: WalEnd) -> bool {
        self.is_covered(own) || self.let_go || matches!(self.answer, Some(Answer::Gone(_)))
    }

    /// The WAL this one could lead with, if a leader whose WAL ends at `own`
    /// lacks some of it.
    fn holds_more(&self, own: Option<WalEnd>) -> Option<WalEnd> {
        let Some(Answer::Settled(end)) = self.answer else {
            return None;
        };
        end.filter(|_| own.is_none_or(|own| !self.is_covered(own)))
    }
}

/// Whether one set of voters lets a leader whose WAL ends at `own` open.
///
/// Short of a majority it is cleared once no voter has more. What one gave up
/// went for a copy of a leader that had it, and that is a voter as long as no
/// operator took it out. Once one is let go of, all the others have to answer:
/// any may have what it had.
fn clears(own: WalEnd, voters: &[Voter]) -> bool {
    let covered = voters.iter().filter(|voter| voter.is_covered(own)).count();
    2 * covered > voters.len() || voters.iter().all(|voter| voter.has_no_more(own))
}

/// Whom a leader that is not cleared waits for.
fn waits_for(own: Option<WalEnd>, voters: &[Voter]) -> Judgement {
    let ahead = voters
        .iter()
        .filter_map(|voter| Some((voter.holds_more(own)?, voter.id)));
    let mut ahead: Vec<(WalEnd, NodeId)> = ahead.collect();
    ahead.sort_unstable_by(|a, b| b.cmp(a));
    let ahead = ahead.into_iter().map(|(_, id)| id).collect();
    let to_hear = voters
        .iter()
        .any(|voter| !voter.leads && matches!(voter.answer, None | Some(Answer::NotYet(_))));
    Judgement::Waiting { ahead, to_hear }
}

/// Judge a leader by its voters' answers. `configs` are the voter sets that
/// may elect, more than one while a membership change is under way. `let_go`
/// are those an operator said are lost for good.
///
/// `own` is `None` for a leader that gave up what it held: it covers nobody,
/// and any voter with WAL is ahead of it.
#[must_use]
pub fn judge(
    leader: NodeId,
    own: Option<WalEnd>,
    configs: &[BTreeSet<NodeId>],
    answers: &BTreeMap<NodeId, Answer>,
    let_go: &BTreeSet<NodeId>,
) -> Judgement {
    let known = |voters: &BTreeSet<NodeId>| {
        let voters = voters.iter().map(|id| Voter {
            id: *id,
            leads: *id == leader,
            answer: answers.get(id).copied(),
            let_go: let_go.contains(id),
        });
        voters.collect::<Vec<Voter>>()
    };
    if configs
        .iter()
        .all(|voters| own.is_some_and(|own| clears(own, &known(voters))))
    {
        return Judgement::Cleared;
    }
    waits_for(own, &known(&configs.iter().flatten().copied().collect()))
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

    const NOBODY: BTreeSet<NodeId> = BTreeSet::new();

    /// Node 1 leads three voters with WAL to 100 on timeline 2.
    fn judged(node2: Answer, node3: Answer) -> Judgement {
        let answers = BTreeMap::from([(2, node2), (3, node3)]);
        let three = [[1, 2, 3].into()];
        judge(1, Some(at(2, 100)), &three, &answers, &NOBODY)
    }

    fn waiting(ahead: &[NodeId], to_hear: bool) -> Judgement {
        let ahead = ahead.to_vec();
        Judgement::Waiting { ahead, to_hear }
    }

    #[test]
    fn one_covered_voter_of_three_clears_the_leader() {
        let gave_up = Answer::GaveUp(at(2, 100));
        let gone = Answer::Gone(Some(at(2, 100)));
        for covered in [settled(2, 100), Answer::Settled(None), gave_up, gone] {
            assert_eq!(judged(covered, Answer::Silent), Judgement::Cleared);
        }
    }

    /// Node 2 was cloning a leader that is lost. It may have confirmed a write
    /// this one lacks, and has nothing to lead with itself.
    #[test]
    fn wal_that_was_given_up_is_waited_for_and_not_handed_over_to() {
        for gave_up in [
            Answer::GaveUp(at(2, 101)),
            Answer::Gone(Some(at(2, 101))),
            Answer::Gone(None),
        ] {
            assert_eq!(judged(gave_up, Answer::Silent), waiting(&[], false));
            assert_eq!(judged(gave_up, settled(3, 0)), waiting(&[3], false));
        }
    }

    /// Whoever has yet to answer may have what the others gave up, and so may a
    /// directory whose server has yet to start.
    #[test]
    fn a_leader_opens_once_every_voter_has_said_that_it_has_no_more() {
        let gone = Answer::Gone(None);
        let less = settled(2, 99);
        assert_eq!(judged(gone, Answer::Gone(Some(at(2, 101)))), CLEARED);
        for short in [
            Answer::Silent,
            Answer::NotYet(Unsettled::NoServer),
            Answer::GaveUp(at(2, 101)),
            settled(2, 101),
        ] {
            assert_ne!(judged(gone, short), CLEARED, "{short:?}");
            // Node 4 is lost for good, and took one of two copies along: node 3
            // may have the other, whatever the majority of nodes 1 and 2 has.
            for node2 in [gone, less] {
                let answers = [(2, node2), (3, short), (4, Answer::Silent)].into();
                let own = Some(at(2, 100));
                let judged = judge(1, own, &[[1, 2, 3, 4].into()], &answers, &[4].into());
                assert_ne!(judged, CLEARED, "{node2:?} {short:?}");
            }
        }
        let answers = [(2, gone), (3, less), (4, Answer::Silent)].into();
        for (let_go, cleared) in [(NOBODY, false), ([4].into(), true)] {
            let own = Some(at(2, 100));
            let judged = judge(1, own, &[[1, 2, 3, 4].into()], &answers, &let_go);
            assert_eq!(judged == CLEARED, cleared, "{let_go:?} let go of");
        }
    }

    const CLEARED: Judgement = Judgement::Cleared;

    /// Elected with its own directory given up, it leaves to whoever has most,
    /// and is not handed the leadership back.
    #[test]
    fn a_leader_with_nothing_to_lead_with_hands_over() {
        let configs = [[1, 2, 3].into()];
        let judged = |answers: [Answer; 2]| {
            let answers = (2..).zip(answers).collect();
            judge(1, None, &configs, &answers, &NOBODY)
        };
        for (answers, ahead) in [
            ([settled(2, 7), Answer::Silent], vec![2]),
            ([settled(2, 7), settled(2, 8)], vec![3, 2]),
            ([Answer::GaveUp(at(2, 9)), settled(2, 8)], vec![3]),
            ([Answer::GaveUp(at(2, 9)), Answer::Settled(None)], vec![]),
            ([Answer::Gone(None), settled(2, 0)], vec![3]),
            ([Answer::Gone(None), Answer::Gone(None)], vec![]),
        ] {
            assert_eq!(judged(answers), waiting(&ahead, false));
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
            assert_eq!(judged(settled(2, 101), node3), waiting(&[2], to_hear));
        }
    }

    #[test]
    fn whoever_holds_the_most_comes_first() {
        let judged = judged(settled(2, 101), settled(3, 5));
        assert_eq!(judged, waiting(&[3, 2], false));
    }

    #[test]
    fn silence_clears_nobody_but_a_sole_voter() {
        assert_eq!(judged(Answer::Silent, Answer::Silent), waiting(&[], false));
        assert_eq!(
            judge(1, Some(at(1, 0)), &[[1].into()], &BTreeMap::new(), &NOBODY),
            Judgement::Cleared
        );
    }

    #[test]
    fn a_membership_change_needs_a_majority_of_both_sets() {
        let configs = [[1, 2, 3].into(), [1, 4, 5].into()];
        let judged = |heard: &[NodeId]| {
            let answers = heard.iter().map(|id| (*id, settled(2, 1))).collect();
            judge(1, Some(at(2, 100)), &configs, &answers, &NOBODY)
        };
        assert_ne!(judged(&[2, 3]), Judgement::Cleared);
        assert_eq!(judged(&[2, 5]), Judgement::Cleared);
    }

    #[test]
    fn an_answer_is_for_one_term() {
        let settled = Answer::Settled(None);
        let mut following = Following {
            settled: Some((4, settled)),
            unsettled: Unsettled::Replaying,
            ..Following::default()
        };
        let ask = |term, cleared| AskSettled { term, cleared };
        let not_yet = Answer::NotYet(Unsettled::Replaying);
        assert_eq!(following.answer(ask(3, true)), not_yet);
        assert_eq!(following.answer(ask(5, false)), not_yet);
        assert_eq!(following.answer(ask(4, false)), settled);
        assert_eq!(following.cleared, 3);
        // An older leader's late question takes nothing back.
        assert_eq!(following.answer(ask(2, true)), not_yet);
        assert_eq!(following.cleared, 3);
    }

    proptest! {
        /// Leadership moves only to a node with more WAL than the one before,
        /// whichever of them it is, and where theirs ends is settled, so it
        /// passes each node once.
        #[test]
        fn a_hand_over_always_goes_up(
            ends in proptest::collection::vec((1u32..4, 0u64..50), 5),
            heard in proptest::collection::vec(any::<bool>(), 5),
            first in 0u64..5,
            whom in any::<proptest::sample::Index>(),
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
                let judged = judge(leader, own, &configs, &answers.collect(), &NOBODY);
                let Judgement::Waiting { ahead, .. } = judged else {
                    return Ok(());
                };
                if ahead.is_empty() {
                    return Ok(());
                }
                prop_assert!(ahead.iter().all(|next| ends[next] > ends[&leader]));
                leader = *whom.get(&ahead);
            }
            prop_assert!(false, "leadership went round");
        }
    }
}
