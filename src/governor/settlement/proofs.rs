//! What a leader holds once its primary may open (contract L3,
//! `tla/clearance.tla`).
//!
//! Assumed, because the leader cannot see it:
//! - a voter names no less than it confirmed, be it where its WAL ends or what
//!   it gave up, or says that it cannot tell. One that lost its disk and says
//!   it holds nothing breaks this;
//! - timeline claims make a later timeline hold every write acknowledged on an
//!   earlier one, which is what orders a write among WAL ends;
//! - Raft gives at least one voter set, and none that is empty.

use super::*;
use crate::governor::reconciler::replication::required_sync_standbys;

fn any_wal_end() -> WalEnd {
    WalEnd {
        timeline: kani::any(),
        lsn: kani::any(),
    }
}

/// What the leader has of a voter: any answer, or none yet.
fn any_answer() -> Option<Answer> {
    match kani::any_where(|kind: &u8| *kind < 8) {
        0 => Some(Answer::Settled(Some(any_wal_end()))),
        1 => Some(Answer::Settled(None)),
        2 => Some(Answer::GaveUp(any_wal_end())),
        3 => Some(Answer::Gone(Some(any_wal_end()))),
        4 => Some(Answer::Gone(None)),
        5 => Some(Answer::NotYet(Unsettled::Replaying)),
        6 => Some(Answer::Silent),
        _ => None,
    }
}

/// Voters 1 to `N`, of which 1 leads and is not asked. An operator may have let
/// go of any of the others.
fn any_voters<const N: usize>() -> [Voter; N] {
    std::array::from_fn(|at| Voter {
        id: at as NodeId + 1,
        leads: at == 0,
        answer: if at == 0 { None } else { any_answer() },
        let_go: at > 0 && kani::any(),
    })
}

/// Whether `voter` can say what it does having confirmed `write`.
fn may_have_confirmed(voter: &Voter, write: WalEnd) -> bool {
    match voter.answer {
        Some(Answer::Settled(end)) => end >= Some(write),
        Some(Answer::GaveUp(end) | Answer::Gone(Some(end))) => end >= write,
        Some(Answer::Gone(None) | Answer::NotYet(_) | Answer::Silent) | None => true,
    }
}

/// `covers` is the order of WAL ends, which is total: of two nodes one covers
/// the other, and both do only when they are level. So no two can each find
/// the other ahead.
#[kani::proof]
fn covering_is_the_order_of_wal_ends() {
    let (a, b) = (any_wal_end(), any_wal_end());
    assert!(covers(a, Some(b)) == (a >= b));
    assert!(covers(a, Some(b)) || covers(b, Some(a)));
    assert!(!(covers(a, Some(b)) && covers(b, Some(a))) || a == b);
    assert!(covers(a, None));
}

/// What became of a write that `holders` of `N` voters confirmed, once a leader
/// is cleared: whether that leader has it, and whether a voter that had it still
/// may.
fn cleared_over_a_write<const N: usize>(holders: usize) -> (bool, bool) {
    let (own, write) = (any_wal_end(), any_wal_end());
    let voters = any_voters::<N>();
    let confirmed: [bool; N] = kani::any();
    kani::assume(confirmed.iter().filter(|had| **had).count() == holders);
    kani::assume(!confirmed[0] || own >= write);
    let mut still_there = confirmed[0];
    for at in 1..N {
        if confirmed[at] {
            kani::assume(may_have_confirmed(&voters[at], write));
            let gave_it_up = matches!(voters[at].answer, Some(Answer::Gone(_)));
            still_there |= !gave_it_up && !voters[at].let_go;
        }
    }
    kani::assume(clears(own, &voters));
    kani::cover!(!confirmed[0], "a leader that did not confirm it is cleared");
    (own >= write, still_there)
}

/// The leader and the standbys it waits for: `ceil(N / 2)` nodes, which is not
/// a majority of an even number and still meets every one.
const fn acknowledged_by(voters: usize) -> usize {
    1 + required_sync_standbys(voters - 1)
}

/// No cleared leader opens without a write that a voter may still have.
#[kani::proof]
#[kani::unwind(5)]
fn no_leader_of_three_opens_without_a_write_there_is() {
    let (held, still_there) = cleared_over_a_write::<3>(acknowledged_by(3));
    assert!(held || !still_there);
}

#[kani::proof]
#[kani::unwind(6)]
fn no_leader_of_four_opens_without_a_write_there_is() {
    let (held, still_there) = cleared_over_a_write::<4>(acknowledged_by(4));
    assert!(held || !still_there);
}

#[kani::proof]
#[kani::unwind(7)]
fn no_leader_of_five_opens_without_a_write_there_is() {
    let (held, still_there) = cleared_over_a_write::<5>(acknowledged_by(5));
    assert!(held || !still_there);
}

/// Control: a write that one node fewer holds can be missing.
#[kani::proof]
#[kani::unwind(5)]
#[kani::should_panic]
fn must_fail_one_confirmation_fewer_is_enough() {
    let (held, still_there) = cleared_over_a_write::<3>(acknowledged_by(3) - 1);
    assert!(
        held || !still_there,
        "a cleared leader lacks a write a voter has"
    );
}

/// Control: what every node that had it gave up, or an operator let go of, is
/// lost, and the leader opens all the same.
#[kani::proof]
#[kani::unwind(5)]
#[kani::should_panic]
fn must_fail_a_leader_opens_with_every_write() {
    let (held, _) = cleared_over_a_write::<3>(acknowledged_by(3));
    assert!(held, "a cleared leader lacks an acknowledged write");
}

/// Its own WAL only grows, and that takes no clearance back.
#[kani::proof]
#[kani::unwind(7)]
fn more_wal_takes_no_clearance_back() {
    let (own, more) = (any_wal_end(), any_wal_end());
    let voters = any_voters::<5>();
    kani::assume(more >= own && clears(own, &voters));
    assert!(clears(more, &voters));
}

/// Leadership is handed only to a voter whose directory holds strictly more WAL
/// than the leader: it goes up, so it cannot go round. Once a majority has
/// settled there is one, or the leader opens, unless it has no WAL itself.
#[kani::proof]
#[kani::unwind(7)]
fn a_hand_over_goes_up_and_there_is_one() {
    let own = kani::any::<bool>().then(any_wal_end);
    let voters = any_voters::<5>();
    let (mut settled, mut one_has_more) = (1, false);
    for voter in &voters[1..] {
        let holds = match voter.answer {
            Some(Answer::Settled(end)) => {
                settled += 1;
                end
            }
            _ => None,
        };
        assert!(voter.holds_more(own) == holds.filter(|end| Some(*end) > own));
        one_has_more |= voter.holds_more(own).is_some();
    }
    let opens = own.is_none_or(|own| clears(own, &voters));
    assert!(opens || one_has_more || 2 * settled <= voters.len());
    kani::cover!(!opens && one_has_more, "it hands over");
}

/// A voter answers for the term it is asked about or not at all, and what it
/// has heard of clearances never goes back.
#[kani::proof]
fn an_answer_is_for_the_term_that_asks() {
    let term = kani::any();
    let answer = Answer::Settled(kani::any::<bool>().then(any_wal_end));
    let mut following = Following {
        settled: kani::any::<bool>().then_some((term, answer)),
        unsettled: Unsettled::Attached,
        cleared: kani::any(),
    };
    let ask = AskSettled {
        term: kani::any(),
        cleared: kani::any(),
    };
    let (settled, before) = (following.settled, following.cleared);
    let said = following.answer(ask);
    let expected = match settled {
        Some((term, answer)) if term == ask.term => answer,
        _ => Answer::NotYet(Unsettled::Attached),
    };
    assert!(said == expected);
    assert!(following.cleared >= before);
    assert!(following.cleared == before || (ask.cleared && following.cleared == ask.term));
}
