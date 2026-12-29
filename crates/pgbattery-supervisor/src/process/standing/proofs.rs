//! What two WAL histories have in common, held against every byte of both.
//!
//! Assumed: a timeline is begun once, by the promotion that claimed it, so two
//! nodes that have it came to it the same way; and one primary writes it, so a
//! byte both have on it is the same byte.
//!
//! Histories of symbolic length are past the time limit, so each length is tried
//! in turn, and so are numbers of full width. These functions only ever compare
//! two of them, so what holds of every order of the few there are here, which
//! 256 values are enough for, holds of any.

use super::*;
use std::mem::ManuallyDrop;

/// The most timelines a history here has.
const LONGEST: usize = 3;

fn any_lsn() -> u64 {
    kani::any::<u8>().into()
}

/// A way that a node can have come by its WAL: where it left each earlier
/// timeline, oldest first, and where it ends, in the last of `len` entries.
struct Way {
    ends: [WalEnd; LONGEST],
    len: usize,
}

impl Way {
    /// It begins on timeline 1, and runs on from where it last turned away. It
    /// may say that it left a timeline further on than it ever came on it.
    fn any(len: usize) -> Self {
        let ends: [WalEnd; LONGEST] = std::array::from_fn(|_| WalEnd {
            timeline: kani::any::<u8>().into(),
            lsn: any_lsn(),
        });
        kani::assume(ends[0].timeline == 1);
        for at in 1..len {
            kani::assume(ends[at].timeline > ends[at - 1].timeline);
        }
        kani::assume(len == 1 || ends[len - 1].lsn >= ends[len - 2].lsn);
        Self { ends, len }
    }

    fn end(&self) -> WalEnd {
        self.ends[self.len - 1]
    }

    /// Never dropped: that would be most of what the solver does.
    fn history(&self) -> ManuallyDrop<WalHistory> {
        let left = self.ends[..self.len - 1].to_vec();
        let end = self.end();
        ManuallyDrop::new(WalHistory { left, end })
    }

    /// The timeline of the byte at `lsn`, `None` past the end: the oldest that
    /// this did not leave before it, nor any later one.
    fn wrote(&self, lsn: u64) -> Option<u32> {
        let mut on = None;
        for at in (0..self.len).rev() {
            if self.ends[at].lsn <= lsn {
                break;
            }
            on = Some(self.ends[at].timeline);
        }
        on
    }

    /// Where this left the timeline before `timeline` for it.
    fn began(&self, timeline: u32) -> u64 {
        let mut began = 0;
        for at in 1..self.len {
            if self.ends[at].timeline == timeline {
                began = self.ends[at - 1].lsn;
            }
        }
        began
    }
}

/// Two ways there can be in one cluster: both came to every timeline they share
/// by the same one.
fn any_two(our_len: usize, leaders_len: usize) -> (Way, Way) {
    let (ours, leaders) = (Way::any(our_len), Way::any(leaders_len));
    for at in 1..ours.len {
        for there in 1..leaders.len {
            if ours.ends[at].timeline == leaders.ends[there].timeline {
                kani::assume(at == there);
                for before in 0..at {
                    kani::assume(ours.ends[before] == leaders.ends[before]);
                }
            }
        }
    }
    (ours, leaders)
}

/// Call `check` with any two ways of each length.
fn every_two(check: impl Fn(&Way, &Way)) {
    for our_len in 1..=LONGEST {
        for leaders_len in 1..=LONGEST {
            let (ours, leaders) = any_two(our_len, leaders_len);
            check(&ours, &leaders);
        }
    }
}

/// [`WalHistory::until`] as a loop from the newest end. The proofs below use it
/// in place of that one's iterators, which are past the time limit.
fn until(history: &WalHistory, timeline: u32) -> Option<WalEnd> {
    let WalEnd { timeline: on, lsn } = history.end;
    let (mut found, mut lsn) = (on == timeline, lsn);
    for left in history.left.iter().rev() {
        if !found {
            found = left.timeline == timeline;
            lsn = lsn.min(left.lsn);
        }
    }
    found.then_some(WalEnd { timeline, lsn })
}

/// The two are the same.
#[kani::proof]
#[kani::unwind(5)]
fn a_history_leaves_a_timeline_where_the_loop_says() {
    for len in 1..=LONGEST {
        let (history, timeline) = (Way::any(len).history(), kani::any::<u8>().into());
        assert!(history.until(timeline) == until(&history, timeline));
    }
}

/// Where the leader's history leaves this one, which is its end for a node that
/// is on it.
fn fork(ours: &Way, leaders: &Way) -> WalEnd {
    match WalStanding::of(&ours.history(), &leaders.history()) {
        WalStanding::On(timeline) => {
            assert!(timeline == leaders.end().timeline);
            ours.end()
        }
        WalStanding::Past(Divergence { held, fork }) => {
            assert!(held == ours.end() && fork != held);
            fork
        }
        _ => panic!("two histories that begin on timeline 1 have a fork"),
    }
}

/// A node is on the leader's history only when the leader has every byte of its
/// WAL. Else the fork is the first byte it does not have.
#[kani::proof]
#[kani::unwind(5)]
#[kani::stub(WalHistory::until, until)]
fn the_fork_is_the_first_byte_the_leader_lacks() {
    every_two(|ours, leaders| {
        let fork = fork(ours, leaders);
        let lsn = any_lsn();
        let (here, there) = (ours.wrote(lsn), leaders.wrote(lsn));
        if lsn < fork.lsn {
            assert!(here.is_some() && here == there);
        } else if lsn == fork.lsn {
            assert!(here.is_none() || here != there);
        }
        kani::cover!(here.is_some() && lsn >= fork.lsn, "some WAL is past it");
    });
}

/// The discard gate looks up the timeline that the fork names. Nothing past it
/// is on an older one, unless the leader turned away before it came on that.
#[kani::proof]
#[kani::unwind(5)]
#[kani::stub(WalHistory::until, until)]
fn the_fork_names_the_oldest_timeline_past_it() {
    every_two(|ours, leaders| {
        let fork = fork(ours, leaders);
        let lsn = any_lsn();
        let here = ours.wrote(lsn);
        let came_on_it = fork.lsn >= ours.began(fork.timeline);
        if came_on_it && lsn >= fork.lsn {
            assert!(here.is_none_or(|timeline| timeline >= fork.timeline));
        }
    });
}

/// Control: such a leader names a timeline that began after the fork. The WAL in
/// between is on an older one, which nothing looks up.
#[kani::proof]
#[kani::unwind(5)]
#[kani::should_panic]
#[kani::stub(WalHistory::until, until)]
fn must_fail_the_leader_came_on_the_timeline_it_left() {
    let (ours, leaders) = any_two(2, 3);
    let fork = fork(&ours, &leaders);
    let here = ours.wrote(fork.lsn);
    assert!(
        here.is_none_or(|timeline| timeline >= fork.timeline),
        "WAL past the fork is on an older timeline"
    );
}

/// Control: a node that ends before the leader does can still hold WAL which
/// that one never had.
#[kani::proof]
#[kani::unwind(5)]
#[kani::should_panic]
fn must_fail_a_node_behind_the_leader_is_on_its_history() {
    let (ours, leaders) = any_two(1, 2);
    let standing = WalStanding::of(&ours.history(), &leaders.history());
    assert!(
        ours.end().lsn > leaders.end().lsn || matches!(standing, WalStanding::On(_)),
        "WAL the leader never had"
    );
}

/// A crashed primary is cloned exactly when the leader has a byte on that one's
/// last timeline which it lost, wherever its own writes since then end.
#[kani::proof]
#[kani::unwind(5)]
#[kani::stub(WalHistory::until, until)]
fn a_crashed_primary_is_cloned_exactly_when_it_lost_wal() {
    every_two(|ours, leaders| {
        let end = ours.end();
        let recovered = kani::any::<bool>().then(|| WalEnd {
            timeline: end.timeline,
            lsn: any_lsn(),
        });
        let had = recovered.unwrap_or(end);
        kani::assume(ours.began(end.timeline) <= had.lsn && had.lsn <= end.lsn);
        let standing =
            WalStanding::of_crashed_primary(&ours.history(), recovered, &leaders.history());
        let lost = leaders.wrote(had.lsn) == Some(end.timeline);
        assert!((standing == WalStanding::Short) == lost);
        kani::cover!(lost && recovered.is_some(), "it wrote over what it lost");
    });
}

/// The WAL before a position is on the timeline that names its file.
#[kani::proof]
#[kani::unwind(5)]
fn the_wal_before_a_position_is_on_one_timeline() {
    for len in 1..=LONGEST {
        let way = Way::any(len);
        let lsn = any_lsn();
        if 0 < lsn && lsn <= way.end().lsn {
            assert!(Some(way.history().timeline_before(lsn)) == way.wrote(lsn - 1));
        }
    }
}
