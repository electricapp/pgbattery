//! One writer at a time: the deposed leader's lease against the winner's
//! promotion hold-down (`AtMostOneWriteAuthority` in `tla/lease_fencing.tla`).
//!
//! Assumed:
//! - every node's monotonic clock runs at the same rate. Their readings are
//!   unrelated, so one timeline stands for both: only differences are compared;
//! - a leader's governor looks at its quorum every [`METRICS_TICK`];
//! - the request behind a deposed leader's last quorum ack was sent no later
//!   than [`VOTE_DELAY`] after the winner's term began, since a majority has
//!   voted by then and one of it is in every quorum;
//! - one node leads a term (`OneLeaderPerTerm`), which is openraft's to keep.
//!
//! The unwinding bounds are for the standard library, which subtracts instants
//! by recursion.

use super::*;
use crate::config::constants::QUORUM_TIMEOUT_MS;
use crate::governor::DEFAULT_LEASE_DURATION as LEASE;
use crate::governor::lease::proofs::{answered, renewed_is_valid};
use crate::governor::reconciler::follow::promotion_lease_holddown;
use pgbattery_core::proof_support::{any_uptime, epoch};

/// What the hold-down leaves for a vote to reach its majority, once the
/// deposed leader's quorum timeout and its governor's tick are taken off.
const VOTE_DELAY: Duration = LEASE
    .saturating_sub(Duration::from_millis(QUORUM_TIMEOUT_MS))
    .saturating_sub(METRICS_TICK);

/// Whether a leader, its request for its last quorum ack sent at `sent` and
/// its governor last run at `looked`, still holds a lease at `now`. That run
/// may have been suspended between reading the clock and the ack's age.
fn deposed_leader_holds(sent: Duration, looked: Duration, now: Duration) -> bool {
    let (voters, aged): (usize, _) = (kani::any(), any_uptime());
    kani::assume(voters >= 2 && looked <= aged && aged <= now);
    let acked_at = Governor::quorum_acked_at(epoch() + looked, voters, Some(aged - sent));
    renewed_is_valid(acked_at, aged, now)
}

fn hold_down_is_over(anchor: Duration, now: Duration) -> bool {
    promotion_lease_holddown(Some(epoch() + anchor), epoch() + now, LEASE).is_none()
}

/// While the deposed leader may write, the winner may not, whatever the
/// times: contract L1.
#[kani::proof]
#[kani::unwind(3)]
fn no_two_nodes_hold_authority_at_once() {
    let (sent, looked, now) = (any_uptime(), any_uptime(), any_uptime());
    let (term_began, anchored) = (any_uptime(), any_uptime());
    // Bounded vote, then a governor that keeps looking.
    kani::assume(sent <= term_began + VOTE_DELAY);
    kani::assume(sent <= looked && looked <= now && now - looked <= METRICS_TICK);
    // The winner stamps once it sees its term, which is after it began.
    kani::assume(term_began <= anchored && anchored <= now);
    let deposed = deposed_leader_holds(sent, looked, now);
    let winner = hold_down_is_over(anchored, now);
    assert!(!(deposed && winner));
    kani::cover!(deposed, "the deposed leader still writes");
    kani::cover!(winner, "the winner opens");
}

/// With no bound on the governor, a lease still never outlives the hold-down
/// of a term that began after its ack was asked for.
#[kani::proof]
#[kani::unwind(3)]
fn a_stalled_governor_extends_no_lease() {
    let (sent, looked, now, anchored) = (any_uptime(), any_uptime(), any_uptime(), any_uptime());
    kani::assume(sent <= looked && looked <= now && sent <= anchored && anchored <= now);
    assert!(!(deposed_leader_holds(sent, looked, now) && hold_down_is_over(anchored, now)));
}

/// Nor does what a deposed leader last told a follower: by the time a winner
/// opens, no gateway relays reads to the leader before it (contract L4).
#[kani::proof]
#[kani::unwind(3)]
fn no_promise_outlives_the_hold_down() {
    let (sent, asked, now) = (any_uptime(), any_uptime(), any_uptime());
    let (term_began, anchored) = (any_uptime(), any_uptime());
    kani::assume(sent <= term_began + VOTE_DELAY && sent <= asked && asked <= now);
    kani::assume(term_began <= anchored && anchored <= now);
    let (_, left) = answered(sent, asked);
    let promised = now < asked + left;
    assert!(!(promised && hold_down_is_over(anchored, now)));
    kani::cover!(promised, "a follower still relays");
}

/// Control, and the defect `lease_fencing.inv-anchor-not-restamped.cfg` has
/// TLC find: an anchor from before the winning term has already run out.
#[kani::proof]
#[kani::unwind(3)]
#[kani::should_panic]
fn must_fail_the_anchor_is_from_before_the_term() {
    let (sent, looked, now) = (any_uptime(), any_uptime(), any_uptime());
    let (term_began, anchored) = (any_uptime(), any_uptime());
    kani::assume(sent <= term_began + VOTE_DELAY);
    kani::assume(sent <= looked && looked <= now && now - looked <= METRICS_TICK);
    kani::assume(anchored <= term_began && term_began <= now);
    let deposed = deposed_leader_holds(sent, looked, now);
    let winner = hold_down_is_over(anchored, now);
    assert!(!(deposed && winner), "two nodes hold authority");
}

const SELF: NodeId = 1;

/// What a governor has done about its anchor so far. `term_seen` is when it
/// saw its current term begin, `None` until it has seen one do so.
struct Anchored {
    term: u64,
    leader: Option<NodeId>,
    anchor: Option<Duration>,
    term_seen: Option<Duration>,
    spent: bool,
}

impl Anchored {
    fn follows(&self) -> bool {
        self.leader.is_some_and(|leader| leader != SELF)
    }

    /// Whatever may write in a term it saw begin holds an anchor no older
    /// than the term, or has held it for a lease. Term 0 is every node's first,
    /// so none sees it begin.
    fn sound(&self) -> bool {
        if self.term == 0 {
            return self.term_seen.is_none();
        }
        match (self.follows() || self.spent, self.term_seen) {
            (false, Some(seen)) => self.anchor.is_some_and(|anchor| anchor >= seen),
            _ => true,
        }
    }

    fn any_sound(now: Duration) -> Self {
        let any = || {
            let past = any_uptime();
            kani::assume(past <= now);
            kani::any::<bool>().then_some(past)
        };
        let state = Self {
            term: kani::any(),
            leader: kani::any(),
            anchor: any(),
            term_seen: any(),
            spent: kani::any(),
        };
        kani::assume(state.sound());
        state
    }

    /// One pass of `process_metrics_update` at `now`.
    fn observe(&mut self, now: Duration) -> bool {
        let term = kani::any_where(|term| *term >= self.term);
        let leader: Option<NodeId> = kani::any();
        let leads = leader == Some(SELF);
        // One leader a term: a node that followed one leads only in a later.
        kani::assume(!(leads && self.follows() && term == self.term));
        match Governor::anchor_change(self.leader, self.term, term, leader, leads) {
            AnchorChange::Keep => {}
            AnchorChange::Stamp => self.anchor = Some(now),
            AnchorChange::Clear => self.anchor = None,
        }
        if term > self.term && self.term > 0 {
            self.term_seen = Some(now);
            self.spent = false;
        }
        (self.term, self.leader) = (term, leader);
        leads
    }
}

/// However many observations came before, a leader opens writes no sooner than
/// a lease after it saw its term begin. The step of an induction: any state
/// that is sound stays so.
#[kani::proof]
#[kani::unwind(3)]
fn a_leader_opens_no_sooner_than_a_lease_after_its_term_began() {
    let now = any_uptime();
    let mut state = Anchored::any_sound(now);
    let leads = state.observe(now);
    assert!(state.sound(), "the anchor lags the term");

    let opens_at = any_uptime();
    kani::assume(leads && opens_at >= now && !state.spent);
    let held = promotion_lease_holddown(
        state.anchor.map(|anchor| epoch() + anchor),
        epoch() + opens_at,
        LEASE,
    );
    if held.is_none()
        && let Some(seen) = state.term_seen
    {
        assert!(
            opens_at - seen >= LEASE,
            "writes opened inside the hold-down"
        );
        kani::cover!(true, "a leader opens");
    }
}

/// A leader's quorum is a fresh ack or itself, and nothing else.
#[kani::proof]
fn a_quorum_is_a_fresh_ack_or_a_sole_voter() {
    let (observed, voters): (_, usize) = (any_uptime(), kani::any());
    let age: Option<Duration> = kani::any::<bool>().then(any_uptime);
    let acked_at = Governor::quorum_acked_at(epoch() + observed, voters, age);
    let fresh = age.filter(|age| *age < Duration::from_millis(QUORUM_TIMEOUT_MS));
    if voters == 1 {
        assert!(acked_at == Some(epoch() + observed));
    } else {
        assert!(acked_at.is_some() == fresh.is_some());
        assert!(acked_at.is_none_or(|at| fresh.is_some_and(|age| at + age == epoch() + observed)));
    }
}
