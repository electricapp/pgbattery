//! One writer at a time: the deposed leader's lease against the winner's, which
//! begins with a hold-down (`AtMostOneLease` in `tla/lease_fencing.tla`).
//!
//! Assumed:
//! - every node's monotonic clock runs at the same rate. Their readings are
//!   unrelated, so one timeline stands for both: only differences are compared;
//! - the request behind a deposed leader's last quorum ack was sent before the
//!   winner won: a majority had voted by then, one of it is in every quorum, and
//!   a voter acknowledges no leader before the one it voted for. That is
//!   openraft's to keep.
//!
//! Nothing is assumed of how long a vote takes, or of how often a governor runs.
//!
//! The unwinding bounds are for the standard library, which subtracts instants
//! by recursion.

use super::*;
use crate::config::constants::QUORUM_TIMEOUT_MS;
use crate::governor::lease::proofs::{answered, led_since_is_valid, renewed_is_valid};
use pgbattery_core::proof_support::{any_uptime, epoch};

/// Whether a leader, its request for its last quorum ack sent at `sent` and
/// its governor last run at `looked`, still holds a lease at `now`. That run
/// may have been suspended between reading the clock and the ack's age.
fn deposed_leader_holds(sent: Duration, looked: Duration, now: Duration) -> bool {
    let (voters, aged): (usize, _) = (kani::any(), any_uptime());
    kani::assume(voters >= 2 && looked <= aged && aged <= now);
    let acked_at = Governor::quorum_acked_at(epoch() + looked, voters, Some(aged - sent));
    renewed_is_valid(acked_at, aged, now)
}

/// While the deposed leader holds a lease, the winner has none, whatever the
/// times: contract L1.
#[kani::proof]
#[kani::unwind(3)]
fn no_two_nodes_hold_authority_at_once() {
    let (sent, looked, now) = (any_uptime(), any_uptime(), any_uptime());
    let (won, seen) = (any_uptime(), any_uptime());
    kani::assume(sent <= looked && looked <= now && sent <= won);
    // The winner sees that it leads once it has won.
    kani::assume(won <= seen && seen <= now);
    let deposed = deposed_leader_holds(sent, looked, now);
    let winner = led_since_is_valid(seen, now);
    assert!(!(deposed && winner));
    kani::cover!(deposed, "the deposed leader still writes");
    kani::cover!(winner, "the winner opens");
}

/// Nor does what a deposed leader last told a follower: by the time a winner
/// opens, no gateway relays reads to the leader before it (contract L4).
#[kani::proof]
#[kani::unwind(3)]
fn no_promise_outlives_the_hold_down() {
    let (sent, asked, now) = (any_uptime(), any_uptime(), any_uptime());
    let (won, seen) = (any_uptime(), any_uptime());
    kani::assume(sent <= asked && asked <= now && sent <= won);
    kani::assume(won <= seen && seen <= now);
    let (_, left) = answered(sent, asked);
    let promised = now < asked + left;
    assert!(!(promised && led_since_is_valid(seen, now)));
    kani::cover!(promised, "a follower still relays");
}

/// Control, and the defect `lease_fencing.inv-hold-down-from-campaign.cfg` has
/// TLC find: the votes may take as long as the hold-down does.
#[kani::proof]
#[kani::unwind(3)]
#[kani::should_panic]
fn must_fail_the_hold_down_runs_from_the_campaign() {
    let (sent, looked, now) = (any_uptime(), any_uptime(), any_uptime());
    let (campaigned, won) = (any_uptime(), any_uptime());
    kani::assume(sent <= looked && looked <= now && sent <= won);
    kani::assume(campaigned <= won && won <= now);
    let deposed = deposed_leader_holds(sent, looked, now);
    let winner = led_since_is_valid(campaigned, now);
    assert!(!(deposed && winner), "two nodes hold authority");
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
