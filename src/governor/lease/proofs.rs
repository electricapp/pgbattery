//! How long a lease lasts, and what a follower may make of it.

use super::*;
use pgbattery_core::proof_support::{any_uptime, epoch};

/// A clock stopped at one reading.
struct StillClock(Instant);

impl Clock for StillClock {
    fn now(&self) -> Instant {
        self.0
    }
}

/// Any lease its fields allow, read at `now`.
fn any_lease(now: Duration) -> LeaseState {
    let handing_over = match kani::any() {
        None => HandingOver::No,
        Some(true) => HandingOver::Announced,
        Some(false) => HandingOver::Begun,
    };
    LeaseState {
        clock: at(now),
        expires_at: epoch() + any_uptime(),
        duration: DEFAULT_LEASE_DURATION,
        held_since: epoch() + any_uptime(),
        is_leader: kani::any(),
        handing_over,
        ended: kani::any(),
        promised_until: epoch() + any_uptime(),
        failover_anchor: None,
        leader_lease: None,
        exposures: kani::any(),
        opened: kani::any(),
    }
}

fn at(now: Duration) -> Arc<dyn Clock> {
    Arc::new(StillClock(epoch() + now))
}

/// Whether a leader's lease, whatever it was before and renewed at `renewed`
/// on an ack asked for at `acked_at`, is valid at `read`.
pub(in crate::governor) fn renewed_is_valid(
    acked_at: Option<Instant>,
    renewed: Duration,
    read: Duration,
) -> bool {
    let mut lease = any_lease(renewed);
    lease.renew(true, acked_at);
    lease.clock = at(read);
    lease.is_valid()
}

/// Whatever the lease was, and however late the renewal runs, it is valid
/// only for a leader, on a quorum ack, for one lease from that ack.
#[kani::proof]
#[kani::unwind(3)] // The standard library subtracts instants by recursion.
fn a_lease_ends_one_lease_after_its_quorum_ack() {
    let (acked, renewed, read) = (any_uptime(), any_uptime(), any_uptime());
    kani::assume(acked <= renewed && renewed <= read);
    let mut lease = any_lease(renewed);
    let (leads, quorum): (bool, bool) = (kani::any(), kani::any());
    lease.renew(leads, quorum.then(|| epoch() + acked));
    lease.clock = at(read);

    let running = read - acked < DEFAULT_LEASE_DURATION;
    let given_up = lease.ended || lease.handing_over == HandingOver::Begun;
    let valid = lease.is_valid();
    assert!(valid == (leads && quorum && running && !given_up));
    assert!(lease.remaining() <= DEFAULT_LEASE_DURATION);
    assert!(!leads || valid != lease.remaining().is_zero());
    kani::cover!(valid, "some lease is valid");
}

/// Control: a lease measured from its renewal outlives its ack.
#[kani::proof]
#[kani::should_panic]
fn must_fail_a_lease_runs_from_its_renewal() {
    let (acked, renewed, read) = (any_uptime(), any_uptime(), any_uptime());
    kani::assume(acked <= renewed && renewed <= read);
    let valid = renewed_is_valid(Some(epoch() + renewed), renewed, read);
    assert!(
        !valid || read - acked < DEFAULT_LEASE_DURATION,
        "the lease outlived its ack"
    );
}

/// A leader, renewed on an ack asked for at `acked`, that has answered a
/// follower at `answered`, and what it said.
pub(in crate::governor) fn answered(acked: Duration, answered: Duration) -> (LeaseState, Duration) {
    let mut leader = any_lease(answered);
    leader.renew(kani::any(), kani::any::<bool>().then(|| epoch() + acked));
    let told = leader.promise();
    // It travels in whole milliseconds, rounded down.
    let millis = kani::any_where(|millis| Duration::from_millis(*millis) <= told);
    (leader, Duration::from_millis(millis))
}

/// Whether a follower that was told `left`, and counts it from `counted_from`,
/// relays at `read`.
fn relays(counted_from: Duration, left: Duration, read: Duration) -> bool {
    let mut follower = any_lease(read);
    follower.is_leader = false;
    follower.show_leader_lease(1, epoch() + counted_from + left);
    follower.relays()
}

/// A follower relays only while its leader keeps what it promised: no session
/// there is ended by then, its lease still runs, and all that is readable there
/// is on the standbys that commits wait for.
#[kani::proof]
#[kani::unwind(3)]
fn a_follower_relays_only_on_a_promise_that_is_kept() {
    let (acked, asked, at, read) = (any_uptime(), any_uptime(), any_uptime(), any_uptime());
    kani::assume(acked <= at && asked <= at && at <= read);
    let (leader, left) = answered(acked, at);
    if relays(asked, left, read) {
        assert!(epoch() + read < leader.promised_until);
        assert!(epoch() + read < leader.expires_at);
        assert!(read < acked + LONGEST_PROMISE);
        assert!(leader.shows_only_held_commits() && leader.handing_over == HandingOver::No);
        kani::cover!(true, "some follower relays");
    }
}

/// Control, and `read_lease.inv-evidence-from-arrival.cfg`: an answer counted
/// from when it came, rather than from when it was asked for.
#[kani::proof]
#[kani::unwind(3)]
#[kani::should_panic]
fn must_fail_an_answer_counts_from_its_arrival() {
    let (acked, at, arrived, read) = (any_uptime(), any_uptime(), any_uptime(), any_uptime());
    kani::assume(acked <= at && at <= arrived && arrived <= read);
    let (leader, left) = answered(acked, at);
    assert!(
        !relays(arrived, left, read) || epoch() + read < leader.promised_until,
        "a follower relayed past the promise"
    );
}

/// The trace decides nothing, and what it hands on to cannot be compiled here.
fn untraced(_: SpecEvent) {}

/// A promotion always measures from an anchor: the one stamped, or now, which
/// holds it a whole lease.
#[kani::proof]
#[kani::stub(spec_trace::record, untraced)]
fn a_promotion_without_an_anchor_starts_one_now() {
    let now = any_uptime();
    let mut lease = any_lease(now);
    let stamped = kani::any::<bool>().then(|| epoch() + any_uptime());
    lease.failover_anchor = stamped;
    assert!(lease.promotion_anchor() == stamped.unwrap_or(epoch() + now));
    assert!(lease.failover_anchor().is_some());
}

/// Only the anchor that was measured is spent: one stamped since belongs to a
/// later term.
#[kani::proof]
#[kani::stub(spec_trace::record, untraced)]
fn a_later_anchor_survives_an_earlier_ones_spending() {
    let mut lease = any_lease(Duration::ZERO);
    let (seen, stamped) = (any_uptime(), any_uptime());
    lease.failover_anchor = Some(epoch() + stamped);
    lease.spend_failover_anchor(Some(epoch() + seen));
    assert!(lease.failover_anchor().is_none() == (seen == stamped));
}
