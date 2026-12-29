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
        steady_at: epoch() + any_uptime(),
        is_leader: kani::any(),
        handing_over,
        ended: kani::any(),
        promised_until: epoch() + any_uptime(),
        // Led since the clock began, if at all: a lease is valid at no moment at
        // which this one is not. What is about the hold-down sets its own.
        led: kani::any::<bool>().then(|| (0, epoch())),
        leader_lease: None,
        exposures: kani::any(),
        opened: kani::any(),
    }
}

fn any_led() -> Option<(u64, Instant)> {
    kani::any::<bool>().then(|| (kani::any(), epoch() + any_uptime()))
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

/// Whether a lease, whatever else is true of it, is valid at `read` for a node
/// that has led its term since `since`.
pub(in crate::governor) fn led_since_is_valid(since: Duration, read: Duration) -> bool {
    let mut lease = any_lease(read);
    lease.led = Some((kani::any(), epoch() + since));
    lease.is_valid()
}

/// Whatever the lease was, and however late the renewal runs, it is valid
/// only for a leader, on a quorum ack, for one lease from that ack, and once the
/// node has led for one.
#[kani::proof]
#[kani::unwind(3)] // The standard library subtracts instants by recursion.
fn a_lease_ends_one_lease_after_its_quorum_ack() {
    let (acked, renewed, read) = (any_uptime(), any_uptime(), any_uptime());
    kani::assume(acked <= renewed && renewed <= read);
    let mut lease = any_lease(renewed);
    lease.led = any_led();
    let (leads, quorum): (bool, bool) = (kani::any(), kani::any());
    lease.renew(leads, quorum.then(|| epoch() + acked));
    lease.clock = at(read);

    let running = read - acked < DEFAULT_LEASE_DURATION;
    let given_up = lease.ended || lease.handing_over == HandingOver::Begun;
    let held_down = lease
        .led
        .is_some_and(|(_, since)| epoch() + read >= since + DEFAULT_LEASE_DURATION);
    let valid = lease.is_valid();
    assert!(valid == (leads && quorum && running && !given_up && held_down));
    assert!(lease.remaining() <= DEFAULT_LEASE_DURATION);
    assert!(!(leads && held_down) || valid != lease.remaining().is_zero());
    kani::cover!(valid, "some lease is valid");
}

/// Control: a lease measured from its renewal outlives its ack.
#[kani::proof]
#[kani::unwind(3)]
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

/// Whether no answer for `term` can be earlier than `asked`, when that was first
/// asked for, if it was: what is on record of the term is no earlier.
fn is_sound(lease: &LeaseState, term: u64, asked: Option<Duration>) -> bool {
    lease.led.is_none_or(|(led, since)| {
        led != term || asked.is_some_and(|asked| since >= epoch() + asked)
    })
}

/// However often it was asked before, and for whatever terms, a node has led a
/// term since no earlier than that was first asked for, and the lease holds down
/// for the newest. The step of an induction: any state that is sound stays so.
#[kani::proof]
#[kani::stub(spec_trace::record, untraced)]
fn a_term_is_led_from_when_that_was_first_seen() {
    let now = any_uptime();
    let mut lease = any_lease(now);
    lease.led = any_led();
    let (term, asks_for): (u64, u64) = (kani::any(), kani::any());
    let mut asked = kani::any::<bool>().then(any_uptime);
    kani::assume(asked.is_none_or(|asked| asked <= now) && is_sound(&lease, term, asked));
    let before = lease.led;

    let since = lease.leads_since(asks_for);
    if asks_for == term {
        let first = *asked.get_or_insert(now);
        assert!(since >= epoch() + first, "it began before it was seen");
    }
    assert!(is_sound(&lease, term, asked));
    let newest = before.map_or(asks_for, |(led, _)| led.max(asks_for));
    assert!(lease.led.is_some_and(|(led, _)| led == newest));
    // Asked again, it says the same, unless a later term was led since.
    lease.clock = at(any_uptime());
    assert!(newest != asks_for || lease.leads_since(asks_for) == since);
}

/// A hold-down is over exactly one lease after the node first led the term.
#[kani::proof]
#[kani::unwind(3)]
#[kani::stub(spec_trace::record, untraced)]
fn a_hold_down_lasts_one_lease() {
    let (seen, read) = (any_uptime(), any_uptime());
    kani::assume(seen <= read);
    let (mut lease, term) = (any_lease(seen), kani::any());
    lease.led = any_led();
    kani::assume(lease.led.is_none_or(|(led, _)| led < term));
    assert!(lease.hold_down_left(term) == DEFAULT_LEASE_DURATION);
    lease.clock = at(read);
    let ran = read - seen;
    assert!(lease.hold_down_left(term) == DEFAULT_LEASE_DURATION.saturating_sub(ran));
}
