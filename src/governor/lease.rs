//! Leader lease tracking for split-brain prevention.
//!
//! A leader's authority to accept writes is time-limited. This lease is
//! renewed with every successful Raft heartbeat/quorum acknowledgment.
//! If the lease expires, the node must stop accepting writes immediately.
//! It begins only once no leader before this one can have a lease
//! (`LeaseState::leads_since`), so that no two nodes ever hold one.
//!
//! # Clock injection
//!
//! `LeaseState` reads time via [`pgbattery_core::Clock`] rather than
//! `Instant::now()` directly. Production wires [`SystemClock`]; tests
//! can supply a manually-advanced clock so lease-expiry behavior can be
//! exercised without `thread::sleep`. The `dyn Clock::now()` call is
//! dominated by the underlying syscall it forwards to.

use parking_lot::RwLock;
use pgbattery_core::{Clock, SystemClock};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

use super::leader_lease::Shown;
use super::raft::FenceState;
use super::state_machine::NodeId;
use crate::observability::spec_trace::{self, SpecEvent};

#[cfg(kani)]
pub(super) mod proofs;

/// Default lease duration - conservative value
/// Leader must renew within this window or lose write authority
pub const DEFAULT_LEASE_DURATION: Duration = Duration::from_secs(2);

/// The most a follower is told of its leader's lease ([`LeaseState::fence_free`]).
pub const LONGEST_PROMISE: Duration =
    Duration::from_millis(crate::config::constants::QUORUM_TIMEOUT_MS);

/// How long a leader has its lease in one go, for it to be steady.
const STEADY: Duration = Duration::from_secs(10);

/// How often to check lease validity in background tasks
pub const LEASE_CHECK_INTERVAL: Duration = Duration::from_millis(100);

/// Leader lease state - shared between Governor, Gateway, and Supervisor
///
/// This is the source of truth for "can this node accept writes?"
/// - Governor updates it based on Raft leadership
/// - Gateway checks it before forwarding writes
/// - Supervisor uses it to fence `PostgreSQL`
pub struct LeaseState {
    /// Time source. Production: `Arc<SystemClock>`. Held as
    /// `Arc<dyn Clock>` so the struct stays non-generic (callers don't
    /// pay a type-parameter tax to thread the clock through every
    /// interface that holds `SharedLeaseState`).
    clock: Arc<dyn Clock>,

    /// When the current lease expires
    /// If `clock.now() > expires_at`, the node has NO write authority
    expires_at: Instant,

    /// How long each lease grant lasts
    duration: Duration,

    /// When the lease was last granted to a node that held none
    /// ([`Self::held_for`]).
    held_since: Instant,

    /// When it was last seen to have been held for [`STEADY`], or this node to
    /// begin to lead ([`Self::unsteady_for`]).
    steady_at: Instant,

    /// Is this node currently the Raft leader?
    /// Updated by Governor, used for metrics/logging
    is_leader: bool,

    /// How far this leader is in giving leadership away ([`HandOver`]).
    handing_over: HandingOver,

    /// This node shuts down, and holds no lease again ([`Self::end`]).
    ended: bool,

    /// When the last answer to a follower runs out ([`Self::promise`]).
    promised_until: Instant,

    /// The newest term this node has seen itself lead, and since when
    /// ([`Self::leads_since`]).
    led: Option<(u64, Instant)>,

    /// On a follower, what it can show of its leader's lease.
    leader_lease: Option<Shown>,

    /// How often this node's `PostgreSQL` may have come to show commits that
    /// no standby holds ([`Self::expose`]).
    exposures: u64,

    /// `exposures` when writes were last seen open, which takes standbys that
    /// hold everything readable here.
    opened: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandingOver {
    No,
    /// It promises followers nothing more, and leads on while an old promise
    /// runs.
    Announced,
    /// It renews no lease.
    Begun,
}

impl std::fmt::Debug for LeaseState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseState")
            .field("expires_at", &self.expires_at)
            .field("duration", &self.duration)
            .field("held_since", &self.held_since)
            .field("steady_at", &self.steady_at)
            .field("is_leader", &self.is_leader)
            .field("handing_over", &self.handing_over)
            .field("ended", &self.ended)
            .field("promised_until", &self.promised_until)
            .field("led", &self.led)
            .field("leader_lease", &self.leader_lease)
            .field("exposures", &self.exposures)
            .field("opened", &self.opened)
            .field("clock", &"<dyn Clock>")
            .finish()
    }
}

/// An instant already over at `now`.
fn just_past(now: Instant) -> Instant {
    now.checked_sub(Duration::from_nanos(1)).unwrap_or(now)
}

impl LeaseState {
    /// Create a new lease state with the system clock (expired by default).
    #[must_use]
    pub fn new() -> Self {
        Self::with_clock(Arc::new(SystemClock))
    }

    /// Create a lease state with a custom clock — useful for tests that
    /// need to drive lease expiry without `thread::sleep`.
    #[must_use]
    pub fn with_clock(clock: Arc<dyn Clock>) -> Self {
        let now = clock.now();
        let expires_at = now.checked_sub(Duration::from_secs(1)).unwrap_or(now);
        Self {
            clock,
            expires_at,
            duration: DEFAULT_LEASE_DURATION,
            held_since: now,
            steady_at: now,
            is_leader: false,
            handing_over: HandingOver::No,
            ended: false,
            promised_until: now,
            led: None,
            leader_lease: None,
            exposures: 1,
            opened: 0,
        }
    }

    /// Create with custom duration (system clock).
    #[must_use]
    pub fn with_duration(duration: Duration) -> Self {
        Self::with_clock_and_duration(Arc::new(SystemClock), duration)
    }

    /// Create with both custom clock and duration.
    #[must_use]
    pub fn with_clock_and_duration(clock: Arc<dyn Clock>, duration: Duration) -> Self {
        let mut s = Self::with_clock(clock);
        s.duration = duration;
        s
    }

    /// Check if the lease is currently valid
    ///
    /// Returns true only if:
    /// 1. Node is Raft leader
    /// 2. Lease has not expired (now < `expires_at`)
    /// 3. It has led for one lease, so no leader before it has one
    #[inline]
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.is_held()
            && self
                .led
                .is_some_and(|(_, since)| self.left_of(since).is_zero())
    }

    /// Whether a quorum keeps up this leader's lease, which may still have to
    /// wait out another's.
    fn is_held(&self) -> bool {
        self.is_leader && self.clock.now() < self.expires_at
    }

    /// Since when this node has led `term`: the first time that it saw so, which
    /// is when it first asks. Only for a node that leads it.
    ///
    /// A majority has voted for it by then, and a voter acknowledges no leader
    /// before the one it voted for. So an earlier leader asked for its last quorum
    /// ack before this, and its lease ends within one lease of it, however long the
    /// votes took. For an older term than the newest it is always only now.
    pub(super) fn leads_since(&mut self, term: u64) -> Instant {
        let now = self.clock.now();
        match self.led {
            Some((led, since)) if led == term => since,
            Some((led, _)) if led > term => now,
            _ => {
                spec_trace::record(SpecEvent::Leads { term });
                self.led = Some((term, now));
                self.steady_at = now;
                now
            }
        }
    }

    /// How long until this node may have a lease as the leader of `term`.
    pub(super) fn hold_down_left(&mut self, term: u64) -> Duration {
        let since = self.leads_since(term);
        self.left_of(since)
    }

    /// What is left of one lease from `since`.
    fn left_of(&self, since: Instant) -> Duration {
        (since + self.duration).saturating_duration_since(self.clock.now())
    }

    /// For how long the lease has held without a lapse. A node that slept, or
    /// was cut off, held none meanwhile.
    #[must_use]
    pub fn held_for(&self) -> Duration {
        if self.is_held() {
            self.clock.now().saturating_duration_since(self.held_since)
        } else {
            Duration::ZERO
        }
    }

    /// For how long this leader has not had its lease for 10 s in one go.
    ///
    /// Raft deposes a leader that no quorum answers for an election timeout. One
    /// that is answered just within that, and too late for its lease, it lets
    /// lead on, with writes that close as soon as they open.
    #[must_use]
    pub fn unsteady_for(&self) -> Duration {
        if self.held_for() >= STEADY {
            Duration::ZERO
        } else {
            self.clock.now().saturating_duration_since(self.steady_at)
        }
    }

    /// This lease's monotonic now.
    ///
    /// Whoever weighs an instant against the lease reads it here: `Instant::now()`
    /// would leave the two clocks agreeing by accident, and out of a
    /// `ManualClock`'s reach.
    #[inline]
    #[must_use]
    pub fn now(&self) -> Instant {
        self.clock.now()
    }

    /// That clock, for a caller that compares many instants with a deadline
    /// and would otherwise take this lease's lock for each.
    #[must_use]
    pub fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.clock)
    }

    /// Renew a leader's lease on its latest quorum ack, or end it.
    ///
    /// The lease runs from the ack, never from now: a late or suspended
    /// renewal grants only what is left of it.
    fn renew(&mut self, is_leader: bool, quorum_acked_at: Option<Instant>) {
        self.is_leader = is_leader;
        let renews = is_leader && !self.ended && self.handing_over != HandingOver::Begun;
        self.expires_at = match quorum_acked_at {
            Some(acked_at) if renews => acked_at + self.duration,
            _ => just_past(self.clock.now()),
        };
    }

    /// Update lease state based on Raft metrics
    ///
    /// Called periodically by Governor when Raft state changes. `leads` is the
    /// term this node leads, if it does. `quorum_acked_at` is when the request
    /// behind a leader's latest quorum ack was sent, on this lease's clock;
    /// `None` when it holds no quorum.
    ///
    /// The `pgbattery_has_lease` gauge tracks lease *validity*, not just
    /// leadership role — a node that is still leader per Raft
    /// but has lost quorum (and thus the lease) must show gauge=0, and
    /// gauge must return to 1 when quorum is restored without the role
    /// flipping. What is logged is whether a quorum keeps the lease up, only
    /// on the actual edge.
    pub fn update_from_raft(&mut self, leads: Option<u64>, quorum_acked_at: Option<Instant>) {
        if let Some(term) = leads {
            self.leads_since(term);
        }
        if self.held_for() >= STEADY {
            self.steady_at = self.clock.now();
        }
        let is_leader = leads.is_some();
        let was_held = self.is_held();
        if !was_held {
            // The fence may have acted on the lapse already, or be about to.
            self.expose();
            self.held_since = self.clock.now();
        }
        let has_quorum = quorum_acked_at.is_some();
        self.renew(is_leader, quorum_acked_at);
        let is_held = self.is_held();
        if is_held != was_held {
            if is_held {
                tracing::info!(
                    is_leader = is_leader,
                    has_quorum = has_quorum,
                    "Lease granted"
                );
            } else {
                tracing::warn!(
                    is_leader = is_leader,
                    has_quorum = has_quorum,
                    "Lease EXPIRED"
                );
            }
        }
        metrics::gauge!("pgbattery_has_lease").set(f64::from(u8::from(self.is_valid())));
    }

    /// End this node's lease for as long as the process still runs. The fence
    /// goes by that as by any lapse: it closes writes at once, and ends the
    /// sessions once the last answer given to a follower has run out.
    pub(super) fn end(&mut self) {
        self.ended = true;
        self.expires_at = just_past(self.clock.now());
        metrics::gauge!("pgbattery_has_lease").set(0.0);
    }

    /// Force lease expiry (for testing or emergency fence)
    pub fn expire(&mut self) {
        self.expires_at = just_past(self.clock.now());
        tracing::warn!("Lease forcibly expired");
    }

    /// Get remaining lease time (for metrics/debugging)
    #[must_use]
    pub fn remaining(&self) -> Duration {
        let now = self.clock.now();
        if now < self.expires_at {
            self.expires_at - now
        } else {
            Duration::ZERO
        }
    }

    /// Check if this node thinks it's the Raft leader
    /// (Note: leadership without valid lease = no write authority)
    #[must_use]
    pub const fn is_leader(&self) -> bool {
        self.is_leader
    }

    /// The instant past which the lease is certainly invalid — an upper
    /// bound on this node's write authority, for callers (e.g. the gateway)
    /// that budget work against the lease deadline instead of polling
    /// [`Self::is_valid`]. Losing leadership or quorum rewinds this deadline
    /// into the past via [`Self::update_from_raft`], so the deadline never
    /// outlives authority; a snapshot of it is an upper bound, not a grant —
    /// re-check `is_valid` before any safety-relevant action.
    #[must_use]
    pub const fn valid_until(&self) -> Instant {
        self.expires_at
    }

    /// This node's `PostgreSQL` may show commits that no standby holds from
    /// here on: a commit still waiting for its standbys becomes visible when
    /// its session is ended, or when a crashed server starts again. No gateway
    /// relays to it until [`Self::saw_writes_open`] covers this.
    pub(super) const fn expose(&mut self) {
        self.exposures += 1;
    }

    /// Read before the probes whose answers go to [`Self::saw_writes_open`].
    pub(crate) const fn exposures(&self) -> u64 {
        self.exposures
    }

    /// Writes are open over standbys that hold every commit readable here, by
    /// probes sent after `exposures` was read. They cover no exposure since.
    pub(crate) const fn saw_writes_open(&mut self, exposures: u64) {
        self.opened = exposures;
    }

    /// Whether every commit readable here is one its standbys hold, as far as
    /// commits wait for standbys at all.
    pub(super) const fn shows_only_held_commits(&self) -> bool {
        self.opened == self.exposures
    }

    /// How long this leader is sure not to fence itself: until its last quorum
    /// ack is `QUORUM_TIMEOUT_MS` old, which comes before the lease runs out.
    /// Zero without a valid lease, or while it may show commits that no
    /// standby holds.
    ///
    /// The fence ends every session, and a commit still waiting for its
    /// standbys becomes visible as its session ends. A read past this point
    /// may return a commit that no other node holds.
    #[must_use]
    pub fn fence_free(&self) -> Duration {
        let promises = self.handing_over == HandingOver::No && self.shows_only_held_commits();
        if !promises || !self.is_valid() {
            return Duration::ZERO;
        }
        self.remaining()
            .saturating_sub(self.duration.saturating_sub(LONGEST_PROMISE))
    }

    /// Answer a follower with [`Self::fence_free`]. It relays reads for that
    /// long, so whatever becomes of the lease, no session here is ended before.
    pub(super) fn promise(&mut self) -> Duration {
        let left = self.fence_free();
        self.promised_until = self.promised_until.max(self.clock.now() + left);
        left
    }

    /// How long until the last answer given to a follower has run out. Never
    /// longer than a quorum's silence takes to end the lease, which a
    /// successor waits out in any case.
    #[must_use]
    pub(super) fn promised_for(&self) -> Duration {
        self.promised_until
            .saturating_duration_since(self.clock.now())
    }

    /// Until when this node's gateway may pass bytes between a client and the
    /// leader's `PostgreSQL`: under its own lease if it leads, once writes are
    /// open under it, else as long as it can show that the leader's holds.
    #[must_use]
    pub fn relays_until(&self) -> Instant {
        let until = if self.is_leader {
            let serves = self.is_valid() && self.shows_only_held_commits();
            serves.then_some(self.expires_at)
        } else {
            self.leader_lease.map(|shown| shown.until)
        };
        until.unwrap_or_else(|| self.clock.now())
    }

    /// The same for wherever the gateway relays, `None` for no bound. This
    /// cluster's lease says nothing of another cluster's `PostgreSQL`: a
    /// gateway relaying to one stops only on a leader without a lease.
    #[must_use]
    pub fn relay_bound(&self, to_another_cluster: bool) -> Option<Instant> {
        if to_another_cluster {
            self.is_leader.then_some(self.expires_at)
        } else {
            Some(self.relays_until())
        }
    }

    /// Whether [`Self::relay_bound`] still lies ahead.
    #[must_use]
    pub fn allows_relay(&self, to_another_cluster: bool) -> bool {
        self.relay_bound(to_another_cluster)
            .is_none_or(|until| self.clock.now() < until)
    }

    /// Whether [`Self::relays_until`] still lies ahead.
    #[must_use]
    pub fn relays(&self) -> bool {
        self.allows_relay(false)
    }

    /// The leader whose lease this follower could last show to hold, and how
    /// long ago that ran out; `None` while it holds or nothing was shown.
    pub(super) fn ran_out(&self) -> Option<(NodeId, Duration)> {
        let shown = self.leader_lease?;
        let ago = self.clock.now().checked_duration_since(shown.until)?;
        Some((shown.leader, ago))
    }

    /// Forget what was shown of any leader but `leader`.
    pub(super) fn follow_leader(&mut self, leader: Option<NodeId>) {
        self.leader_lease = self
            .leader_lease
            .filter(|shown| leader == Some(shown.leader));
    }

    /// `leader` has shown that it holds its lease until `until`.
    pub(crate) const fn show_leader_lease(&mut self, leader: NodeId, until: Instant) {
        self.leader_lease = Some(Shown { leader, until });
    }
}

impl Default for LeaseState {
    fn default() -> Self {
        Self::new()
    }
}

/// Shared lease state (thread-safe)
pub type SharedLeaseState = Arc<RwLock<LeaseState>>;

/// Keeps this node's lease expired while it gives leadership away, so its
/// writes stop. Dropped, the next quorum ack renews the lease again.
#[derive(Debug)]
pub struct HandOver(SharedLeaseState);

impl HandOver {
    /// Lead on until the last answer given to a follower has run out, then
    /// expire the lease. A session kept past that for a promise could still
    /// commit after the target was found to hold everything.
    ///
    /// The gateway's fence goes up first: sessions hold for the next leader,
    /// where an expired lease alone would sever them.
    pub async fn begin(lease: &SharedLeaseState, fence: &watch::Sender<FenceState>) -> Self {
        let promised = {
            let mut state = lease.write();
            state.handing_over = HandingOver::Announced;
            state.promised_for()
        };
        let handing_over = Self(Arc::clone(lease));
        tokio::time::sleep(promised).await;
        let mut state = lease.write();
        state.handing_over = HandingOver::Begun;
        fence.send_modify(|fence| fence.fenced = true);
        state.expire();
        drop(state);
        handing_over
    }
}

impl Drop for HandOver {
    fn drop(&mut self) {
        self.0.write().handing_over = HandingOver::No;
    }
}

/// Create a new shared lease state with the system clock.
#[must_use]
pub fn new_shared_lease() -> SharedLeaseState {
    Arc::new(RwLock::new(LeaseState::new()))
}

/// Create a shared lease with custom duration (system clock).
#[must_use]
pub fn new_shared_lease_with_duration(duration: Duration) -> SharedLeaseState {
    Arc::new(RwLock::new(LeaseState::with_duration(duration)))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
pub(super) mod tests {
    use super::*;
    use parking_lot::Mutex;

    impl LeaseState {
        /// The leader this follower was last shown a lease of.
        pub(in crate::governor) fn shown_leader(&self) -> Option<NodeId> {
            self.leader_lease.map(|shown| shown.leader)
        }

        pub(in crate::governor) fn forget_promises(&mut self) {
            self.promised_until = self.clock.now();
        }

        /// Count the hold-down of `term` from `since`, whenever it was won.
        pub(crate) fn hold_down_from(&mut self, term: u64, since: Instant) {
            self.led = Some((term, since));
        }

        /// The leader of `term` for so long that its hold-down is over.
        pub(crate) fn leading(mut self, term: u64) -> Self {
            let since = self.clock.now().checked_sub(self.duration).unwrap();
            self.hold_down_from(term, since);
            self
        }
    }

    /// Tokio's clock, which a paused test moves on by sleeping.
    struct TokioClock;

    impl Clock for TokioClock {
        fn now(&self) -> Instant {
            tokio::time::Instant::now().into_std()
        }
    }

    /// The leader of term 3 on Tokio's clock with its writes open, which has just
    /// promised a follower the time returned.
    pub(in crate::governor) fn promising_leader() -> (SharedLeaseState, Duration) {
        let mut lease = LeaseState::with_clock(Arc::new(TokioClock)).leading(3);
        lease.update_from_raft(Some(3), Some(lease.now()));
        lease.saw_writes_open(lease.exposures());
        let promised = lease.promise();
        assert_eq!(
            promised, LONGEST_PROMISE,
            "the quorum ack is this instant's"
        );
        (Arc::new(RwLock::new(lease)), promised)
    }

    /// Manually-advanced clock used by lease tests. Anchored at
    /// `Instant::now()` once at construction; `advance` bumps the
    /// returned `Instant` forward. Interior-mutable so a test can
    /// share it with `LeaseState` (which owns an `Arc<dyn Clock>`)
    /// and still advance it.
    struct ManualClock {
        anchor: Instant,
        offset: Mutex<Duration>,
    }

    impl ManualClock {
        fn new() -> Self {
            Self {
                anchor: Instant::now(),
                offset: Mutex::new(Duration::ZERO),
            }
        }

        fn advance(&self, by: Duration) {
            *self.offset.lock() += by;
        }
    }

    impl Clock for ManualClock {
        fn now(&self) -> Instant {
            self.anchor + *self.offset.lock()
        }
    }

    #[test]
    fn test_lease_starts_expired() {
        let lease = LeaseState::new();
        assert!(!lease.is_valid());
        assert_eq!(lease.remaining(), Duration::ZERO);
    }

    /// Contract L1: the leader before may have been acknowledged up to the win.
    #[test]
    fn a_lease_begins_once_its_node_has_led_for_one() {
        let clock = Arc::new(ManualClock::new());
        let mut lease = LeaseState::with_clock(clock.clone());
        let leads = |lease: &mut LeaseState, term| {
            lease.update_from_raft(Some(term), Some(lease.now()));
            lease.saw_writes_open(lease.exposures());
            assert_eq!(lease.relays(), lease.is_valid(), "the gateway goes by it");
            lease.is_valid()
        };
        let last = Duration::from_millis(1);
        assert!(!leads(&mut lease, 3));
        clock.advance(DEFAULT_LEASE_DURATION.saturating_sub(last));
        assert!(!leads(&mut lease, 3));
        assert_eq!(lease.hold_down_left(3), last);
        clock.advance(last);
        assert!(leads(&mut lease, 3));

        // It lapses, and comes back with no election.
        lease.update_from_raft(Some(3), None);
        clock.advance(DEFAULT_LEASE_DURATION);
        assert!(leads(&mut lease, 3), "held down twice in one term");

        // Its governor saw nothing of the leader between the two terms.
        assert!(!leads(&mut lease, 5), "led on from an earlier term");
        clock.advance(DEFAULT_LEASE_DURATION);
        assert!(leads(&mut lease, 5));
        let stale = lease.hold_down_left(3);
        assert_eq!(stale, DEFAULT_LEASE_DURATION, "acted for a term gone by");
        assert!(leads(&mut lease, 5), "and that took the lease along");
    }

    /// One lapse is made up for by the time that it takes to be steady again.
    /// Lapse after lapse adds up, and so does a term that began that way.
    #[test]
    fn a_lease_that_lapses_again_and_again_is_unsteady() {
        let clock = Arc::new(ManualClock::new());
        let mut lease = LeaseState::with_clock(clock.clone());
        let second = Duration::from_secs(1);
        let answered = |lease: &mut LeaseState, seconds| {
            for _ in 0..seconds {
                lease.update_from_raft(Some(3), Some(lease.now()));
                clock.advance(second);
            }
            lease.unsteady_for()
        };
        assert_eq!(answered(&mut lease, 9), second * 9);
        assert_eq!(answered(&mut lease, 1), Duration::ZERO);
        for lapses in 1..=3 {
            lease.update_from_raft(Some(3), None);
            assert_eq!(answered(&mut lease, 5), second * 5 * lapses);
        }
        assert_eq!(answered(&mut lease, 5), Duration::ZERO);
        lease.update_from_raft(Some(4), None);
        assert_eq!(lease.unsteady_for(), Duration::ZERO, "a new term, as new");
    }

    #[test]
    fn test_lease_renewal() {
        let mut lease = LeaseState::new().leading(1);
        lease.update_from_raft(Some(1), Some(lease.now()));
        assert!(lease.is_valid());
        assert!(lease.remaining() > Duration::from_millis(1900));
    }

    #[test]
    fn test_lease_expiry_deterministic() {
        let clock = Arc::new(ManualClock::new());
        let mut lease =
            LeaseState::with_clock_and_duration(clock.clone(), Duration::from_millis(100))
                .leading(1);

        lease.update_from_raft(Some(1), Some(lease.now()));
        assert!(lease.is_valid());

        // Advance past expiry — no sleep, no flake.
        clock.advance(Duration::from_millis(150));
        assert!(!lease.is_valid());
    }

    /// After a cutover a gateway relays to another cluster, whose primary this
    /// cluster's evidence is not about.
    #[test]
    fn a_relay_to_another_cluster_stops_only_on_a_leader_without_a_lease() {
        let mut lease = LeaseState::new();
        assert!(!lease.allows_relay(false), "nothing shown of its leader");
        assert!(lease.allows_relay(true));

        lease.update_from_raft(Some(1), Some(lease.now()));
        assert!(!lease.allows_relay(false), "its writes have yet to open");
        assert!(lease.allows_relay(true));
        lease.expire();
        assert!(!lease.allows_relay(true));
    }

    /// Told "one second", a follower relays reads for a second. The fence that
    /// ends sessions comes as soon as the lease is gone.
    #[tokio::test(start_paused = true)]
    async fn a_hand_over_keeps_the_promise_made_to_a_follower() {
        let (lease, promised) = promising_leader();
        let runs_out = tokio::time::Instant::now() + promised;
        let fence = watch::channel(FenceState::unfenced()).0;
        let mut handing_over = Box::pin(HandOver::begin(&lease, &fence));
        let early = tokio::time::timeout(promised / 2, &mut handing_over).await;
        assert!(early.is_err(), "expired the lease within the promise");
        assert!(lease.read().is_valid(), "it leads on meanwhile");
        assert_eq!(lease.write().promise(), Duration::ZERO, "promised anew");

        let _handing_over = handing_over.await;
        assert!(tokio::time::Instant::now() >= runs_out);
        assert!(!lease.read().is_valid());
    }

    /// A quorum may still answer, and a hand-over still end, after the signal.
    #[test]
    fn a_node_that_shuts_down_holds_no_lease_again() {
        let lease = Arc::new(RwLock::new(LeaseState::new().leading(1)));
        let is_granted = || {
            let mut lease = lease.write();
            let now = lease.now();
            lease.update_from_raft(Some(1), Some(now));
            lease.is_valid()
        };
        assert!(is_granted());
        lease.write().end();
        drop(HandOver(Arc::clone(&lease)));
        assert!(!is_granted());
    }

    /// The lease coming back says nothing of the commits its lapse released.
    #[test]
    fn a_leader_relays_only_once_writes_were_seen_open_since_its_lapse() {
        let clock = Arc::new(ManualClock::new());
        let mut lease = LeaseState::with_clock(clock.clone()).leading(1);
        let granted = |lease: &mut LeaseState| lease.update_from_raft(Some(1), Some(lease.now()));
        let relays = |lease: &LeaseState| {
            assert_eq!(lease.relays(), lease.fence_free() > Duration::ZERO);
            lease.relays()
        };
        granted(&mut lease);
        assert!(!relays(&lease), "relayed before writes were seen open");
        let before = lease.exposures();
        lease.saw_writes_open(before);
        granted(&mut lease);
        assert!(relays(&lease));

        // It ran out by the clock alone, with no tick to see it.
        clock.advance(DEFAULT_LEASE_DURATION);
        granted(&mut lease);
        assert!(!relays(&lease), "relayed what the fence released");

        // A probe sent before the fence acted saw the writes it closed.
        let sent = lease.exposures();
        lease.expose();
        lease.saw_writes_open(sent);
        assert!(!relays(&lease), "took an old answer for a new one");
        let sent = lease.exposures();
        lease.saw_writes_open(sent);
        assert!(relays(&lease));
    }

    /// A renewal must anchor the lease on the actual quorum-ack instant, not on
    /// `now`. Otherwise a leader whose last quorum contact is already stale gets
    /// a fresh full lease, and worst-case write authority becomes
    /// `quorum_staleness + duration` instead of just `duration` — the
    /// stale-leader / split-brain window the lease exists to bound.
    #[test]
    fn test_renew_anchors_on_quorum_ack_not_now() {
        let clock = Arc::new(ManualClock::new());
        let mut lease = LeaseState::with_clock(clock.clone()).leading(1);

        // Quorum was last acknowledged 900ms ago.
        lease.update_from_raft(Some(1), lease.now().checked_sub(Duration::from_millis(900)));
        assert!(lease.is_valid());

        // Authority must end ~1100ms (2000 - 900) from now, NOT a full 2000ms.
        assert!(
            lease.remaining() <= Duration::from_millis(1100),
            "lease must not extend past duration from the real quorum ack; got {:?}",
            lease.remaining()
        );

        // Past the anchored expiry the lease must be invalid.
        clock.advance(Duration::from_millis(1101));
        assert!(!lease.is_valid());
    }

    /// A process suspended after it learned of the ack, and before it renewed
    /// on it, holds no lease once it runs again.
    #[test]
    fn a_pause_between_reading_the_ack_and_renewing_grants_nothing() {
        let clock = Arc::new(ManualClock::new());
        let mut lease = LeaseState::with_clock(clock.clone()).leading(1);

        let acked_at = lease.now();
        clock.advance(Duration::from_secs(10));
        lease.update_from_raft(Some(1), Some(acked_at));
        assert!(!lease.is_valid(), "the ack is 10 seconds old");
    }

    /// A shorter pause, which the lease of the last pass outlives: a follower
    /// is still told only what the ack leaves (contract L4).
    #[test]
    fn a_pause_before_renewing_promises_a_follower_nothing_more() {
        let clock = Arc::new(ManualClock::new());
        let mut lease = LeaseState::with_clock(clock.clone()).leading(1);
        let acked_at = lease.now();
        lease.update_from_raft(Some(1), Some(acked_at));
        lease.saw_writes_open(lease.exposures());
        assert!(lease.fence_free() > Duration::ZERO);

        // Its age read 900 ms after the ack, the lease renewed a second later.
        clock.advance(Duration::from_millis(1_900));
        lease.update_from_raft(Some(1), Some(acked_at));
        assert_eq!(lease.fence_free(), Duration::ZERO, "it may fence itself");
        assert!(lease.relays_until() <= acked_at + DEFAULT_LEASE_DURATION);
    }

    /// The lease outlives the Raft election timeout, so a crash failover can
    /// elect a new leader while the deposed leader's lease — anchored at its
    /// last quorum ack — is still valid. Winning an election is therefore
    /// never proof that the old lease has expired, which is why a leader's own
    /// begins only once it has led for one (`LeaseState::leads_since`).
    #[test]
    fn test_lease_outlives_election_timeout() {
        let lease_ms = u64::try_from(DEFAULT_LEASE_DURATION.as_millis()).unwrap();
        let election_ms = crate::config::constants::DEFAULT_ELECTION_TIMEOUT_MS;
        assert!(
            lease_ms > election_ms,
            "lease ({lease_ms} ms) outlives the election timeout ({election_ms} ms); \
             the promotion lease hold-down is load-bearing"
        );
    }

    #[tokio::test]
    async fn a_leader_handing_over_holds_no_lease_until_it_stops() {
        let lease = Arc::new(RwLock::new(LeaseState::new().leading(1)));
        let acked_at = Some(lease.read().now());
        lease.write().update_from_raft(Some(1), acked_at);

        let fence = watch::channel(FenceState::unfenced()).0;
        let handing_over = HandOver::begin(&lease, &fence).await;
        assert!(!lease.read().is_valid());
        lease.write().update_from_raft(Some(1), acked_at);
        assert!(!lease.read().is_valid(), "a quorum ack renewed it");

        drop(handing_over);
        lease.write().update_from_raft(Some(1), acked_at);
        assert!(lease.read().is_valid());
    }

    #[test]
    fn test_lose_quorum() {
        let mut lease = LeaseState::new().leading(1);
        lease.update_from_raft(Some(1), Some(lease.now()));
        assert!(lease.is_valid());

        lease.update_from_raft(Some(1), None);
        assert!(!lease.is_valid());
    }

    #[test]
    fn test_lose_leadership() {
        let mut lease = LeaseState::new().leading(1);
        lease.update_from_raft(Some(1), Some(lease.now()));
        assert!(lease.is_valid());

        lease.update_from_raft(None, Some(lease.now()));
        assert!(!lease.is_valid());
    }
}
