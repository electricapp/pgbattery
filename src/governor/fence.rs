//! The lease fence: closes writes the moment this node's lease lapses.
//!
//! Close-only, on a `PostgreSQL` session of its own, and never waits on the
//! supervisor lock: a demote, a rewind or a Track B apply holds that lock for
//! minutes, and a lease can lapse in the middle of any of them. Opening writes
//! belongs to the node reconciler, which does it under the lock, so writes
//! never open in the middle of an operation.
//!
//! Re-probes live state every tick and keeps no cache of it (per
//! `docs/STATE_MACHINE.md` §8). If `PostgreSQL` refuses to go read-only for
//! `FENCE_FAILURE_SHUTDOWN_THRESHOLD` consecutive ticks it is killed and the
//! process shuts down: a node that lost its lease and cannot fence itself is
//! the worst state there is.
//!
//! A shutdown ends the lease, and is fenced like any other lapse. The fence
//! ends last.

use std::time::Duration;

use super::SharedLeaseState;
use super::lease::LEASE_CHECK_INTERVAL;
use super::pg_control::PgFence;
use crate::observability::spec_trace::{self, SpecEvent};

#[cfg(kani)]
mod proofs;

/// Per-SQL-call budget on the hot ticks (the fence, the reconciler's write
/// gate and LSN read). A hung postmaster must not stall a tick past it; on
/// expiry the tick fails closed or is skipped, and the next one retries.
pub(crate) const TICK_SQL_BUDGET: Duration = Duration::from_secs(1);

/// Consecutive failed fences before the process shuts down; ~500 ms at the
/// 100 ms tick.
pub(crate) const FENCE_FAILURE_SHUTDOWN_THRESHOLD: u32 = 5;

/// What one fence tick does, from the post-probe lease and write state.
#[derive(Debug, PartialEq, Eq)]
enum FenceAction {
    /// Invalid lease and PG is (or might be) a writable primary: set the
    /// read-only default and evict client backends.
    Close,
    /// Invalid lease, default already read-only, PG still a confirmed primary:
    /// keep evicting sessions that bypass the default until PG leaves the role.
    TerminateBypassers,
    None,
}

pub(crate) fn budget_ms() -> u64 {
    u64::try_from(TICK_SQL_BUDGET.as_millis()).unwrap_or(u64::MAX)
}

/// Run the fence on `session`, a connection of its own, until `stopped`: the
/// reconciler has ended, and with it whatever it could do to stop the server.
///
/// No server outlives the fence. One that is still there is killed.
///
/// # Errors
/// A lease lapsed and `PostgreSQL` would not go read-only: the process must
/// not outlive this.
pub(crate) async fn run<F: PgFence>(
    session: F,
    lease: SharedLeaseState,
    stopped: impl Future<Output = ()> + Send,
) -> pgbattery_core::Result<()> {
    tracing::info!("Lease fence started");
    let ended = tokio::select! {
        biased;
        () = stopped => Ok(()),
        () = until_it_cannot_land(&session, &lease) => Err(pgbattery_core::Error::Postgres(
            "fence failures exceeded the threshold; shutting down to prevent split-brain writes"
                .to_string(),
        )),
    };
    if session.end_server_for_good() {
        tracing::error!("PostgreSQL was neither fenced nor stopped; killed it");
        metrics::counter!("pgbattery_fence_kills").increment(1);
    }
    tracing::info!("Lease fence ended");
    ended
}

/// Fence every tick until that has failed too often.
async fn until_it_cannot_land<F: PgFence>(session: &F, lease: &SharedLeaseState) {
    let mut interval = tokio::time::interval(LEASE_CHECK_INTERVAL);
    // A tick slower than the interval (a probe at its budget) is followed
    // by one catch-up tick, never a burst.
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut failures: u32 = 0;
    // The last write state traced, so only changes are recorded.
    let mut traced = None;
    loop {
        interval.tick().await;
        if tick(session, lease, &mut failures, &mut traced).await {
            return;
        }
    }
}

/// One fence tick. Returns `true` once failures reach the threshold that ends
/// the process. Traces the write state the tick leaves when it differs from
/// `traced`.
async fn tick<F: PgFence>(
    session: &F,
    lease: &SharedLeaseState,
    failures: &mut u32,
    traced: &mut Option<SpecEvent>,
) -> bool {
    let (in_recovery, writable) = probe(session).await;
    // Read after the probe, immediately before acting: a snapshot from tick
    // entry can be a budget stale in either direction.
    let (lease_valid, lease_leader) = {
        let lease = lease.read();
        (lease.is_valid(), lease.is_leader())
    };
    // Fail-closed: a write state the probe could not read is fenced.
    let (stop, writable_after) = match action(lease_valid, writable.unwrap_or(true), in_recovery) {
        FenceAction::Close => match close(session, lease, failures).await {
            Closed::Fenced => (false, Some(false)),
            Closed::Failed { stop } => (stop, writable),
        },
        FenceAction::TerminateBypassers => {
            // The default only changes new transactions: `BEGIN READ WRITE`
            // and sessions already open bypass it, so eviction repeats every
            // tick until PG leaves the primary role.
            *failures = 0;
            evict(session, lease).await;
            (false, writable)
        }
        FenceAction::None => {
            *failures = 0;
            (false, writable)
        }
    };
    let event = SpecEvent::Writes {
        writable: writable_after,
        lease_valid,
        lease_leader,
    };
    if traced.as_ref() != Some(&event) {
        spec_trace::record(event.clone());
        *traced = Some(event);
    }
    stop
}

/// What a close left.
enum Closed {
    /// Read-only, or no server left to take a write.
    Fenced,
    /// Still possibly writable; `stop` once the failures shut the process down.
    Failed { stop: bool },
}

const fn action(lease_valid: bool, writable: bool, in_recovery: Option<bool>) -> FenceAction {
    if lease_valid {
        FenceAction::None
    } else if writable {
        FenceAction::Close
    } else if matches!(in_recovery, Some(false)) {
        FenceAction::TerminateBypassers
    } else {
        // A standby (or unknown but not writable): no client can write.
        FenceAction::None
    }
}

/// `(in_recovery, writable)` in one round trip; `writable` is `None` when a
/// failed or late probe could not tell, which the tick treats as writable
/// (fail-closed), so the fence closes.
///
/// Fail-closed stops where nothing is serving: no socket, or a server that
/// says it is starting up or shutting down takes no writes, and every start
/// comes up fenced. A timeout is not that: a hung server may still hold
/// writable sessions.
async fn probe<F: PgFence>(session: &F) -> (Option<bool>, Option<bool>) {
    match tokio::time::timeout(TICK_SQL_BUDGET, session.probe()).await {
        // Writable now, or after anyone's next reload; never on a standby.
        Ok(Ok(state)) => (Some(state.in_recovery), Some(state.client_writable())),
        Ok(Err(pgbattery_core::Error::PostgresNotReady(_))) => (None, Some(false)),
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "role/readonly probe failed; assuming writable (fail-closed)");
            metrics::counter!("pgbattery_recovery_probe_failures").increment(1);
            metrics::counter!("pgbattery_readonly_probe_failures").increment(1);
            (None, None)
        }
        Err(_) => {
            tracing::warn!(
                budget_ms = budget_ms(),
                "role/readonly probe exceeded tick budget; assuming writable (fail-closed)"
            );
            metrics::counter!("pgbattery_recovery_probe_failures").increment(1);
            metrics::counter!("pgbattery_readonly_probe_failures").increment(1);
            (None, None)
        }
    }
}

/// Whether a failed fence is evidence this node may still be serving writes.
///
/// A server that is not answering serves nothing through the socket the fence
/// used, so it must not carry the marker the durability oracles grep for: a
/// run that kills a node produces those failures by the dozen. The failure is
/// still counted, since "cannot be reached" turns into "cannot be fenced" if
/// the server comes back writable.
const fn failure_is_split_brain_risk(error: &pgbattery_core::Error) -> bool {
    !matches!(error, pgbattery_core::Error::PostgresNotReady(_))
}

/// End every client session, which shows the commits they were waiting on.
/// The lease may be back by now, so that is on record first, and after the
/// close: writes seen open since then were opened again.
///
/// Left to a later tick while a follower still relays on this node's word: a
/// lease can go early, to a hand-over or a higher term.
async fn evict<F: PgFence>(session: &F, lease: &SharedLeaseState) {
    {
        let mut lease = lease.write();
        if !lease.promised_for().is_zero() {
            return;
        }
        lease.expose();
    }
    log_termination(
        tokio::time::timeout(TICK_SQL_BUDGET, session.terminate_client_backends()).await,
    );
}

/// Lease lapsed over a writable primary: set the read-only default and evict
/// client backends.
async fn close<F: PgFence>(session: &F, lease: &SharedLeaseState, failures: &mut u32) -> Closed {
    tracing::error!("EMERGENCY FENCE: Lease expired, forcing read-only");
    metrics::counter!("pgbattery_emergency_fence").increment(1);

    let result = tokio::time::timeout(TICK_SQL_BUDGET, session.close()).await;
    if matches!(result, Ok(Ok(()))) {
        tracing::info!("PostgreSQL fenced (read-only)");
        evict(session, lease).await;
        *failures = 0;
        return Closed::Fenced;
    }
    // Gone between probe and close: it serves nothing and comes back fenced.
    if matches!(result, Ok(Err(pgbattery_core::Error::PostgresNotReady(_)))) {
        return Closed::Fenced;
    }

    *failures = failures.saturating_add(1);
    metrics::counter!("pgbattery_emergency_fence_failures").increment(1);
    match result {
        Ok(Err(e)) if !failure_is_split_brain_risk(&e) => tracing::error!(
            error = %e,
            consecutive_failures = *failures,
            threshold = FENCE_FAILURE_SHUTDOWN_THRESHOLD,
            "Fence not applied: PostgreSQL is not answering"
        ),
        Ok(Err(e)) => tracing::error!(
            error = %e,
            consecutive_failures = *failures,
            threshold = FENCE_FAILURE_SHUTDOWN_THRESHOLD,
            "FAILED TO FENCE — will shut down if this persists"
        ),
        Err(_) => tracing::error!(
            consecutive_failures = *failures,
            threshold = FENCE_FAILURE_SHUTDOWN_THRESHOLD,
            budget_ms = budget_ms(),
            "FENCE attempt exceeded tick budget"
        ),
        Ok(Ok(())) => unreachable!("matches! covers Ok(Ok)"),
    }
    Closed::Failed {
        stop: *failures >= FENCE_FAILURE_SHUTDOWN_THRESHOLD,
    }
}

/// Whether a termination ended any client session. The fence re-runs every
/// 100 ms while a node has no lease, so a quiet re-application is debug, and
/// an unreadable count stays loud.
fn severed_sessions(count: &str) -> bool {
    count.trim() != "0"
}

/// Log a client-backend termination. The read-only default alone is
/// bypassable (`BEGIN READ WRITE`, sessions already open), so a fence is only
/// a fence once those sessions are gone; walsenders and pgbattery's own
/// sessions are spared.
fn log_termination(outcome: Result<pgbattery_core::Result<String>, tokio::time::error::Elapsed>) {
    match outcome {
        Ok(Ok(count)) if severed_sessions(&count) => {
            tracing::warn!(
                terminated = count.trim(),
                "Terminated client backends after emergency fence"
            );
        }
        Ok(Ok(_)) => {
            tracing::debug!("Emergency fence re-applied; no client backends to terminate");
        }
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "Failed to terminate client backends after fence");
            metrics::counter!("pgbattery_fence_terminate_failures").increment(1);
        }
        Err(_) => {
            tracing::warn!(
                budget_ms = budget_ms(),
                "Client backend termination exceeded tick budget"
            );
            metrics::counter!("pgbattery_fence_terminate_failures").increment(1);
        }
    }
}

/// Contract L1 — at most one write authority — as the only thing this node
/// controls: an expired lease leaves local `PostgreSQL` unable to accept
/// writes, by fencing it or, failing that, by taking the process down.
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;
    use crate::governor::lease::LeaseState;
    use crate::governor::lease::tests::promising_leader;
    use crate::governor::pg_control::{ModelOp, ModelPg};
    use std::sync::Arc;

    /// A leader whose lease has expired, holding a writable primary.
    fn expired_lease_over(model: ModelPg) -> (Arc<tokio::sync::Mutex<ModelPg>>, SharedLeaseState) {
        let lease = LeaseState::new();
        // Never renewed, so already expired.
        assert!(
            !lease.is_valid(),
            "fixture must start with an invalid lease"
        );
        (
            Arc::new(tokio::sync::Mutex::new(model)),
            Arc::new(parking_lot::RwLock::new(lease)),
        )
    }

    /// A leader that hears of a higher term loses its lease at once. Writes
    /// close at once too, and what waits for a standby stays unseen until no
    /// follower relays here any more.
    #[tokio::test(start_paused = true)]
    async fn sessions_outlast_the_lease_until_every_promise_has_run_out() {
        let (lease, promised) = promising_leader();
        lease.write().update_from_raft(None, None);
        let pg = Arc::new(tokio::sync::Mutex::new(ModelPg::default()));
        let ended = |calls: Vec<String>| calls.iter().any(|c| c == "terminate_client_backends");

        tick(&pg, &lease, &mut 0, &mut None).await;
        assert!(pg.lock().await.is_readonly(), "left writes open");
        assert!(!ended(pg.lock().await.calls()), "broke its word");

        tokio::time::sleep(promised).await;
        tick(&pg, &lease, &mut 0, &mut None).await;
        assert!(ended(pg.lock().await.calls()), "left the sessions writing");
    }

    #[tokio::test]
    async fn an_expired_lease_fences_a_writable_primary() {
        let (pg, lease) = expired_lease_over(ModelPg::default());
        let mut failures = 0;
        let exposures = lease.read().exposures();

        let stopped = tick(&pg, &lease, &mut failures, &mut None).await;

        assert!(!stopped, "one fence attempt must not stop the loop");
        assert_ne!(
            lease.read().exposures(),
            exposures,
            "released commits and kept no record of it"
        );
        let (readonly, calls) = {
            let guard = pg.lock().await;
            (guard.is_readonly(), guard.calls())
        };
        assert!(
            readonly,
            "an expired lease left PostgreSQL writable: {calls:?}"
        );
        assert!(
            calls.contains(&"terminate_client_backends".to_string()),
            "fenced but left existing sessions writing: {calls:?}"
        );
        assert_eq!(failures, 0, "a successful fence must reset the count");
    }

    #[tokio::test]
    async fn a_tick_traces_the_write_state_it_leaves() {
        // The trace checker reads writability after the tick acts: a closed
        // fence is a writable edge down, not a writable primary.
        let (pg, lease) = expired_lease_over(ModelPg::default());
        let mut traced = None;

        tick(&pg, &lease, &mut 0, &mut traced).await;

        assert_eq!(
            traced,
            Some(SpecEvent::Writes {
                writable: Some(false),
                lease_valid: false,
                lease_leader: false,
            })
        );
    }

    #[tokio::test]
    async fn a_fence_that_cannot_land_escalates_to_shutdown() {
        // The RW-4 tail: a node that lost write authority and cannot give it
        // up stops being a process.
        let (pg, lease) = expired_lease_over(ModelPg {
            fails: Some(ModelOp::SetReadonly),
            ..ModelPg::default()
        });
        let mut failures = 0;

        let mut ticks = 0;
        let mut stopped = false;
        while ticks < FENCE_FAILURE_SHUTDOWN_THRESHOLD * 2 {
            ticks += 1;
            if tick(&pg, &lease, &mut failures, &mut None).await {
                stopped = true;
                break;
            }
        }

        assert!(
            stopped,
            "a fence that never lands must eventually stop the loop"
        );
        assert_eq!(
            ticks, FENCE_FAILURE_SHUTDOWN_THRESHOLD,
            "escalated after {ticks} failures, not the declared threshold"
        );
        assert!(
            !pg.lock().await.is_readonly(),
            "the model was supposed to refuse the fence"
        );
    }

    /// Whether a server that refuses every fence, or takes it, is still there
    /// once the fence has ended.
    async fn outlives_the_fence(refuses: bool, stopped: impl Future<Output = ()> + Send) -> bool {
        let (pg, lease) = expired_lease_over(ModelPg {
            fails: refuses.then_some(ModelOp::SetReadonly),
            ..ModelPg::default()
        });
        assert_eq!(run(pg.clone(), lease, stopped).await.is_err(), refuses);
        pg.lock().await.has_postmaster
    }

    #[tokio::test(start_paused = true)]
    async fn no_server_outlives_the_fence() {
        let stopped = tokio::time::sleep(Duration::from_secs(6));
        assert!(!outlives_the_fence(false, stopped).await, "not stopped");
        let never = std::future::pending();
        assert!(!outlives_the_fence(true, never).await, "not fenced");
    }

    #[tokio::test]
    async fn one_recovered_fence_clears_the_escalation_count() {
        // Otherwise transient failures accumulate across unrelated outages and
        // take the node down on the fifth over its lifetime.
        let (pg, lease) = expired_lease_over(ModelPg {
            fails: Some(ModelOp::SetReadonly),
            ..ModelPg::default()
        });
        let mut failures = 0;
        for _ in 0..FENCE_FAILURE_SHUTDOWN_THRESHOLD - 1 {
            tick(&pg, &lease, &mut failures, &mut None).await;
        }
        assert_eq!(failures, FENCE_FAILURE_SHUTDOWN_THRESHOLD - 1);

        pg.lock().await.fails = None;
        let stopped = tick(&pg, &lease, &mut failures, &mut None).await;

        assert!(!stopped);
        assert_eq!(failures, 0, "consecutive-failure count did not reset");
        assert!(pg.lock().await.is_readonly());
    }

    #[tokio::test]
    async fn an_expired_lease_leaves_a_standby_alone() {
        // A standby cannot accept writes whatever the default says, so there
        // is nothing to fence and no escalation is owed.
        let (pg, lease) = expired_lease_over(ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        });
        let mut failures = 0;

        let stopped = tick(&pg, &lease, &mut failures, &mut None).await;

        assert!(!stopped, "fenced a standby into shutdown");
        assert_eq!(
            pg.lock().await.calls(),
            vec!["probe_role_and_readonly"],
            "did more than probe"
        );
    }

    /// Its node was deposed and elected again before a tick saw its lease gone,
    /// and whoever led in between may still take writes.
    #[tokio::test]
    async fn a_primary_left_open_is_closed_in_the_hold_down_of_a_later_term() {
        let mut lease = LeaseState::new().leading(3);
        for (term, closes) in [(3, false), (5, true)] {
            lease.update_from_raft(Some(term), Some(lease.now()));
            let shared = Arc::new(parking_lot::RwLock::new(lease));
            let pg = Arc::new(tokio::sync::Mutex::new(ModelPg::default()));
            tick(&pg, &shared, &mut 0, &mut None).await;
            assert_eq!(pg.lock().await.is_readonly(), closes, "term {term}");
            lease = Arc::into_inner(shared).unwrap().into_inner();
        }
    }

    #[tokio::test]
    async fn a_valid_lease_never_opens_writes() {
        // Opening is the reconciler's, under the supervisor lock.
        let mut lease = LeaseState::new().leading(1);
        lease.update_from_raft(Some(1), Some(lease.now()));
        let lease = Arc::new(parking_lot::RwLock::new(lease));
        let pg = Arc::new(tokio::sync::Mutex::new(
            ModelPg::default().starting_readonly(),
        ));

        tick(&pg, &lease, &mut 0, &mut None).await;

        assert!(pg.lock().await.is_readonly(), "the fence opened writes");
    }

    #[tokio::test]
    async fn a_node_with_no_postmaster_is_not_assumed_writable() {
        // With no server, "assume writable" fences nothing five times over and
        // shuts the node down for a split-brain it cannot be in.
        let pg = Arc::new(tokio::sync::Mutex::new(ModelPg {
            has_postmaster: false,
            ..ModelPg::default()
        }));
        assert_eq!(
            probe(&pg).await,
            (None, Some(false)),
            "no socket serves a write"
        );
    }

    #[test]
    fn the_action_matrix() {
        assert_eq!(action(false, true, Some(false)), FenceAction::Close);
        assert_eq!(
            action(false, true, None),
            FenceAction::Close,
            "a failed probe (fail-closed) must still fence"
        );
        // Default already read-only but still a primary: a bypassing session
        // can commit past it, so eviction repeats every tick.
        assert_eq!(
            action(false, false, Some(false)),
            FenceAction::TerminateBypassers
        );
        assert_eq!(action(false, false, Some(true)), FenceAction::None);
        for writable in [false, true] {
            for in_recovery in [Some(false), Some(true), None] {
                assert_eq!(action(true, writable, in_recovery), FenceAction::None);
            }
        }
    }

    #[test]
    fn an_unreachable_server_is_not_a_split_brain_signal() {
        assert!(!failure_is_split_brain_risk(
            &pgbattery_core::Error::PostgresNotReady(
                "local PostgreSQL did not answer: connection refused".to_string()
            )
        ));
    }

    #[test]
    fn a_server_that_refused_to_go_read_only_is_a_split_brain_signal() {
        assert!(failure_is_split_brain_risk(
            &pgbattery_core::Error::Postgres(
                "read-only fence verification failed: expected true, got false".to_string()
            )
        ));
    }

    #[test]
    fn a_quiet_fence_reapplication_is_not_reported_as_severing_sessions() {
        assert!(!severed_sessions("0\n"));
        assert!(severed_sessions("3"));
        assert!(severed_sessions("garbled"));
    }
}
