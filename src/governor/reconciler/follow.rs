//! Promote when this node leads; follow the leader otherwise.
//!
//! Both directions are idempotent at the supervisor, so a pass calls them
//! unconditionally and a missed wakeup heals on the next pass.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use tracing::{error, info};

use super::replication::{peer_voter_names, sync_standby_list};
use crate::governor::SharedLeaseState;
use crate::governor::fence::{TICK_SQL_BUDGET, log_termination};
use crate::governor::pg_control::PgControl;
use crate::governor::state_machine::{ClusterState, NodeId, TimelineClaim, TimelineTerms};
use crate::observability::spec_trace::{self, SpecEvent};
use crate::supervisor::{Followed, Timelines};

/// What a leader whose standby must promote does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PromotionStep {
    /// Commit a claim on this timeline; promote on a later pass.
    Claim(u32),
    /// This term's claim is committed and the directory can still land on it.
    Promote(u32),
}

/// A term promotes onto its own committed claim. Anything else needs a new
/// one, past every timeline the cluster claimed and every one this directory
/// holds a history file for, since `PostgreSQL` lands one past the latter.
pub(super) fn promotion_step(
    newest: Option<TimelineClaim>,
    term: u64,
    newest_history: u32,
) -> PromotionStep {
    match newest {
        Some(claim) if claim.term == term && newest_history < claim.timeline => {
            PromotionStep::Promote(claim.timeline)
        }
        _ => PromotionStep::Claim(
            newest
                .map_or(0, |claim| claim.timeline)
                .max(newest_history)
                .saturating_add(1),
        ),
    }
}

/// Whether a primary on `timeline` may take writes: only on the newest claim.
///
/// The vote gate orders timelines first, which is sound only while every
/// acknowledged write is on the newest one. A leader re-elected over a
/// primary it never demoted would otherwise write on an older timeline than
/// one another promotion has since claimed.
pub(super) const fn on_claimed_timeline(terms: TimelineTerms, timeline: u32) -> bool {
    match terms {
        TimelineTerms {
            claimed: true,
            newest: Some(claim),
        } => claim.timeline == timeline,
        _ => true,
    }
}

/// What a promotion pass did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Promotion {
    /// Whether `PostgreSQL` is primary after the pass (`None` when
    /// unprobeable). The promotion watchdog reads it.
    pub primary: Option<bool>,
    /// The timeline this pass promoted from, if it did.
    pub from: Option<u64>,
    /// What the promotion still waits on.
    pub pending: Option<Pending>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Pending {
    /// This long until the deposed leader's lease has expired.
    HoldDown(Duration),
    /// The log's claim on this timeline.
    Claim(u32),
}

/// One `pg_is_in_recovery()` probe: `Some(true)` primary, `Some(false)`
/// standby, `None` unprobeable. A `PostgreSQL` that has not reached a
/// consistent recovery state refuses connections, so `None` is the wedge's
/// own signature and must not collapse into "standby".
async fn observe_pg_primary<P: PgControl>(pg: &P) -> Option<bool> {
    match pg.is_in_recovery().await {
        Ok(false) => Some(true),
        Ok(true) => Some(false),
        Err(_) => None,
    }
}

/// How long the deposed leader's lease may still be valid, or `None` once it
/// has provably expired. The anchor is the term advance on the lease clock; an
/// anchor in the future reads as zero elapsed, so it defers rather than
/// releases.
pub(crate) fn promotion_lease_holddown(
    failover_started_at: Option<Instant>,
    now: Instant,
    lease: Duration,
) -> Option<Duration> {
    let elapsed = now
        .checked_duration_since(failover_started_at?)
        .unwrap_or(Duration::ZERO);
    (elapsed < lease).then_some(elapsed)
}

/// Promote, if every gate allows, onto the timeline this term claimed.
///
/// Holding enough WAL is not checked here: the voters that elected this node
/// each compared its position with their own (`network::vote_lsn_gate`), and
/// nothing has written since.
pub(super) async fn promote_local_postgres<P: PgControl>(
    pg: &mut P,
    cluster_state: &Arc<RwLock<ClusterState>>,
    lease: &SharedLeaseState,
    node_id: NodeId,
    timelines: TimelineTerms,
    term: u64,
) -> Promotion {
    let observed = observe_pg_primary(&*pg).await;
    let stay = Promotion {
        primary: observed,
        from: None,
        pending: None,
    };
    // Already primary: skip the `pg_controldata` shell-out on every pass.
    if observed == Some(true) {
        return stay;
    }
    // Not knowing our own role is a reason not to promote.
    if observed.is_none() {
        error!("Could not read local recovery state — refusing promotion (fail-closed)");
        metrics::counter!("pgbattery_promotion_role_probe_failures").increment(1);
        return stay;
    }
    info!("This node is now the leader");
    let from = match pg.verify_promotion_safe().await {
        Ok(timeline) => timeline.timeline_id,
        Err(e) => {
            error!(error = %e, "Promotion safety check failed - potential split-brain");
            error!("Manual intervention required. Check pg_controldata on all nodes.");
            return stay;
        }
    };
    info!(timeline_id = from, "Timeline check passed");
    // Winning the election does not prove the deposed leader's lease expired:
    // the election timeout is shorter than the lease. Hold until one lease
    // after the term advance; the next pass re-checks. The claim waits too:
    // the deposed primary writes on its timeline until then.
    let (anchor, now) = {
        let mut lease = lease.write();
        (lease.promotion_anchor(), lease.now())
    };
    let lease_duration = crate::governor::DEFAULT_LEASE_DURATION;
    if let Some(elapsed) = promotion_lease_holddown(Some(anchor), now, lease_duration) {
        info!(
            elapsed_ms = elapsed.as_millis(),
            lease_ms = lease_duration.as_millis(),
            "Holding promotion until the deposed leader's lease has expired"
        );
        metrics::counter!("pgbattery_promotion_lease_holddowns").increment(1);
        return Promotion {
            pending: Some(Pending::HoldDown(lease_duration.saturating_sub(elapsed))),
            ..stay
        };
    }

    let claimed = if timelines.claimed {
        let newest_history = match pg.newest_timeline_history().await {
            Ok(newest) => newest,
            Err(e) => {
                error!(error = %e, "Could not read this directory's timeline history; not promoting");
                return stay;
            }
        };
        match promotion_step(timelines.newest, term, newest_history) {
            PromotionStep::Claim(timeline) => {
                info!(
                    timeline,
                    term, "Claiming the timeline this promotion will create"
                );
                return Promotion {
                    pending: Some(Pending::Claim(timeline)),
                    ..stay
                };
            }
            PromotionStep::Promote(timeline) => {
                if let Err(e) = pg.prepare_promotion_onto(timeline).await {
                    error!(error = %e, timeline, "Could not prepare the claimed timeline; not promoting");
                    return stay;
                }
                Some(timeline)
            }
        }
    } else {
        None
    };

    // Promotion installs the list steady state would choose for this voter
    // set, so the node is never writable under the previous term's list.
    let sync_standby_names = {
        let peers = peer_voter_names(&cluster_state.read().voter_ids, node_id);
        sync_standby_list(&peers)
    };
    match pg.promote(&sync_standby_names).await {
        Ok(()) => {
            let total_secs = now.duration_since(anchor).as_secs_f64();
            metrics::histogram!("pgbattery_failover_total_seconds").record(total_secs);
            info!(total_secs, timeline = ?claimed, "Failover total duration recorded");
            // The anchor stays for the open, which re-checks it and spends it.
            Promotion {
                primary: Some(true),
                from: Some(from),
                pending: None,
            }
        }
        Err(e) => {
            error!(error = %e, "Failed to promote");
            stay
        }
    }
}

/// Keep a leading primary off any timeline but the newest claim: put it
/// back into recovery, so its next promotion claims a new one. Returns
/// whether it is still a primary that may open. `promoted_from` is the
/// timeline this pass promoted from, traced with the one it landed on.
pub(super) async fn hold_to_claimed_timeline<P: PgControl>(
    pg: &mut P,
    timelines: TimelineTerms,
    promoted_from: Option<u64>,
) -> Option<bool> {
    let read = pg.timeline().await;
    if let Some(from) = promoted_from {
        let onto = read.as_ref().ok().copied();
        spec_trace::record(SpecEvent::Promotion { from, onto });
    }
    let timeline = match read {
        Ok(timeline) => timeline,
        Err(e) => {
            error!(error = %e, "Could not read this primary's timeline; not opening it");
            return None;
        }
    };
    if on_claimed_timeline(timelines, timeline) {
        return Some(true);
    }
    error!(
        timeline,
        claimed = ?timelines.newest,
        "This primary is not on the newest claimed timeline; restarting it in recovery"
    );
    metrics::counter!("pgbattery_primary_off_claimed_timeline").increment(1);
    match pg.restart_in_recovery().await {
        Ok(()) => Some(false),
        Err(e) => {
            error!(error = %e, "Restart in recovery failed");
            None
        }
    }
}

/// Fence only a node that may be a writable primary. A confirmed standby
/// takes no writes, and terminating its backends would evict hot-standby
/// readers every pass. A node with no postmaster has nothing to fence, and a
/// fence that can only fail would keep a standby that will not open from ever
/// reaching the repair that fixes it.
const fn should_fence_before_demote(has_postmaster: bool, in_recovery: Option<bool>) -> bool {
    has_postmaster && !matches!(in_recovery, Some(true))
}

/// A stopped standby the committed Track B record awaits stays stopped: the
/// orchestrator rejoins it, and an auto-start races that with binaries for a
/// major the primary may no longer run.
const fn leaves_stopped_standby(awaits_rejoin: bool, has_postmaster: bool) -> bool {
    awaits_rejoin && !has_postmaster
}

/// Follow `leader_addr`, fencing first when local `PostgreSQL` may be a
/// writable primary. Failures are logged; the next pass retries. `Deferred`
/// when there is nothing to follow there yet.
///
/// The fence comes before the demote's stop, rewind and start: the read-only
/// default plus terminating client backends stops an open transaction or a
/// `BEGIN READ WRITE` from committing WAL the rewind then discards.
pub(super) async fn demote_to_leader<P: PgControl>(
    pg: &mut P,
    leader_addr: SocketAddr,
    awaits_rejoin: bool,
    terms: crate::supervisor::FollowTerms,
) -> Followed {
    // Logged once per upgrade so the pass cadence does not flood the log.
    static REJOIN_SKIP_LOGGED: std::sync::atomic::AtomicBool =
        std::sync::atomic::AtomicBool::new(false);

    if leaves_stopped_standby(awaits_rejoin, pg.has_postmaster()) {
        if !REJOIN_SKIP_LOGGED.swap(true, std::sync::atomic::Ordering::Relaxed) {
            info!(
                %leader_addr,
                "Upgrade record lists this standby: leaving it stopped for the \
                 upgrade orchestrator (further skips not logged)"
            );
        }
        return Followed::Settled;
    }
    if !awaits_rejoin {
        REJOIN_SKIP_LOGGED.store(false, std::sync::atomic::Ordering::Relaxed);
    }
    if should_fence_before_demote(pg.has_postmaster(), pg.is_in_recovery().await.ok()) {
        if let Err(e) = pg.set_readonly(true).await {
            metrics::counter!("pgbattery_demote_fence_failures").increment(1);
            error!(error = %e, "Failed to fence before following the leader - aborting demote");
            return Followed::Settled;
        }
        log_termination(
            tokio::time::timeout(TICK_SQL_BUDGET, pg.terminate_client_backends()).await,
        );
    }
    let followed = pg.demote(leader_addr, terms).await.unwrap_or_else(|e| {
        metrics::counter!("pgbattery_demote_apply_failures").increment(1);
        error!(error = %e, "Failed to configure standby for new leader");
        Followed::Settled
    });
    if let Followed::Moved(Timelines { local, leader }) = followed {
        spec_trace::record(SpecEvent::Follow { local, leader });
    }
    followed
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;
    use crate::governor::lease::LeaseState;
    use crate::governor::pg_control::{ModelOp, ModelPg};

    const LEASE: Duration = Duration::from_secs(2);

    /// A deposed leader's lease long since expired.
    fn fixtures(model: ModelPg) -> (ModelPg, Arc<RwLock<ClusterState>>, SharedLeaseState) {
        let mut lease = LeaseState::new();
        let spent = lease
            .now()
            .checked_sub(crate::governor::DEFAULT_LEASE_DURATION * 2);
        lease.set_failover_anchor(spent);
        (
            model,
            Arc::new(RwLock::new(ClusterState::default())),
            Arc::new(RwLock::new(lease)),
        )
    }

    fn standby() -> ModelPg {
        ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        }
    }

    const TERM: u64 = 3;

    /// A promotion below the feature level that claims timelines.
    async fn unclaimed(
        pg: &mut ModelPg,
        cluster: &Arc<RwLock<ClusterState>>,
        lease: &SharedLeaseState,
    ) -> Option<bool> {
        let terms = TimelineTerms {
            claimed: false,
            newest: None,
        };
        promote_local_postgres(pg, cluster, lease, 1, terms, TERM)
            .await
            .primary
    }

    async fn claiming(pg: &mut ModelPg, newest: Option<TimelineClaim>) -> Promotion {
        let (_, cluster, lease) = fixtures(ModelPg::default());
        let terms = TimelineTerms {
            claimed: true,
            newest,
        };
        promote_local_postgres(pg, &cluster, &lease, 1, terms, TERM).await
    }

    const fn claim(term: u64, timeline: u32) -> TimelineClaim {
        TimelineClaim { term, timeline }
    }

    /// No promotion creates a timeline the log has not claimed for it.
    #[tokio::test]
    async fn a_standby_claims_its_timeline_before_promoting() {
        let mut pg = standby();
        let promotion = claiming(&mut pg, None).await;
        assert_eq!(
            promotion,
            Promotion {
                primary: Some(false),
                from: None,
                pending: Some(Pending::Claim(2))
            }
        );
        assert!(!pg.calls().iter().any(|c| c.starts_with("promote(")));
    }

    #[tokio::test]
    async fn this_terms_claim_is_promoted_onto() {
        let mut pg = standby();
        let promotion = claiming(&mut pg, Some(claim(TERM, 6))).await;
        assert_eq!((promotion.primary, promotion.from), (Some(true), Some(1)));
        assert_eq!(pg.current_timeline(), 6, "{:?}", pg.calls());
    }

    /// An older term's claim may have been promoted onto by a node now gone:
    /// reusing its number would make two branches one timeline.
    #[tokio::test]
    async fn an_older_terms_claim_is_never_reused() {
        let mut pg = standby();
        assert_eq!(
            claiming(&mut pg, Some(claim(TERM - 1, 4))).await.pending,
            Some(Pending::Claim(5))
        );
        let mut ahead = standby().on_timeline(7);
        assert_eq!(
            claiming(&mut ahead, Some(claim(TERM, 6))).await.pending,
            Some(Pending::Claim(8))
        );
    }

    /// A leader re-elected over a primary it never demoted, after another
    /// term claimed a later timeline: it must not take writes on the older
    /// one, which the vote gate would rank below the later one's leftovers.
    #[tokio::test]
    async fn a_primary_behind_the_newest_claim_goes_back_into_recovery() {
        let behind = TimelineTerms {
            claimed: true,
            newest: Some(claim(TERM - 1, 4)),
        };
        let mut pg = ModelPg::default().on_timeline(3);
        assert_eq!(
            hold_to_claimed_timeline(&mut pg, behind, None).await,
            Some(false)
        );
        assert!(pg.calls().contains(&"restart_in_recovery".to_string()));

        let mut on_it = ModelPg::default().on_timeline(4);
        assert_eq!(
            hold_to_claimed_timeline(&mut on_it, behind, None).await,
            Some(true)
        );
        let unclaimed = TimelineTerms {
            claimed: true,
            newest: None,
        };
        let mut fresh = ModelPg::default();
        assert_eq!(
            hold_to_claimed_timeline(&mut fresh, unclaimed, None).await,
            Some(true)
        );
    }

    /// M1: an anchor nobody stamped (a snapshot install wiped it, or a path
    /// that never anchored) must hold for a lease, not read as long expired.
    #[tokio::test]
    async fn a_promotion_with_no_anchor_holds_for_a_lease() {
        let (mut pg, cluster, lease) = fixtures(standby());
        lease.write().set_failover_anchor(None);
        assert_eq!(unclaimed(&mut pg, &cluster, &lease).await, Some(false));
        assert!(
            !pg.calls().iter().any(|c| c.starts_with("promote(")),
            "promoted on an unknown anchor: {:?}",
            pg.calls()
        );
    }

    #[tokio::test]
    async fn a_primary_is_left_alone() {
        let (mut pg, cluster, lease) = fixtures(ModelPg::default());
        assert_eq!(unclaimed(&mut pg, &cluster, &lease).await, Some(true));
        assert_eq!(pg.calls(), vec!["is_in_recovery"], "did more than probe");
    }

    #[tokio::test]
    async fn a_standby_is_promoted_after_its_safety_check() {
        let (mut pg, cluster, lease) = fixtures(standby());
        assert_eq!(unclaimed(&mut pg, &cluster, &lease).await, Some(true));
        let calls = pg.calls();
        let verify = calls.iter().position(|c| c == "verify_promotion_safe");
        let promote = calls.iter().position(|c| c.starts_with("promote("));
        assert!(
            verify.is_some() && promote.is_some() && verify < promote,
            "{calls:?}"
        );
    }

    #[tokio::test]
    async fn promotion_installs_the_sync_list_of_the_current_voter_set() {
        // RW-2: an empty list made the new primary acknowledge commits no
        // standby held until the next replication pass.
        let (mut pg, cluster, lease) = fixtures(standby());
        cluster.write().voter_ids = [1, 2, 3].into_iter().collect();
        unclaimed(&mut pg, &cluster, &lease).await;
        assert!(
            pg.calls()
                .contains(&"promote(FIRST 1 (pgbattery_node_2, pgbattery_node_3))".to_string()),
            "promoted under the wrong sync list: {:?}",
            pg.calls()
        );
    }

    #[tokio::test]
    async fn a_lone_voter_promotes_without_a_sync_list() {
        let (mut pg, cluster, lease) = fixtures(standby());
        cluster.write().voter_ids = std::collections::HashSet::from([1]);
        unclaimed(&mut pg, &cluster, &lease).await;
        assert!(
            pg.calls().contains(&"promote()".to_string()),
            "{:?}",
            pg.calls()
        );
    }

    #[tokio::test]
    async fn a_failed_safety_check_blocks_the_promotion() {
        let (mut pg, cluster, lease) = fixtures(ModelPg {
            fails: Some(ModelOp::VerifyPromotionSafe),
            ..standby()
        });
        assert_eq!(unclaimed(&mut pg, &cluster, &lease).await, Some(false));
        assert!(!pg.calls().iter().any(|c| c.starts_with("promote(")));
    }

    #[tokio::test]
    async fn a_promotion_that_fails_reports_a_standby() {
        let (mut pg, cluster, lease) = fixtures(ModelPg {
            fails: Some(ModelOp::Promote),
            ..standby()
        });
        assert_eq!(unclaimed(&mut pg, &cluster, &lease).await, Some(false));
    }

    #[tokio::test]
    async fn an_unprobeable_postgres_is_reported_as_unknown_not_as_a_standby() {
        let (mut pg, cluster, lease) = fixtures(ModelPg {
            fails: Some(ModelOp::IsInRecovery),
            ..standby()
        });
        assert_eq!(unclaimed(&mut pg, &cluster, &lease).await, None);
    }

    #[test]
    fn the_holddown_releases_exactly_at_one_lease() {
        let started = Instant::now();
        assert_eq!(promotion_lease_holddown(None, started, LEASE), None);
        assert_eq!(
            promotion_lease_holddown(Some(started), started, LEASE),
            Some(Duration::ZERO)
        );
        let just_short = LEASE.saturating_sub(Duration::from_millis(1));
        assert_eq!(
            promotion_lease_holddown(Some(started), started + just_short, LEASE),
            Some(just_short)
        );
        assert_eq!(
            promotion_lease_holddown(Some(started), started + LEASE, LEASE),
            None
        );
    }

    #[test]
    fn a_future_anchor_defers_rather_than_releases() {
        let now = Instant::now();
        assert_eq!(
            promotion_lease_holddown(Some(now + Duration::from_secs(40)), now, LEASE),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn only_a_possible_primary_is_fenced_before_demote() {
        assert!(!should_fence_before_demote(true, Some(true)));
        assert!(should_fence_before_demote(true, Some(false)));
        assert!(
            should_fence_before_demote(true, None),
            "unknown role fails closed"
        );
        for in_recovery in [Some(true), Some(false), None] {
            assert!(
                !should_fence_before_demote(false, in_recovery),
                "{in_recovery:?}"
            );
        }
    }

    #[test]
    fn a_stopped_standby_is_left_alone_until_rejoined() {
        assert!(leaves_stopped_standby(true, false));
        assert!(!leaves_stopped_standby(true, true));
        assert!(!leaves_stopped_standby(false, false));
        assert!(!leaves_stopped_standby(false, true));
    }
}
