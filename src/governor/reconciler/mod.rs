//! The node reconciler: the one task that brings local `PostgreSQL` in line
//! with this node's Raft role and the committed log.
//!
//! A pass takes the supervisor lock, reads leadership and committed state
//! after taking it (`View`), and acts: promote or follow the leader, keep the
//! leader's sync list and slots, open writes once the lease and sync
//! durability allow, and level the cutover client fence. What needs the
//! network — Raft proposals, the LSN report, a leadership yield — comes back as
//! `Effect`s run after the lock is released, each under a deadline, so a
//! cluster without quorum cannot wedge the loop. Closing writes is not here:
//! the lease fence (`governor::fence`) closes on its own session and never
//! waits on this lock.

mod clearance;
pub(crate) mod follow;
mod management;
mod opening;
pub(crate) mod replication;
mod succession;
mod voters;

pub(crate) use management::{HttpManagement, Management};
pub use replication::{ReplicaHealth, ReplicaStatus};

use std::collections::{BTreeSet, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use openraft::async_runtime::WatchReceiver as _;
use parking_lot::RwLock;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use self::clearance::Clearance;
use self::follow::Pending;
use self::opening::{ClosedFor, Released, StaysClosed, within_budget};
use self::replication::{
    Replicas, SyncPlan, peer_voter_names, plan_sync_replication, required_sync_standbys,
};
use self::succession::{Attempt, Succession, UNSTEADY, Voter, WITHOUT_PRIMARY, WITHOUT_STANDBYS};
use self::voters::VoterWatch;
use super::SharedLeaseState;
use super::fence::{TICK_SQL_BUDGET, budget_ms};
use super::lease::LONGEST_PROMISE;
use super::network::RaftRpcClient;
use super::pg_control::PgControl;
use super::raft::{FenceState, Governor, MetricsView, Raft, answering};
use super::settlement::{Answer, AskSettled, Judgement, SharedFollowing};
use super::state_machine::{
    ClusterCommand, ClusterState, CutoverPhase, NodeId, PgUpgradeState, TimelineTerms,
};
use super::storage::RedbLogStorage;
use super::transfer::Drain;
use super::voter_change::SharedVoterChange;
use super::wal_positions::SharedWalPositions;
use crate::config::constants::REPLICA_LOST_AFTER;
use crate::observability::spec_trace::{self, SpecEvent};
use crate::supervisor::{
    CommitsWait, Deposal, FollowTerms, Followed, LineageTerm, PostmasterState, Supervisor,
};

/// Pass cadence with nothing to wake it sooner.
const PASS_INTERVAL: Duration = Duration::from_secs(1);

/// Pass cadence, on every node, while the leader's primary has yet to open
/// writes. What it waits on, a standby turning `sync`, has no event, and every
/// tick here is write unavailability after a failover.
const OPENING_INTERVAL: Duration = Duration::from_millis(100);

/// Deadline on every effect. A leader without quorum never commits.
const EFFECT_DEADLINE: Duration = Duration::from_secs(2);

/// An unchanged LSN still reports this often, well inside the leader's
/// `wal_positions::POSITION_FRESHNESS`.
const LSN_HEARTBEAT: Duration = Duration::from_secs(5);

/// Cadence of the LSN probe and the liveness probe, whatever the pass rate.
const PROBE_INTERVAL: Duration = Duration::from_millis(crate::config::REPLICA_CHECK_INTERVAL_MS);

/// Consecutive liveness-probe failures before PG is treated as dead.
const PG_PROBE_FAILURE_THRESHOLD: u32 = 5;

/// Budget for one liveness probe; libpq's `connect_timeout` is half of it.
const PG_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// The Track C client-write fence this node is configured with.
#[derive(Debug, Clone)]
pub(crate) struct ClientFenceConfig {
    pub roles: Vec<String>,
    pub cluster_id: Arc<str>,
    pub awaits_write_authority_from: Option<Arc<str>>,
}

/// What the client-write fence should be, from the committed log plus
/// boot-fence config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WantedClientFence {
    pub fenced: bool,
    pub phase: CutoverPhase,
    pub roles: Vec<String>,
}

impl WantedClientFence {
    /// The fence the committed log plus boot-fence config asks for. A
    /// recipient fenced before any cutover entry has only its configured
    /// roles; a donor sealing gets them from the log.
    pub(crate) fn derive(state: &ClusterState, config: &ClientFenceConfig) -> Self {
        let (holds, _) = Governor::cutover_authority_projection(
            &state.cutover,
            &config.cluster_id,
            config.awaits_write_authority_from.as_deref(),
        );
        let roles = if state.cutover.fenced_app_roles.is_empty() {
            config.roles.clone()
        } else {
            state.cutover.fenced_app_roles.clone()
        };
        Self {
            fenced: !holds,
            phase: state.cutover.phase,
            roles,
        }
    }

    /// A cluster no cutover ever touched, with nothing to fence, is never
    /// probed.
    fn needs_reconcile(&self) -> bool {
        self.phase != CutoverPhase::Idle || (self.fenced && !self.roles.is_empty())
    }
}

/// Bring the DDL freeze and the client-write fence in line with `wanted`.
///
/// Primary only: a standby refuses every REVOKE and every `CREATE EVENT
/// TRIGGER`, and physical replication carries both there. Each move is
/// idempotent and the two are independent (the fence's DDL passes the freeze
/// exempt), so a steady pass writes nothing.
pub(crate) async fn level_client_fence(
    supervisor: &Supervisor,
    wanted: &WantedClientFence,
    cluster_id: &str,
) -> anyhow::Result<()> {
    use crate::commands::upgrade::{client_fence, ddl_freeze};

    let seen = client_fence::observe(supervisor, &wanted.roles, cluster_id).await?;
    if !seen.is_primary {
        return Ok(());
    }
    let want_freeze = ddl_freeze::ddl_should_freeze(wanted.phase);
    if want_freeze && !seen.freeze_installed {
        ddl_freeze::install_ddl_freeze(supervisor).await?;
    } else if !want_freeze && seen.freeze_installed {
        ddl_freeze::remove_ddl_freeze(supervisor).await?;
    }
    match client_fence::fence_action(wanted.fenced, seen.grants) {
        client_fence::FenceAction::Apply => {
            client_fence::apply_client_write_fence(supervisor, &wanted.roles, cluster_id).await?;
            spec_trace::record(SpecEvent::ClientFence { fenced: true });
        }
        client_fence::FenceAction::Lift => {
            // Traced first: a client can write before the call returns.
            spec_trace::record(SpecEvent::ClientFence { fenced: false });
            client_fence::lift_client_write_fence(supervisor, cluster_id).await?;
        }
        client_fence::FenceAction::None => {}
    }
    Ok(())
}

/// What the log says of this node's configured name and boot fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Naming {
    /// Nothing to commit: recorded, or below the level that records it.
    Settled,
    /// The log lacks the name, or a boot fence it can still take; a leader
    /// commits them from its config.
    Due,
    /// The committed name is another, so this node holds no write authority
    /// until its config is corrected.
    Misnamed,
}

impl Naming {
    fn read(state: &ClusterState, config: &ClientFenceConfig) -> Self {
        let admitted = ClusterCommand::NameCluster {
            cluster_id: String::new(),
            awaits_authority_from: None,
        }
        .required_feature_level()
            <= state.feature_level;
        let awaits = config.awaits_write_authority_from.as_deref();
        if state
            .cutover
            .cluster_id
            .as_deref()
            .is_some_and(|named| named != &*config.cluster_id)
        {
            Self::Misnamed
        } else if admitted && state.cutover.needs_naming(&config.cluster_id, awaits) {
            Self::Due
        } else {
            Self::Settled
        }
    }
}

/// This node's Raft role, from one [`MetricsView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    NoLeader,
    Leader,
    /// Following `leader`; `pg_addr` is `None` until membership names it.
    Follower {
        leader: NodeId,
        pg_addr: Option<SocketAddr>,
        mgmt_addr: Option<SocketAddr>,
    },
}

/// What the log says of the primary of this term's leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrimaryRecord {
    /// It opened, so gateways route to it and its leader was cleared.
    Open,
    NotYet,
    /// The cluster is below the feature level that records it.
    Unrecorded,
}

/// Everything a pass decides from, read after the supervisor lock is taken:
/// a demote or a Track B apply can hold it for minutes, and a decision on
/// what was true before the wait acts on a cluster that has moved on.
#[derive(Debug)]
struct View {
    role: Role,
    has_quorum: bool,
    /// `RaftMetrics` membership voters, the yield candidates.
    raft_voters: Vec<NodeId>,
    /// The same as the log state has them.
    voters: HashSet<NodeId>,
    /// Every set of voters that may elect now: those of the committed
    /// membership and of the latest in the log, each half of a joint one by
    /// itself. The sync list has to serve them all, and a majority of each
    /// clears a leader.
    voter_sets: Vec<BTreeSet<NodeId>>,
    /// On a leader, the members that answer its Raft, itself included.
    answering: BTreeSet<NodeId>,
    /// Every committed member, the slot targets.
    members: HashSet<NodeId>,
    follow_terms: FollowTerms,
    /// The committed Track B record: while frozen its orchestrator owns the
    /// primary's postmaster, and a standby it awaits stays stopped.
    pg_upgrade: PgUpgradeState,
    lineage_unrecorded: bool,
    naming: Naming,
    /// This node's current Raft term.
    term: u64,
    primary: PrimaryRecord,
    /// Whether the log says sync is in force. `None` when it does not say, or
    /// says async and may return to sync at any moment.
    committed_sync: Option<bool>,
    client_fence: WantedClientFence,
    timelines: TimelineTerms,
}

impl View {
    fn read(
        node_id: NodeId,
        raft: &Raft,
        cluster_state: &RwLock<ClusterState>,
        client_fence: &ClientFenceConfig,
    ) -> Self {
        let (metrics, answering) = {
            let metrics = raft.metrics();
            let metrics = metrics.borrow_watched();
            (MetricsView::from_metrics(&metrics), answering(&metrics))
        };
        let leader = metrics.current_leader;
        let has_quorum = Governor::has_quorum(&metrics, leader == Some(node_id));
        let raft_voters = metrics.membership_config.voter_ids().collect();
        let voter_sets = metrics.voter_sets();
        let term = metrics.current_term;
        let state = cluster_state.read();
        let role = match leader {
            None => Role::NoLeader,
            Some(id) if id == node_id => Role::Leader,
            Some(id) => Role::Follower {
                leader: id,
                pg_addr: state.nodes.get(&id).map(|n| n.pg_addr),
                mgmt_addr: state.nodes.get(&id).map(|n| n.mgmt_addr),
            },
        };
        let follow_terms = state.follow_terms();
        Self {
            naming: Naming::read(&state, client_fence),
            term,
            primary: if state.primary_term == Some(term) {
                PrimaryRecord::Open
            } else if state.routes_to_leader(term) {
                PrimaryRecord::Unrecorded
            } else {
                PrimaryRecord::NotYet
            },
            role,
            has_quorum,
            raft_voters,
            voters: state.voter_ids.clone(),
            voter_sets,
            answering,
            members: state.nodes.keys().copied().collect(),
            lineage_unrecorded: follow_terms.lineage == LineageTerm::Committed(None),
            follow_terms,
            pg_upgrade: state.pg_upgrade.clone(),
            committed_sync: state.sync_replication_active,
            client_fence: WantedClientFence::derive(&state, client_fence),
            timelines: state.timeline_terms(),
        }
    }

    fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }
}

/// Where a leading primary's write gate stands after a pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteGate {
    /// Out of recovery with writes open, now and after any reload.
    Open,
    /// Waiting on the lease or on sync durability; pass again soon.
    Opening,
    /// Not known this pass: a probe failed, or quorum is gone.
    Unknown,
}

/// Network work a pass asks for, run after the lock is released.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Effect {
    /// Commit whether sync replication is in force.
    CommitSyncMode(bool),
    /// Commit this primary's lineage as the cluster's.
    CommitLineage(u64),
    /// Commit this node's configured name and boot fence as the cluster's.
    NameCluster,
    /// Commit that this leader's primary is open in `term`.
    PrimaryOpened(u64),
    /// Commit the timeline this leader's promotion will create.
    ClaimTimeline { term: u64, timeline: u32 },
    /// Report this node's WAL position to its leader's book.
    ReportLsn { lsn: u64, to: SocketAddr },
    /// Hand leadership to a voter that could acknowledge writes, if there is
    /// one, through this node's own transfer endpoint.
    LookForSuccessor(Succession),
    /// Ask the members where their WAL ends under this leader.
    AskSettled(AskSettled),
}

/// What one pass leaves for the loop.
#[derive(Debug, Default)]
struct Outcome {
    /// The postmaster this node owns exited.
    died: bool,
    /// This leader's `PostgreSQL` was down and did not start.
    start_failed: bool,
    /// A postmaster is running that takes sessions if it is well, so the
    /// liveness probe has something to ask.
    running: bool,
    /// Pass again this soon rather than after `PASS_INTERVAL`: what this node
    /// waits on has no event.
    again_in: Option<Duration>,
    effects: Vec<Effect>,
}

impl Outcome {
    /// Proposals wait for a quorum this leader may not have; without one they
    /// are not asked for.
    fn propose(&mut self, view: &View, effect: Effect) {
        if view.has_quorum {
            self.effects.push(effect);
        }
    }
}

/// When the LSN was last probed, and what was last reported to whom.
#[derive(Debug, Default)]
struct LsnCadence {
    probed_at: Option<Instant>,
    reported: Option<(u64, SocketAddr)>,
    reported_at: Option<Instant>,
}

impl LsnCadence {
    fn probe_due(&mut self, now: Instant) -> bool {
        let due = self
            .probed_at
            .is_none_or(|at| now.duration_since(at) >= PROBE_INTERVAL);
        if due {
            self.probed_at = Some(now);
        }
        due
    }

    /// A moved LSN or a new leader reports at once; an unchanged one on the
    /// heartbeat. A failed report changes nothing here, so the next probe
    /// retries.
    fn report_due(&self, lsn: u64, to: SocketAddr, now: Instant) -> bool {
        self.reported != Some((lsn, to))
            || self
                .reported_at
                .is_none_or(|at| now.duration_since(at) >= LSN_HEARTBEAT)
    }

    const fn reported(&mut self, lsn: u64, to: SocketAddr, now: Instant) {
        self.reported = Some((lsn, to));
        self.reported_at = Some(now);
    }
}

/// The reconciler's own memory: soft state no single probe can re-derive.
pub(crate) struct NodeReconciler {
    node_id: NodeId,
    self_pg_addr: SocketAddr,
    cluster_state: Arc<RwLock<ClusterState>>,
    /// The clock every timing decision here reads, so the hold-down, the
    /// fallback grace and the lease cannot disagree.
    lease: SharedLeaseState,
    client_fence: ClientFenceConfig,
    /// How long without a standby before commits no longer wait for one, where
    /// an operator asked for that.
    async_after: Option<Duration>,
    replicas: Replicas,
    lsn: LsnCadence,
    wal_positions: SharedWalPositions,
    clearance: Clearance,
    /// What was last shown of this primary's commits; `PostgreSQL` is asked
    /// each pass whether it still holds.
    commits_wait: Option<CommitsWait>,
    released: Released,
    closed_for: ClosedFor,
    voter_watch: VoterWatch,
    /// One [`Effect::LookForSuccessor`] at a time.
    succession: Option<JoinHandle<()>>,
    /// Who leads, while a pass is held up by a clone of the one it saw lead.
    raft: Option<Arc<Raft>>,
}

impl std::fmt::Debug for NodeReconciler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeReconciler")
            .field("node_id", &self.node_id)
            .field("replicas", &self.replicas)
            .finish_non_exhaustive()
    }
}

impl NodeReconciler {
    #[allow(
        clippy::too_many_arguments,
        reason = "a node's shared handles, named at its one call site"
    )]
    pub(crate) fn new(
        node_id: NodeId,
        self_pg_addr: SocketAddr,
        cluster_state: Arc<RwLock<ClusterState>>,
        lease: SharedLeaseState,
        client_fence: ClientFenceConfig,
        async_after: Option<Duration>,
        wal_positions: SharedWalPositions,
        voter_change: SharedVoterChange,
        following: SharedFollowing,
    ) -> Self {
        Self {
            node_id,
            self_pg_addr,
            cluster_state,
            lease,
            client_fence,
            async_after,
            replicas: Replicas::default(),
            lsn: LsnCadence::default(),
            wal_positions,
            clearance: Clearance::new(following),
            commits_wait: None,
            released: Released::default(),
            closed_for: ClosedFor::default(),
            voter_watch: VoterWatch::new(voter_change),
            succession: None,
            raft: None,
        }
    }

    /// The end of the leadership that `view` names.
    fn deposal(&self, view: &View) -> Deposal {
        match (&self.raft, view.role) {
            (Some(raft), Role::Follower { leader, .. }) => deposal(raft, view.term, Some(leader)),
            _ => Deposal::never(),
        }
    }

    async fn pass<P: PgControl>(&mut self, pg: &mut P, view: &View) -> Outcome {
        let now = self.lease.read().now();
        let mut out = Outcome::default();
        // The record of what this node gave up ends as it is asked, once the
        // server has all of that again.
        if let Err(e) = pg.given_up().await {
            warn!(error = %e, "Could not look up what this node gave up");
        }
        match pg.postmaster_state() {
            Ok(PostmasterState::Exited { .. }) => {
                out.died = true;
                return out;
            }
            Ok(PostmasterState::Running) => out.running = true,
            // A standby that would not open is left down for the follow
            // below to rewind or rebuild.
            Ok(PostmasterState::NotRunning) => {}
            Err(e) => error!(error = %e, "Failed to check PostgreSQL health"),
        }

        if view.naming == Naming::Misnamed {
            error!(
                configured = %self.client_fence.cluster_id,
                "This cluster committed a different name than this node is configured with; \
                 it holds no write authority until cluster_id is corrected"
            );
        }
        let primary = match view.role {
            Role::NoLeader => {
                debug!("No leader; nothing to follow");
                None
            }
            Role::Leader => self.bring_up_primary(pg, view, &mut out).await,
            Role::Follower {
                leader, pg_addr, ..
            } => {
                match pg_addr {
                    None => warn!(
                        leader,
                        "Leader not in cluster membership yet - deferring follow"
                    ),
                    // Stale or misconfigured membership: following our own
                    // address would stop local PG and rewind it against itself.
                    Some(addr) if addr == self.self_pg_addr => error!(
                        %addr,
                        leader, "Leader address equals own PG address - refusing self-demote"
                    ),
                    Some(addr) => {
                        // Its primary is about to come up, and opens writes
                        // only once a standby streams from it.
                        if self.follow(pg, addr, view).await == Followed::Deferred
                            && view.primary == PrimaryRecord::NotYet
                        {
                            out.again_in = Some(OPENING_INTERVAL);
                        }
                    }
                }
                None
            }
        };
        let (held_for, unsteady_for) = {
            let lease = self.lease.read();
            (lease.held_for(), lease.unsteady_for())
        };
        let opens = primary == Some(true);
        let without = !opens && (out.start_failed || held_for >= WITHOUT_PRIMARY);
        let wanting = without || unsteady_for >= UNSTEADY;
        // An upgrade has the servers stopped for as long as it is frozen.
        if view.is_leader() && wanting && !view.pg_upgrade.frozen {
            let streaming = opens.then(|| self.replicas.streamed_within(WITHOUT_STANDBYS, now));
            let from = self.succession_from(pg, view, streaming).await;
            out.effects.push(Effect::LookForSuccessor(from));
        }

        if !view.is_leader() || view.pg_upgrade.frozen {
            self.look_no_further();
        }
        let required = required_sync_standbys(peer_voter_names(&view.voters, self.node_id).len());
        if view.is_leader() && primary == Some(true) {
            let gate = self.lead(pg, view, now, &mut out).await;
            if gate == WriteGate::Opening {
                out.again_in = Some(OPENING_INTERVAL);
            }
            // Gateways route to this leader only once the log says its
            // primary is open in this term.
            if gate == WriteGate::Open && view.primary == PrimaryRecord::NotYet {
                out.propose(view, Effect::PrimaryOpened(view.term));
            }
            // What a change of voters waits on, a standby's flush, has no
            // event either.
            if self.voter_watch.is_asked() {
                out.again_in = Some(OPENING_INTERVAL);
            }
        } else {
            self.voter_watch.reset();
            self.replicas.reset();
            publish_sync_durability(None, required);
        }
        if view.client_fence.needs_reconcile()
            && let Err(e) = pg
                .level_client_fence(&view.client_fence, &self.client_fence.cluster_id)
                .await
        {
            warn!(error = %e, fenced = view.client_fence.fenced, "Client-write fence reconcile failed; retrying");
        }
        self.report_lsn(&*pg, view, now, &mut out).await;
        out
    }

    /// A follower's side of the pass: take WAL from no older leader, tell this
    /// one where ours ends, and attach to it once it is cleared. An uncleared
    /// one may lack WAL this node has, and following it could discard that.
    ///
    /// A standby that has yet to be consistent confirms nothing to anyone, and
    /// takes no session in which it could be told to leave an older leader.
    async fn follow<P: PgControl>(
        &mut self,
        pg: &mut P,
        leader: SocketAddr,
        view: &View,
    ) -> Followed {
        let term = view.term;
        if follow::leaves_stopped_standby(
            view.pg_upgrade.leaves_stopped(self.node_id),
            pg.has_postmaster(),
        ) {
            // The upgraded primary's data supersedes this node's in the log.
            self.clearance.has_settled(term, Answer::Settled(None));
            return Followed::Settled;
        }
        if !pg.has_yet_to_be_consistent().await
            && !follow::leave_older_leaders(pg, leader, &mut self.commits_wait).await
        {
            return Followed::Deferred;
        }
        // Attaching ends every session of a former leader, to which a follower
        // may still relay. Settling, which the new one waits for, ends none.
        let promised = !self.lease.read().promised_for().is_zero();
        let cleared = view.primary == PrimaryRecord::Open || self.clearance.may_attach(term);
        if cleared && !promised {
            let deposed = self.deposal(view);
            return follow::demote_to_leader(pg, leader, view.follow_terms, deposed).await;
        }
        if !pg.has_postmaster()
            && let Err(e) = pg.start().await
        {
            warn!(error = %e, "Could not start this standby to tell the leader what it holds");
        }
        self.clearance.settle(&*pg, leader, term).await;
        Followed::Deferred
    }

    /// A leader's side of the pass: start its `PostgreSQL`, promote it onto a
    /// claimed timeline, and keep it off any other. Returns whether it is a
    /// primary that may open (`None` when unprobeable).
    async fn bring_up_primary<P: PgControl>(
        &mut self,
        pg: &mut P,
        view: &View,
        out: &mut Outcome,
    ) -> Option<bool> {
        // A leader whose PostgreSQL is not running brings it up, born fenced;
        // while an upgrade is frozen its orchestrator owns it.
        if !pg.has_postmaster() && !view.pg_upgrade.frozen {
            self.lease.write().expose();
            if let Err(e) = pg.start().await {
                warn!(error = %e, "Leader could not start its PostgreSQL");
                out.start_failed = true;
            }
        }
        if view.naming == Naming::Due {
            out.propose(view, Effect::NameCluster);
        }
        if view.primary != PrimaryRecord::Open {
            let cleared = self.cleared_to_open(pg, view, out).await;
            let term = view.term;
            out.effects
                .push(Effect::AskSettled(AskSettled { term, cleared }));
            if !cleared {
                return Some(false);
            }
        }
        let promotion = follow::promote_local_postgres(
            pg,
            &self.cluster_state,
            &self.lease,
            self.node_id,
            view.timelines,
            view.term,
        )
        .await;
        match promotion.pending {
            Some(Pending::HoldDown(left)) => out.again_in = Some(left),
            Some(Pending::Claim(timeline)) => {
                let term = view.term;
                out.propose(view, Effect::ClaimTimeline { term, timeline });
            }
            None => {}
        }
        let primary = if promotion.primary == Some(true) && !view.pg_upgrade.frozen {
            follow::hold_to_claimed_timeline(pg, view.timelines, promotion.from).await
        } else {
            promotion.primary
        };
        if primary == Some(true) && view.lineage_unrecorded {
            match pg.system_identifier().await {
                Ok(Some(id)) => out.propose(view, Effect::CommitLineage(id)),
                Ok(None) => {}
                Err(e) => {
                    warn!(error = %e, "Could not read this primary's lineage to commit it");
                }
            }
        }
        primary
    }

    /// Whether this leader's primary may open: a majority of voters take WAL
    /// from no older leader, and this node has all of theirs. While one holds
    /// more, leadership goes there: of several to the one that brings the best
    /// service, and of equals to the one that holds the most.
    ///
    /// Only once nobody is left to hear from, or the hold-down is over: before
    /// that a deposed primary's own tail, which no other voter has, would take
    /// leadership back from a node about to be cleared.
    async fn cleared_to_open<P: PgControl>(
        &mut self,
        pg: &P,
        view: &View,
        out: &mut Outcome,
    ) -> bool {
        let (node, addr) = (self.node_id, self.self_pg_addr);
        let before = self.clearance.is_cleared(view.term);
        let judgement = self.clearance.judge(pg, node, addr, view).await;
        self.voter_watch.only_accept(&self.clearance.let_go());
        if judgement == Some(Judgement::Cleared) {
            if !before {
                self.look_no_further();
            }
            return true;
        }
        if let Some((change, asked)) = self.voter_watch.asked_in(view.term) {
            let own = pg.wal_end().await.ok().flatten();
            let voters = view.raft_voters.iter().copied();
            let others: Vec<NodeId> = voters.filter(|id| *id != node).collect();
            self.clearance.stay_closed(change, &asked, own, &others);
        }
        self.closed_for.note(Some(StaysClosed::NotCleared));
        out.again_in = Some(OPENING_INTERVAL);
        let held = !self.lease.write().hold_down_left(view.term).is_zero();
        if let Some(Judgement::Waiting { ahead, to_hear }) = judgement
            && !(to_hear && held)
        {
            // Not each of them could win, or be followed: this one may lead
            // because the one ahead could not serve.
            if !ahead.is_empty() {
                out.effects.push(Effect::LookForSuccessor(Succession {
                    others: ahead,
                    ..self.succession_from(pg, view, None).await
                }));
            }
        }
        false
    }

    /// End a search for a successor whose reason is gone. By what it has heard, it
    /// would still hand over. Not for a pass that cannot tell how this node
    /// stands: a server that answers now and then would end every search.
    fn look_no_further(&mut self) {
        if let Some(search) = self.succession.take() {
            search.abort();
        }
    }

    /// What this leader knows, to look for a voter that does better. From it
    /// `streaming` stream: `None` if it has no primary.
    async fn succession_from<P: PgControl>(
        &self,
        pg: &P,
        view: &View,
        streaming: Option<BTreeSet<NodeId>>,
    ) -> Succession {
        let holds = tokio::time::timeout(EFFECT_DEADLINE, pg.holds()).await;
        let state = self.cluster_state.read();
        let voters = view.raft_voters.iter().filter_map(|id| {
            let node = state.nodes.get(id)?;
            let voter = Voter {
                raft: node.raft_addr,
                postgres: node.pg_addr,
            };
            Some((*id, voter))
        });
        let others = view.raft_voters.iter().copied();
        Succession {
            lineage: state.lineage,
            leader: self.node_id,
            voter_sets: view.voter_sets.clone(),
            voters: voters.collect(),
            others: others.filter(|id| *id != self.node_id).collect(),
            streaming,
            holds: holds.ok().flatten(),
            steady: self.lease.read().unsteady_for() < UNSTEADY,
        }
    }

    /// The leader's duties over its primary: slots, the sync list, and
    /// opening writes. Returns whether writes are still waiting to open.
    async fn lead<P: PgControl>(
        &mut self,
        pg: &P,
        view: &View,
        now: Instant,
        out: &mut Outcome,
    ) -> WriteGate {
        let targets: Vec<NodeId> = view
            .members
            .iter()
            .copied()
            .filter(|id| *id != self.node_id)
            .collect();
        self.replicas.sweep_slots_if_due(pg, &targets, now).await;

        let peers = peer_voter_names(&view.voters, self.node_id).len();
        let required = required_sync_standbys(peers);
        let stats = match tokio::time::timeout(TICK_SQL_BUDGET, pg.get_replication_stats()).await {
            Ok(Ok(stats)) => stats,
            Ok(Err(e)) => {
                warn!(error = %e, "Could not read pg_stat_replication; sync list unchanged");
                publish_sync_durability(None, required);
                return WriteGate::Unknown;
            }
            Err(_) => {
                warn!(
                    budget_ms = budget_ms(),
                    "pg_stat_replication exceeded its budget"
                );
                publish_sync_durability(None, required);
                return WriteGate::Unknown;
            }
        };
        let committed_async = view.committed_sync == Some(false);
        let durability = self.voter_watch.plan(
            self.node_id,
            &view.voter_sets,
            view.term,
            &stats,
            committed_async,
        );
        let quorum = &durability.quorum;
        let required = quorum.required;
        let counted = if required == 0 {
            view.voters.clone()
        } else {
            quorum.standbys.iter().copied().collect()
        };
        let streaming = self.replicas.observe(
            &stats,
            &view.members,
            &counted,
            now,
            self.async_after.unwrap_or(REPLICA_LOST_AFTER),
        );
        let held_for = self.lease.read().held_for();
        let in_grace = self.async_after.is_none_or(|after| held_for < after);
        let (plan, degraded) = if durability.stays_async {
            (SyncPlan::AsyncFallback, true)
        } else {
            plan_sync_replication(peers, streaming, view.has_quorum, in_grace)
        };
        self.replicas.record_rpo(degraded);
        let list = match plan {
            SyncPlan::FullList => quorum.list(),
            SyncPlan::AsyncFallback => String::new(),
        };
        let active = !list.is_empty();
        // An emptied list waits for async to be committed: a rewind budgets on
        // the committed mode, so acknowledging at RPO>0 while the log says sync
        // would let a later rewind discard acknowledged commits unchecked.
        // Sync only tightens, so its list goes in first, and sync is committed
        // once the standbys have all that was acknowledged without them.
        let delivered = active && self.hold_to_list(pg, view, &list, required).await;
        if !active && committed_async {
            let empties = pg.set_sync_standby_names(&list);
            within_budget("Emptying the sync list", empties).await;
        }
        if view.committed_sync != Some(active) && (delivered || !active) {
            out.propose(view, Effect::CommitSyncMode(active));
        }
        // The list in force: an empty one held back keeps the previous list.
        let listed = active || !committed_async;
        metrics::gauge!("pgbattery_replication_sync").set(if listed { 1.0 } else { 0.0 });
        #[allow(clippy::cast_precision_loss, reason = "small voter count")]
        metrics::gauge!("pgbattery_sync_standbys").set(if listed { streaming as f64 } else { 0.0 });
        // A new leader's followers have yet to re-point, and an upgrade has them
        // stopped for as long as it is frozen.
        if held_for >= WITHOUT_STANDBYS && !view.pg_upgrade.frozen {
            let streaming = self.replicas.streamed_within(WITHOUT_STANDBYS, now);
            let confirm = streaming.iter().filter(|id| counted.contains(id)).count();
            // By the list and not by the log: on the way back to sync commits wait
            // for it, though async is what was committed last.
            let waits = active && confirm < required;
            // Clients are refused what is on a damaged page, and only a copy of a
            // good one mends it: another has to lead for that.
            let damaged = within_budget("Asking for damaged pages", pg.is_damaged()).await;
            if waits || damaged == Some(true) {
                let from = self.succession_from(pg, view, Some(streaming)).await;
                out.effects.push(Effect::LookForSuccessor(from));
            } else if damaged.is_some() && self.lease.read().unsteady_for() < UNSTEADY {
                self.look_no_further();
            }
        }
        let fell_back = committed_async && plan == SyncPlan::AsyncFallback;
        self.voter_watch.answer(
            self.node_id,
            durability,
            &view.answering,
            &stats,
            delivered,
            fell_back,
        );
        self.open_writes(pg, view, required).await
    }

    /// Have commits wait for `list`, and say whether every one acknowledged so
    /// far is on `required` standbys.
    ///
    /// Unless the log says sync, this primary may have acknowledged some alone.
    /// They lie before the position read once commits were shown to wait. Under
    /// load no standby is ever level with the newest one.
    async fn hold_to_list<P: PgControl>(
        &mut self,
        pg: &P,
        view: &View,
        list: &str,
        required: usize,
    ) -> bool {
        let waits = pg.commits_wait_for(list, self.commits_wait.take());
        let waits = within_budget("Having commits wait for the sync list", waits).await;
        self.commits_wait = waits.flatten();
        let Some(CommitsWait { alone_until, .. }) = self.commits_wait else {
            return false;
        };
        if view.committed_sync == Some(true) {
            return true;
        }
        let holding = pg.sync_standbys_holding(alone_until);
        let holding = within_budget("Reading what the standbys hold", holding).await;
        holding.unwrap_or_default() >= required
    }

    /// Open writes on a fenced primary once the lease is valid, which its
    /// hold-down is a part of, and the sync durability it promises is
    /// delivered. Under the supervisor lock by construction, so writes never
    /// open in the middle of an operation.
    ///
    /// Inside the hold-down the gate is not open either over writes that are: a
    /// leader re-elected over a primary that was never demoted finds such, and the
    /// fence closes them.
    ///
    /// Gateways relay to this primary only once the same has been shown since
    /// it last came to show commits no standby holds (`LeaseState::expose`).
    /// That writes are open shows nothing: the fence can still be ending
    /// sessions when a returned lease reopens them.
    async fn open_writes<P: PgControl>(
        &mut self,
        pg: &P,
        view: &View,
        required: usize,
    ) -> WriteGate {
        let (mut exposures, mut shown) = {
            let lease = self.lease.read();
            (lease.exposures(), lease.shows_only_held_commits())
        };
        let waiting = if view.has_quorum {
            WriteGate::Opening
        } else {
            WriteGate::Unknown
        };
        let Ok(Ok(state)) =
            tokio::time::timeout(TICK_SQL_BUDGET, pg.probe_role_and_readonly()).await
        else {
            publish_sync_durability(None, required);
            return WriteGate::Unknown;
        };
        let confirmed = self.commits_wait.as_ref().map(|_| state.sync_standbys);
        publish_sync_durability(confirmed, required);
        if state.in_recovery {
            return WriteGate::Unknown;
        }
        // Open only when a reload would not close it again.
        let open = state.read_only.settled(false);
        if !open && shown {
            // Every start is born fenced, so this may be another server than
            // the one last asked about.
            let mut lease = self.lease.write();
            lease.expose();
            (exposures, shown) = (lease.exposures(), false);
            drop(lease);
        }
        let holders = if shown || state.sync_list_empty {
            0
        } else {
            self.released.holders(pg, exposures).await
        };
        // Re-read immediately before opening.
        let async_ended = self.cluster_state.read().sync_replication_active == Some(true);
        let committed_async = view.committed_sync == Some(false) && !async_ended;
        let (lease_valid, exposed_since, held) = {
            let mut lease = self.lease.write();
            let held = !lease.hold_down_left(view.term).is_zero();
            (lease.is_valid(), lease.exposures() != exposures, held)
        };
        let stays_closed = if held {
            Some(StaysClosed::HoldDown)
        } else if exposed_since {
            // What the standbys were asked about is no longer all there is.
            Some(StaysClosed::CommitsUnheld)
        } else if shown {
            None
        } else if !open && !lease_valid {
            Some(StaysClosed::NoLease)
        } else {
            let waits = self.commits_wait.is_some();
            opening::undelivered(state, waits, holders, required, committed_async)
        };
        self.closed_for.note(stays_closed);
        if stays_closed.is_some() {
            return waiting;
        }
        if open {
            self.lease.write().saw_writes_open(exposures);
            return WriteGate::Open;
        }
        // Traced as the gate admits it: the fence can see writes open before
        // the call returns.
        spec_trace::record(SpecEvent::Open);
        match tokio::time::timeout(TICK_SQL_BUDGET, pg.set_readonly(false)).await {
            Ok(Ok(())) => {
                self.lease.write().saw_writes_open(exposures);
                WriteGate::Open
            }
            Ok(Err(e)) => {
                error!(error = %e, "Failed to enable writes");
                waiting
            }
            Err(_) => {
                error!(
                    budget_ms = budget_ms(),
                    "Re-enable writes exceeded tick budget"
                );
                waiting
            }
        }
    }

    /// Probe the reportable LSN on its cadence into this node's book, and on
    /// a follower ask for a report to the leader's when one is due.
    async fn report_lsn<P: PgControl>(
        &mut self,
        pg: &P,
        view: &View,
        now: Instant,
        out: &mut Outcome,
    ) {
        if !self.lsn.probe_due(now) {
            return;
        }
        let text = match tokio::time::timeout(TICK_SQL_BUDGET, pg.get_reportable_lsn()).await {
            Ok(Ok(text)) => text,
            Ok(Err(e)) => {
                warn!(error = %e, "Failed to read current LSN — replication tracking degraded");
                metrics::counter!("pgbattery_lsn_read_failures").increment(1);
                return;
            }
            Err(_) => {
                warn!(
                    budget_ms = budget_ms(),
                    "LSN read exceeded tick budget — skipping this report"
                );
                metrics::counter!("pgbattery_lsn_read_failures").increment(1);
                return;
            }
        };
        let Some(lsn) = super::parse_lsn(&text) else {
            warn!(lsn = %text, "Failed to parse current LSN string — replication tracking degraded");
            metrics::counter!("pgbattery_lsn_parse_failures").increment(1);
            return;
        };
        #[allow(clippy::cast_precision_loss, reason = "LSN metric")]
        metrics::gauge!("pgbattery_local_lsn_bytes").set(lsn as f64);
        self.wal_positions.record(self.node_id, lsn, now);
        if let Role::Follower {
            mgmt_addr: Some(to),
            ..
        } = view.role
            && self.lsn.report_due(lsn, to, now)
        {
            out.effects.push(Effect::ReportLsn { lsn, to });
        }
    }
}

/// Comes once this node sees another leader than `leader`, or another term. A
/// leader that has gone silent may come back.
pub(crate) fn deposal(raft: &Raft, term: u64, leader: Option<NodeId>) -> Deposal {
    let mut metrics = raft.metrics();
    Deposal::new(async move {
        loop {
            let leads = {
                let now = metrics.borrow_watched();
                let still = now.current_leader.is_none_or(|now| Some(now) == leader);
                now.current_term == term && still
            };
            if !leads || metrics.changed().await.is_err() {
                return;
            }
        }
    })
}

/// Publish the write gate's evidence for `doctor` and the harness settle
/// barrier. An unanswered probe publishes zero confirmed standbys, and so do
/// commits that were not shown to wait for any.
fn publish_sync_durability(confirmed: Option<usize>, required: usize) {
    #[allow(clippy::cast_precision_loss, reason = "standby counts fit in f64")]
    {
        metrics::gauge!(crate::observability::metrics::SYNC_STANDBYS_CONFIRMED_GAUGE)
            .set(confirmed.unwrap_or(0) as f64);
        metrics::gauge!(crate::observability::metrics::SYNC_STANDBYS_REQUIRED_GAUGE)
            .set(required as f64);
    }
}

/// Whose database a node finds in its directory as it boots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Found {
    Standby,
    Primary,
}

/// Everything the loop around the passes needs.
pub(crate) struct Driver<P, M> {
    pub reconciler: NodeReconciler,
    pub postgres: Arc<tokio::sync::Mutex<P>>,
    pub raft: Arc<Raft>,
    pub log: RedbLogStorage,
    pub leader_rx: watch::Receiver<Option<SocketAddr>>,
    pub fence_rx: watch::Receiver<FenceState>,
    pub shutdown_rx: watch::Receiver<bool>,
    pub shutdown_tx: watch::Sender<bool>,
    pub management: M,
    /// For asking the voters.
    pub peers: RaftRpcClient,
    /// The database this node booted on, which has yet to be started.
    pub found: Option<Found>,
}

impl<P, M> std::fmt::Debug for Driver<P, M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Driver")
            .field("reconciler", &self.reconciler)
            .finish_non_exhaustive()
    }
}

impl<P: PgControl, M: Management> Driver<P, M> {
    /// Run passes until shutdown, then stop `PostgreSQL`.
    ///
    /// A pass is cut short wherever it is, as a crash would: what it waits for
    /// may never answer, and it holds the lock that a stop needs.
    pub(crate) async fn run(mut self) {
        self.reconciler.raft = Some(Arc::clone(&self.raft));
        let mut shutdown_rx = self.shutdown_rx.clone();
        tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|ending| *ending) => {}
            () = self.passes() => {}
        }
        stop_postgres(&self.postgres, &self.reconciler.lease).await;
    }

    /// One pass after another, for as long as there is a governor: every
    /// `PASS_INTERVAL`, on every leader or fence change, and every
    /// `OPENING_INTERVAL` while a primary waits to open writes.
    #[allow(
        clippy::significant_drop_tightening,
        reason = "the supervisor guard spans the pass so it decides after the wait"
    )]
    async fn passes(&mut self) {
        if let Some(found) = self.found {
            self.start_found(found).await;
        }
        let mut wait = Duration::ZERO;
        let mut probe_failures: u32 = 0;
        let mut last_probe: Option<Instant> = None;
        let mut version_reported = false;
        let answered = self.reconciler.clearance.news();
        loop {
            // A closed channel is a governor that is gone.
            let gone = tokio::select! {
                biased;
                changed = self.leader_rx.changed() => changed.is_err(),
                changed = self.fence_rx.changed() => changed.is_err(),
                () = answered.notified() => false,
                () = tokio::time::sleep(wait) => false,
            };
            if gone {
                return;
            }
            let (outcome, probe_target) = {
                let postgres = Arc::clone(&self.postgres);
                let mut pg = postgres.lock().await;
                let mut view = View::read(
                    self.reconciler.node_id,
                    &self.raft,
                    &self.reconciler.cluster_state,
                    &self.reconciler.client_fence,
                );
                if view.is_leader()
                    && view.committed_sync == Some(false)
                    && !self.async_stays_in_force().await
                {
                    view.committed_sync = None;
                }
                let outcome = self.reconciler.pass(&mut *pg, &view).await;
                let target = outcome.running.then(|| pg.answers(PG_PROBE_TIMEOUT));
                (outcome, target)
            };
            if outcome.died {
                error!("PostgreSQL process died - triggering graceful shutdown for failover");
                let _ = self.shutdown_tx.send(true);
                wait = PASS_INTERVAL;
                continue;
            }
            let now = self.reconciler.lease.read().now();
            if let Some(target) = probe_target
                && last_probe.is_none_or(|last| now.duration_since(last) >= PROBE_INTERVAL)
            {
                last_probe = Some(now);
                if self.probe_liveness(target, &mut probe_failures).await && !version_reported {
                    version_reported = self.report_server_version().await;
                }
            }
            wait = outcome.again_in.unwrap_or(PASS_INTERVAL);
            // They concern who led. That one may never answer, and the next
            // leader waits for this node to settle.
            let mut leader = self.leader_rx.clone();
            for effect in outcome.effects {
                let changed_the_log = tokio::select! {
                    biased;
                    _ = leader.changed() => break,
                    changed_the_log = self.execute(effect) => changed_the_log,
                };
                // Past what the pass decided on: decide again.
                if changed_the_log {
                    wait = wait.min(OPENING_INTERVAL);
                }
            }
        }
    }

    /// Start the server this node found as it booted, fenced as every start is,
    /// while Raft runs.
    ///
    /// A primary shows every commit its last sessions still waited on, and the
    /// process that ran here before may have promised a follower reads
    /// (`LeaseState::promise`). Nobody remembers until when, so this waits out
    /// the longest promise there is.
    ///
    /// A standby that does not open is repaired from the leader, which the
    /// passes know.
    async fn start_found(&self, found: Found) {
        if found == Found::Primary {
            tokio::time::sleep(LONGEST_PROMISE).await;
        }
        let Err(e) = self.postgres.lock().await.start().await else {
            return;
        };
        if found == Found::Standby {
            error!(error = %e, "The standby found here did not open");
            return;
        }
        error!(error = %e, "PostgreSQL did not start; shutting down");
        let _ = self.shutdown_tx.send(true);
    }

    /// Whether committed async lasts until this leader proposes sync again. A
    /// proposal that missed its deadline is still on its way into the log.
    ///
    /// Raft takes requests in order, so the end it names is past every
    /// proposal made before this one was asked.
    async fn async_stays_in_force(&self) -> bool {
        let log_end = self
            .raft
            .with_raft_state(|state| state.log_ids.last().map(|last| last.index));
        let Ok(Ok(log_end)) = tokio::time::timeout(TICK_SQL_BUDGET, log_end).await else {
            return false;
        };
        let state = &self.reconciler.cluster_state;
        replication::unapplied(state, &self.log, log_end)
            .is_some_and(|rest| state.read().async_in_force(&rest))
    }

    /// The command a commit effect proposes.
    fn command_for(&self, effect: &Effect) -> Option<ClusterCommand> {
        match *effect {
            Effect::CommitSyncMode(active) => Some(ClusterCommand::SetSyncMode { active }),
            Effect::CommitLineage(system_identifier) => {
                Some(ClusterCommand::SetLineage { system_identifier })
            }
            Effect::PrimaryOpened(term) => Some(ClusterCommand::PrimaryOpened { term }),
            Effect::ClaimTimeline { term, timeline } => {
                Some(ClusterCommand::ClaimTimeline { term, timeline })
            }
            Effect::NameCluster => {
                let fence = &self.reconciler.client_fence;
                Some(ClusterCommand::NameCluster {
                    cluster_id: fence.cluster_id.to_string(),
                    awaits_authority_from: fence
                        .awaits_write_authority_from
                        .as_deref()
                        .map(str::to_string),
                })
            }
            Effect::ReportLsn { .. } | Effect::LookForSuccessor(_) | Effect::AskSettled(_) => None,
        }
    }

    /// Ask every other member, a learner too: it attaches only to a leader
    /// that said it is cleared.
    fn ask_settled(&mut self, ask: AskSettled) {
        let node = &mut self.reconciler;
        let state = node.cluster_state.read();
        let members = state.nodes.values();
        let others = members.filter(|member| member.id != node.node_id);
        let others = others.map(|member| (member.id, member.raft_addr)).collect();
        drop(state);
        node.clearance.ask(&self.peers, others, ask);
    }

    /// Commit one effect's command and return whether it changed the log's
    /// state; a failure is retried by the next pass that still finds the log
    /// without it.
    async fn commit(&self, command: ClusterCommand, counts_failures: bool) -> bool {
        let cluster_state = Arc::clone(&self.reconciler.cluster_state);
        let proposed = format!("{command:?}");
        let committed = tokio::time::timeout(
            EFFECT_DEADLINE,
            super::propose::propose(&self.raft, &cluster_state, command),
        )
        .await;
        match committed {
            Ok(Ok(resp)) if resp.outcome.applied() => {
                info!(command = %proposed, "Committed to cluster state");
                return true;
            }
            Ok(Ok(_)) => {
                warn!(command = %proposed, "Committed, but the log already records otherwise");
                return false;
            }
            Ok(Err(e)) => warn!(command = %proposed, error = %e, "Could not commit; retrying"),
            Err(_) => warn!(command = %proposed, "Commit missed its deadline; retrying"),
        }
        if counts_failures {
            metrics::counter!("pgbattery_sync_mode_commit_failures").increment(1);
        }
        false
    }

    /// Run one effect and return whether it changed the log's state.
    async fn execute(&mut self, effect: Effect) -> bool {
        if let Some(command) = self.command_for(&effect) {
            let counts_failures = matches!(effect, Effect::CommitSyncMode(_));
            return self.commit(command, counts_failures).await;
        }
        match effect {
            Effect::CommitSyncMode(_)
            | Effect::CommitLineage(_)
            | Effect::PrimaryOpened(_)
            | Effect::ClaimTimeline { .. }
            | Effect::NameCluster => {}
            Effect::ReportLsn { lsn, to } => {
                let node_id = self.reconciler.node_id;
                if self.management.report_lsn(to, node_id, lsn).await {
                    let now = self.reconciler.lease.read().now();
                    self.reconciler.lsn.reported(lsn, to, now);
                }
            }
            // Detached: the endpoint waits for the handover, and passes go on.
            Effect::LookForSuccessor(succession) => {
                let looking = &mut self.reconciler.succession;
                if looking.as_ref().is_none_or(JoinHandle::is_finished) {
                    let attempts = succession.others.iter().map(|&to| Attempt {
                        to,
                        drained: self.management.yield_to(to, Drain::ToTarget),
                        as_it_is: self.management.yield_to(to, Drain::Nothing),
                    });
                    let attempts = attempts.collect();
                    let look = succession::look_for_one(self.peers.clone(), succession, attempts);
                    *looking = Some(tokio::spawn(look));
                }
            }
            Effect::AskSettled(ask) => self.ask_settled(ask),
        }
        false
    }

    /// `SELECT 1` over a fresh one-shot connection, outside the supervisor
    /// lock, for a postmaster alive but not answering (SIGSTOP, frozen I/O).
    /// `PG_PROBE_FAILURE_THRESHOLD` failures in a row shut the node down so
    /// the cluster fails over. Returns whether the probe succeeded.
    async fn probe_liveness(
        &self,
        probe: impl Future<Output = bool> + Send,
        failures: &mut u32,
    ) -> bool {
        if probe.await {
            *failures = 0;
            return true;
        }
        *failures = failures.saturating_add(1);
        warn!(
            count = *failures,
            threshold = PG_PROBE_FAILURE_THRESHOLD,
            timeout_ms = u64::try_from(PG_PROBE_TIMEOUT.as_millis()).unwrap_or(u64::MAX),
            "PG SELECT 1 probe failed or timed out (postmaster hung?)"
        );
        if *failures >= PG_PROBE_FAILURE_THRESHOLD {
            error!(
                count = *failures,
                "PostgreSQL unresponsive past threshold — triggering shutdown for failover"
            );
            metrics::counter!("pgbattery_pg_unresponsive_shutdowns").increment(1);
            let _ = self.shutdown_tx.send(true);
        }
        false
    }

    /// Report the server's version once PG first answers, for `doctor` to check:
    /// a major ahead of the embedded parser severs newer-grammar statements on
    /// failover.
    async fn report_server_version(&self) -> bool {
        let version = { self.postgres.lock().await.server_version_num().await };
        let version_num = match version {
            Ok(v) => v,
            Err(e) => {
                debug!(error = %e, "server_version_num probe failed; will retry");
                return false;
            }
        };
        metrics::gauge!("pgbattery_pg_server_version_num").set(f64::from(version_num));
        info!(server_version_num = version_num, "PostgreSQL answers");
        let parser_major = crate::config::constants::EMBEDDED_PARSER_PG_MAJOR;
        if version_num / 10_000 > parser_major {
            warn!(
                server_version_num = version_num,
                parser_major,
                "PostgreSQL major is ahead of the embedded SQL parser; statements in \
                 newer grammar sever on failover instead of migrating — bump pg_query \
                 when a release for this major ships"
            );
        }
        true
    }
}

/// Give up the lease, and stop PG. Bounded: a hung postmaster (the very thing
/// being recovered from) must not pin the exit. The fence goes on until this
/// ends, and kills what it leaves.
///
/// It ends every session, which shows the commits they waited on. No gateway
/// may relay here by then: this node's stops at once, and a follower's when the
/// last answer it was given has run out (`LeaseState::promise`).
async fn stop_postgres<P: PgControl>(postgres: &tokio::sync::Mutex<P>, lease: &SharedLeaseState) {
    info!("Supervisor shutting down");
    let promised = {
        let mut lease = lease.write();
        lease.end();
        lease.promised_for()
    };
    tokio::time::sleep(promised).await;
    let stop = async { postgres.lock().await.stop().await };
    match tokio::time::timeout(Duration::from_secs(5), stop).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => error!(error = %e, "Failed to stop PostgreSQL during shutdown"),
        Err(_) => warn!(
            "pg.stop() timed out during shutdown (postmaster hung, or its lock held?); \
             leaving PostgreSQL to the fence"
        ),
    }
}

/// Passes driven against a model `PostgreSQL`, with the view written by hand.
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;
    use crate::governor::DEFAULT_LEASE_DURATION;
    use crate::governor::lease::LeaseState;
    use crate::governor::pg_control::{MODEL_WAL_END, ModelOp, ModelPg};
    use crate::governor::settlement::Unsettled;
    use crate::governor::state_machine::FEATURE_LEVEL;
    use crate::governor::voter_change::Asked;
    use crate::supervisor::{ReplicationStat, ReplicationState, SyncState};
    use pgbattery_core::WalEnd;

    /// Where an operator asked for async once no standby has streamed for
    /// `after`.
    fn reconciler(after: Duration) -> NodeReconciler {
        let term = leading().term;
        let mut lease = LeaseState::new().leading(term);
        lease.update_from_raft(Some(term), Some(lease.now()));
        NodeReconciler::new(
            1,
            SocketAddr::from(([10, 0, 0, 1], 5_434)),
            Arc::new(RwLock::new(ClusterState::default())),
            Arc::new(RwLock::new(lease)),
            ClientFenceConfig {
                roles: Vec::new(),
                cluster_id: Arc::from("blue"),
                awaits_write_authority_from: None,
            },
            Some(after),
            Arc::default(),
            Arc::default(),
            Arc::default(),
        )
    }

    /// Three voters, this node leading with quorum, sync committed.
    fn leading() -> View {
        let three: HashSet<NodeId> = [1, 2, 3].into();
        View {
            role: Role::Leader,
            has_quorum: true,
            raft_voters: vec![1, 2, 3],
            voter_sets: vec![[1, 2, 3].into()],
            answering: [1, 2, 3].into(),
            voters: three.clone(),
            members: three,
            follow_terms: ClusterState::default().follow_terms(),
            pg_upgrade: PgUpgradeState::default(),
            lineage_unrecorded: false,
            naming: Naming::Settled,
            term: 3,
            primary: PrimaryRecord::Open,
            committed_sync: Some(true),
            client_fence: WantedClientFence {
                fenced: false,
                phase: CutoverPhase::Idle,
                roles: Vec::new(),
            },
            timelines: TimelineTerms {
                claimed: true,
                newest: None,
            },
        }
    }

    fn sync_commits(out: &Outcome) -> Vec<&Effect> {
        out.effects
            .iter()
            .filter(|e| matches!(e, Effect::CommitSyncMode(_)))
            .collect()
    }

    #[tokio::test]
    async fn an_empty_sync_list_opens_writes_only_once_async_is_committed() {
        // M3: a primary whose list is empty with no deliberate fallback on
        // record acknowledged at RPO>0 while the log still said sync. No
        // grace and no streaming replica, so this pass chooses the fallback.
        let mut pg = ModelPg::default().starting_readonly();
        let mut node = reconciler(Duration::ZERO);
        let mut view = leading();

        let out = node.pass(&mut pg, &view).await;
        assert!(pg.is_readonly(), "opened at RPO>0 while the log says sync");
        assert_eq!(sync_commits(&out), vec![&Effect::CommitSyncMode(false)]);
        assert!(
            !pg.calls()
                .iter()
                .any(|c| c.starts_with("set_sync_standby_names")),
            "emptied the list before async was committed: {:?}",
            pg.calls()
        );

        view.committed_sync = Some(false);
        let out = node.pass(&mut pg, &view).await;
        assert!(
            sync_commits(&out).is_empty(),
            "re-proposed a committed mode"
        );
        assert!(pg.calls().contains(&"set_sync_standby_names()".to_string()));
        assert!(
            !pg.is_readonly(),
            "the committed fallback did not open writes"
        );
    }

    /// No standby streams, and nothing says how long that may last before this
    /// primary goes on alone.
    #[tokio::test]
    async fn commits_wait_for_a_standby_unless_an_operator_asked_otherwise() {
        let mut node = reconciler(Duration::ZERO);
        node.async_after = None;
        let mut pg = ModelPg::default().starting_readonly();
        for _ in 0..2 {
            let out = node.pass(&mut pg, &leading()).await;
            assert!(sync_commits(&out).is_empty(), "gave its standbys up");
        }
        assert!(pg.is_readonly(), "opened with nobody to confirm a commit");
        assert!(!pg.calls().contains(&"set_sync_standby_names()".to_string()));
    }

    /// It was suspended, or cut off, for longer than a standby may be away. They
    /// stream again a moment after it leads on.
    #[tokio::test(start_paused = true)]
    async fn a_leader_whose_lease_lapsed_gives_its_standbys_time_to_come_back() {
        let away = Duration::from_secs(5);
        let mut node = reconciler(away);
        (node.lease, _) = crate::governor::lease::tests::promising_leader();
        let renew = |node: &NodeReconciler| {
            let mut lease = node.lease.write();
            let now = lease.now();
            lease.update_from_raft(Some(leading().term), Some(now));
        };
        let mut pg = ModelPg::default();
        node.pass(&mut pg, &leading()).await;

        tokio::time::sleep(away * 2).await;
        renew(&node);
        let out = node.pass(&mut pg, &leading()).await;
        assert!(sync_commits(&out).is_empty(), "gave them up as it woke");

        for _ in 0..away.as_secs() {
            tokio::time::sleep(Duration::from_secs(1)).await;
            renew(&node);
        }
        let out = node.pass(&mut pg, &leading()).await;
        assert_eq!(sync_commits(&out), vec![&Effect::CommitSyncMode(false)]);
    }

    #[tokio::test]
    async fn sync_is_committed_only_once_its_list_is_installed() {
        // The log saying sync over an empty list lifts the rewind budget off
        // writes nothing but this primary holds.
        let mut pg = ModelPg {
            fails: Some(ModelOp::SetSyncNames),
            sync_standbys: 1,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.committed_sync = Some(false);

        let out = node.pass(&mut pg, &view).await;
        assert_eq!(sync_commits(&out), Vec::<&Effect>::new());

        pg.fails = None;
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(sync_commits(&out), vec![&Effect::CommitSyncMode(true)]);
    }

    /// A bulk load went on under async, and the standby that is back streams
    /// far behind it. The log saying sync now would let the next rewind of this
    /// node discard all of that as never acknowledged.
    #[tokio::test]
    async fn sync_is_committed_only_once_a_standby_has_what_async_acknowledged() {
        let mut pg = ModelPg {
            sync_standbys: 1,
            checkpointer_reads: false,
            wal_end: 10,
            standbys_flushed: 10,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.committed_sync = Some(false);

        let out = node.pass(&mut pg, &view).await;
        assert!(sync_commits(&out).is_empty(), "over a list nobody heeds");

        // What was acknowledged until the checkpointer read it counts too.
        pg.checkpointer_reads = true;
        pg.wal_end = 40;
        let out = node.pass(&mut pg, &view).await;
        assert!(sync_commits(&out).is_empty(), "30 bytes only this node has");

        // The load goes on, and the standby need not draw level with it.
        pg.wal_end = 90;
        pg.standbys_flushed = 40;
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(sync_commits(&out), vec![&Effect::CommitSyncMode(true)]);
    }

    /// The list is in place and a standby is `sync` and level, and the
    /// checkpointer is busy: a client would be told of commits only this node
    /// has, and `doctor` that no data can be lost.
    #[tokio::test]
    async fn a_primary_opens_only_once_commits_wait_for_its_list() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _recording = metrics::set_default_local_recorder(&recorder);
        let confirmed = |standbys: usize| {
            let gauge = crate::observability::metrics::SYNC_STANDBYS_CONFIRMED_GAUGE;
            let published = recorder.handle().render();
            published.contains(&format!("{gauge} {standbys}\n"))
        };
        let mut pg = ModelPg {
            sync_standbys: 1,
            checkpointer_reads: false,
            ..ModelPg::default().starting_readonly()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let out = node.pass(&mut pg, &leading()).await;
        assert!(pg.is_readonly(), "took the list for its effect");
        assert_eq!(out.again_in, Some(OPENING_INTERVAL));
        assert!(confirmed(0));

        pg.checkpointer_reads = true;
        node.pass(&mut pg, &leading()).await;
        assert!(!pg.is_readonly());
        assert!(confirmed(1));
    }

    /// A voter may leave four at once, because the list serves the three that
    /// stay. One that commits do not wait for serves nobody.
    #[tokio::test]
    async fn a_voter_leaves_only_once_commits_wait_for_the_list() {
        let mut pg = ModelPg {
            sync_standbys: 2,
            checkpointer_reads: false,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.voters = (1..=4).collect();
        view.voter_sets = vec![(1..=4).collect()];
        let change = SharedVoterChange::default();
        change.ask(Asked {
            term: view.term,
            voters: (1..=3).collect(),
            accept_write_loss: false,
        });
        node.voter_watch = VoterWatch::new(Arc::clone(&change));

        node.pass(&mut pg, &view).await;
        assert!(!change.is_allowed(), "over commits only this node has");
        pg.checkpointer_reads = true;
        node.pass(&mut pg, &view).await;
        assert!(change.is_allowed());
    }

    /// Node 2 as the standby commits wait for, with everything there is.
    fn node_2_has_it_all() -> ReplicationStat {
        ReplicationStat {
            application_name: "pgbattery_node_2".to_string(),
            state: ReplicationState::Streaming,
            lag_bytes: 0,
            lag_seconds: 0.0,
            sync_state: SyncState::Sync,
            flushed: 100,
            primary_flushed: 100,
        }
    }

    /// The leader acknowledged alone before there was a second voter, and that
    /// one does not stream yet. With a third the two others can elect one of
    /// them.
    #[tokio::test]
    async fn a_third_voter_waits_until_the_second_has_what_a_lone_one_acknowledged() {
        let change = SharedVoterChange::default();
        let asked = Asked {
            term: 3,
            voters: [1, 2, 3].into(),
            accept_write_loss: false,
        };
        let view = View {
            raft_voters: vec![1, 2],
            voter_sets: vec![[1, 2].into()],
            voters: [1, 2].into(),
            committed_sync: Some(false),
            ..leading()
        };
        let mut pg = ModelPg::default();
        let mut node = reconciler(Duration::from_secs(5));
        node.voter_watch = VoterWatch::new(Arc::clone(&change));
        change.ask(asked.clone());
        node.pass(&mut pg, &view).await;
        assert!(!change.is_allowed(), "with writes only this node has");
        pg.sync_standbys = 1;
        pg.replication_stats = vec![node_2_has_it_all()];
        for _ in 0..2 {
            node.pass(&mut pg, &view).await;
        }
        assert!(change.is_allowed());

        // Nobody has streamed for so long that the leader gives its standbys up.
        let mut node = reconciler(Duration::ZERO);
        node.voter_watch = VoterWatch::new(Arc::clone(&change));
        change.ask(asked);
        node.pass(&mut ModelPg::default(), &view).await;
        assert!(change.is_allowed());
    }

    #[tokio::test]
    async fn a_promoted_primary_opens_once_a_standby_is_sync() {
        // Inside the leadership grace the full list stays, and writes wait
        // for a standby PG designates `sync`, re-passing soon meanwhile.
        let mut pg = ModelPg::default().starting_readonly();
        let mut node = reconciler(Duration::from_secs(5));
        let view = leading();

        let out = node.pass(&mut pg, &view).await;
        assert!(pg.is_readonly(), "opened before any standby held a commit");
        assert_eq!(out.again_in, Some(OPENING_INTERVAL));
        assert!(pg.calls().contains(
            &"set_sync_standby_names(FIRST 1 (pgbattery_node_2, pgbattery_node_3))".to_string()
        ));

        pg.sync_standbys = 1;
        let out = node.pass(&mut pg, &view).await;
        assert!(!pg.is_readonly(), "a sync standby is holding commits");
        assert_eq!(out.again_in, None);
    }

    /// A lease lapsed and came back with no election. The fence released the
    /// commits that were waiting, so they are readable here, and the standby
    /// they waited for streams but has yet to flush them.
    #[tokio::test]
    async fn a_returned_lease_serves_nobody_until_a_standby_holds_what_was_released() {
        let mut pg = ModelPg {
            sync_standbys: 1,
            wal_end: 20,
            standbys_flushed: 10,
            ..ModelPg::default().starting_readonly()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let view = leading();

        let out = node.pass(&mut pg, &view).await;
        assert!(pg.is_readonly(), "opened over commits only this node holds");
        assert!(!node.lease.read().relays(), "relayed reads of them");
        assert_eq!(out.again_in, Some(OPENING_INTERVAL));

        // A closed primary goes on writing WAL that shows nobody anything.
        pg.wal_end = 40;
        pg.standbys_flushed = 20;
        node.pass(&mut pg, &view).await;
        assert!(!pg.is_readonly(), "chased an end that keeps moving");
        assert!(node.lease.read().relays());

        // The next lapse releases commits of its own.
        node.lease.write().expose();
        let pg = &mut pg.starting_readonly();
        node.pass(pg, &view).await;
        assert!(pg.is_readonly(), "held a new lapse to the last one's end");
    }

    /// The standbys held all there was when they were asked, and then the
    /// fence released more.
    #[tokio::test]
    async fn a_lapse_during_the_pass_keeps_writes_closed() {
        let mut node = reconciler(Duration::from_secs(5));
        let mut pg = ModelPg {
            sync_standbys: 1,
            lapses: Some(Arc::clone(&node.lease)),
            ..ModelPg::default().starting_readonly()
        };
        let out = node.pass(&mut pg, &leading()).await;
        assert!(
            pg.is_readonly(),
            "opened on an answer from before the lapse"
        );
        assert_eq!(out.again_in, Some(OPENING_INTERVAL));

        pg.lapses = None;
        node.pass(&mut pg, &leading()).await;
        assert!(!pg.is_readonly());
    }

    /// The lease was back and writes open again before the fence had ended the
    /// last session, so that they are open says nothing of what it released.
    #[tokio::test]
    async fn open_writes_vouch_for_nothing_a_standby_does_not_hold() {
        let mut node = reconciler(Duration::from_secs(5));
        let mut pg = ModelPg {
            sync_standbys: 1,
            ..ModelPg::default()
        };
        node.pass(&mut pg, &leading()).await;
        assert!(node.lease.read().relays());

        node.lease.write().expose();
        pg.wal_end = 20;
        let out = node.pass(&mut pg, &leading()).await;
        assert!(!node.lease.read().relays(), "relayed reads of them");
        assert_eq!(out.again_in, Some(OPENING_INTERVAL));

        pg.standbys_flushed = 20;
        node.pass(&mut pg, &leading()).await;
        assert!(node.lease.read().relays());
    }

    /// A server that something else restarted comes back closed, over commits
    /// its last sessions were still waiting on.
    #[tokio::test]
    async fn a_restarted_server_is_asked_about_again() {
        let mut node = reconciler(Duration::from_secs(5));
        let mut pg = ModelPg {
            sync_standbys: 1,
            ..ModelPg::default().starting_readonly()
        };
        node.pass(&mut pg, &leading()).await;
        assert!(node.lease.read().relays());

        pg.wal_end = 20;
        let pg = &mut pg.starting_readonly();
        node.pass(pg, &leading()).await;
        assert!(pg.is_readonly(), "opened on what the last server had shown");
        assert!(!node.lease.read().relays());
    }

    /// Nothing is promised of a standby then, so none is waited for.
    #[tokio::test]
    async fn a_returned_lease_waits_for_no_standby_while_async_has_no_list() {
        let mut view = leading();
        view.committed_sync = Some(false);
        let mut pg = ModelPg {
            wal_end: 20,
            ..ModelPg::default().starting_readonly()
        };
        let mut node = reconciler(Duration::ZERO);
        node.pass(&mut pg, &view).await;
        assert!(!pg.is_readonly());
        assert!(node.lease.read().relays());
    }

    /// With the list back, sync is committed once the standbys hold what was
    /// acknowledged alone. What the fence released after that is not in it.
    #[tokio::test]
    async fn a_lease_that_returns_on_the_way_to_sync_waits_for_what_was_released() {
        let mut view = leading();
        view.committed_sync = Some(false);
        let mut pg = ModelPg {
            sync_standbys: 1,
            wal_end: 20,
            standbys_flushed: 10,
            ..ModelPg::default().starting_readonly()
        };
        let mut node = reconciler(Duration::from_secs(5));
        node.pass(&mut pg, &view).await;
        assert!(pg.is_readonly(), "opened over commits only this node holds");
        assert!(!node.lease.read().relays(), "relayed reads of them");

        pg.standbys_flushed = 20;
        node.pass(&mut pg, &view).await;
        assert!(!pg.is_readonly());
        assert!(node.lease.read().relays());
    }

    /// The pass began under async, and the return to sync was applied before it
    /// came to open.
    #[tokio::test]
    async fn async_that_ended_during_the_pass_excuses_nothing() {
        let mut view = leading();
        view.committed_sync = Some(false);
        let mut pg = ModelPg::default().starting_readonly();
        let mut node = reconciler(Duration::ZERO);
        node.cluster_state.write().sync_replication_active = Some(true);
        node.pass(&mut pg, &view).await;
        assert!(pg.is_readonly(), "opened on a mode no longer in force");
    }

    /// A lapse too short for the fence to see closed nothing.
    #[tokio::test]
    async fn a_lapse_the_fence_missed_ends_with_the_next_pass() {
        let mut pg = ModelPg {
            sync_standbys: 1,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        assert!(!node.lease.read().relays());
        node.pass(&mut pg, &leading()).await;
        assert!(node.lease.read().relays());
    }

    /// The new primary opens writes only once a standby streams from it, so a
    /// follower looks for it often. One already re-pointed must not: a pass
    /// before streaming starts reads as divergence, and rewinds.
    #[tokio::test]
    async fn a_follower_passes_again_soon_only_while_it_has_nothing_to_follow() {
        let mut pg = ModelPg {
            in_recovery: true,
            leader_not_ready: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.role = Role::Follower {
            leader: 2,
            pg_addr: Some(SocketAddr::from(([10, 0, 0, 2], 5_434))),
            mgmt_addr: None,
        };
        view.primary = PrimaryRecord::NotYet;
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(out.again_in, Some(OPENING_INTERVAL));

        pg.leader_not_ready = false;
        node.clearance.following.write().cleared = view.term;
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(out.again_in, None, "re-pointed; give it time to stream");

        // A leader that opened and then stopped answering is not about to.
        pg.leader_not_ready = true;
        view.primary = PrimaryRecord::Open;
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(out.again_in, None);
    }

    #[tokio::test]
    async fn a_held_promotion_passes_again_when_its_holddown_ends() {
        // Every moment past the hold-down is write unavailability, and its
        // end has no event.
        let left = Duration::from_millis(300);
        let mut pg = ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        {
            let mut lease = node.lease.write();
            let since = (lease.now() + left).checked_sub(DEFAULT_LEASE_DURATION);
            lease.hold_down_from(leading().term, since.unwrap());
        }
        let out = node.pass(&mut pg, &leading()).await;
        assert!(pg.in_recovery, "promoted inside the hold-down");
        assert!(
            out.again_in.is_some_and(|wait| wait <= left),
            "{:?} past a {left:?} hold",
            out.again_in
        );
    }

    #[tokio::test]
    async fn a_lone_voter_opens_with_no_standby() {
        let mut pg = ModelPg::default().starting_readonly();
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.voters = [1].into();
        view.members = [1].into();
        view.raft_voters = vec![1];
        view.voter_sets = vec![[1].into()];
        view.committed_sync = None;

        let out = node.pass(&mut pg, &view).await;
        assert!(!pg.is_readonly(), "waited for a standby that cannot exist");
        assert_eq!(sync_commits(&out), vec![&Effect::CommitSyncMode(false)]);
    }

    #[tokio::test]
    async fn an_expired_lease_never_opens_writes() {
        let mut pg = ModelPg {
            sync_standbys: 1,
            ..ModelPg::default().starting_readonly()
        };
        let mut node = reconciler(Duration::from_secs(5));
        node.lease.write().expire();

        node.pass(&mut pg, &leading()).await;
        assert!(pg.is_readonly());
    }

    /// Elected again over a server that never left the primary role, so nothing
    /// was promoted that could have held down. A node that led in between may
    /// still hold a lease, whether the fence closed this one meanwhile or has
    /// yet to.
    #[tokio::test]
    async fn a_reelected_primary_holds_down_whether_it_was_closed_or_not() {
        for found_open in [false, true] {
            let open = ModelPg {
                sync_standbys: 1,
                ..ModelPg::default()
            };
            let mut pg = if found_open {
                open
            } else {
                open.starting_readonly()
            };
            let mut node = reconciler(Duration::from_secs(5));
            let mut view = leading();
            node.pass(&mut pg, &view).await;
            assert!(!pg.is_readonly());
            if !found_open {
                pg = pg.starting_readonly();
            }
            assert!(node.lease.read().relays());

            view.term += 1;
            view.primary = PrimaryRecord::NotYet;
            let level = Answer::Settled(Some(MODEL_WAL_END));
            node.clearance.hear(view.term, 2, level);
            let out = node.pass(&mut pg, &view).await;
            assert_eq!(pg.is_readonly(), !found_open, "opened in the hold-down");
            let told = out.effects.contains(&Effect::PrimaryOpened(view.term));
            assert!(!told, "sent the gateways to it");
            assert_eq!(out.again_in, Some(OPENING_INTERVAL));
            assert!(!node.lease.read().is_valid(), "the fence leaves it open");
            assert!(!node.lease.read().relays(), "its own gateway relays");
        }
    }

    #[tokio::test]
    async fn a_leader_without_quorum_asks_nothing_of_the_log() {
        // M14: a proposal without quorum never commits, and awaiting one
        // wedged every duty in the loop behind it.
        let mut pg = ModelPg::default();
        let mut node = reconciler(Duration::ZERO);
        let mut view = leading();
        view.has_quorum = false;
        view.committed_sync = None;
        view.lineage_unrecorded = true;
        view.naming = Naming::Due;

        let out = node.pass(&mut pg, &view).await;
        assert!(out.effects.is_empty(), "{:?}", out.effects);
    }

    /// Its election says nothing of WAL, so it may lack an acknowledged write.
    #[tokio::test]
    async fn a_leader_promotes_only_once_it_has_the_wal_of_a_majority() {
        let mut pg = ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        let asks = |cleared| Effect::AskSettled(AskSettled { term: 3, cleared });
        let promotes = Effect::ClaimTimeline {
            term: 3,
            timeline: 2,
        };

        let out = node.pass(&mut pg, &view).await;
        assert_eq!(out.effects, vec![asks(false)]);

        let more = WalEnd {
            lsn: MODEL_WAL_END.lsn + 1,
            ..MODEL_WAL_END
        };
        node.clearance.hear(3, 2, Answer::Settled(Some(more)));
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(looks_among(&out), Some([2].as_slice()));
        assert!(out.effects.contains(&asks(false)));

        node.clearance
            .hear(3, 3, Answer::Settled(Some(MODEL_WAL_END)));
        let out = node.pass(&mut pg, &view).await;
        assert!(out.effects.contains(&asks(true)), "{:?}", out.effects);
        assert!(out.effects.contains(&promotes), "{:?}", out.effects);

        // What they said of an earlier term is no answer in this one.
        view.term = 4;
        let out = node.pass(&mut pg, &view).await;
        assert!(!out.effects.contains(&promotes), "{:?}", out.effects);
    }

    /// Told that it is cleared, node 2 attaches without settling, so nobody
    /// could clear it again.
    #[tokio::test]
    async fn a_cleared_leader_stays_so_when_the_voter_it_went_by_falls_silent() {
        let mut pg = ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        let asks = |cleared| Effect::AskSettled(AskSettled { term: 3, cleared });
        node.pass(&mut pg, &view).await;
        let gone = Answer::Gone(Some(MODEL_WAL_END));
        node.clearance.hear(3, 3, gone);
        let out = node.pass(&mut pg, &view).await;
        assert!(out.effects.contains(&asks(true)), "{:?}", out.effects);

        node.clearance.hear(3, 3, Answer::Silent);
        let out = node.pass(&mut pg, &view).await;
        assert!(out.effects.contains(&asks(true)), "{:?}", out.effects);

        // It put a backup in place of its own data, which held more.
        pg.given_up = Some(MODEL_WAL_END);
        let out = node.pass(&mut pg, &view).await;
        assert!(!out.effects.contains(&asks(true)), "{:?}", out.effects);
    }

    /// It looks for one that holds more, and is cleared without it meanwhile. What
    /// it looks for after that has another reason.
    #[tokio::test]
    async fn a_leader_that_is_cleared_looks_no_further_for_one_ahead() {
        let mut pg = ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        node.succession = Some(tokio::spawn(std::future::pending()));
        node.pass(&mut pg, &view).await;
        assert!(node.succession.is_some(), "it is not cleared yet");
        node.clearance
            .hear(3, 3, Answer::Settled(Some(MODEL_WAL_END)));
        node.pass(&mut pg, &view).await;
        assert!(node.succession.is_none());

        node.succession = Some(tokio::spawn(std::future::pending()));
        node.pass(&mut pg, &view).await;
        assert!(node.succession.is_some());
    }

    /// Attached to one that is not, it could confirm its writes over a
    /// position the leader of the next term counts on.
    #[tokio::test]
    async fn a_follower_attaches_only_to_a_cleared_leader() {
        let mut pg = ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        view.role = Role::Follower {
            leader: 2,
            pg_addr: Some(SocketAddr::from(([10, 0, 0, 2], 5_434))),
            mgmt_addr: None,
        };
        let demoted = |pg: &ModelPg| pg.calls().iter().any(|call| call.starts_with("demote("));
        let answer = |node: &NodeReconciler, cleared| {
            let ask = AskSettled { term: 3, cleared };
            node.clearance.following.write().answer(ask)
        };

        let not_yet = Answer::NotYet(Unsettled::Unseen);
        assert_eq!(answer(&node, false), not_yet, "answered before it left");
        node.pass(&mut pg, &view).await;
        let settled = Answer::Settled(Some(MODEL_WAL_END));
        assert_eq!(answer(&node, false), settled);
        node.pass(&mut pg, &view).await;
        assert!(!demoted(&pg), "{:?}", pg.calls());

        assert_eq!(answer(&node, true), settled);
        node.pass(&mut pg, &view).await;
        assert!(demoted(&pg), "{:?}", pg.calls());
    }

    /// Following ends every session of a former primary, and with them the wait
    /// of commits its followers were promised not to see. The new leader waits
    /// only for its position, and hears that at once.
    #[tokio::test(start_paused = true)]
    async fn a_former_leader_settles_at_once_and_follows_once_its_promise_has_run_out() {
        let (lease, promised) = crate::governor::lease::tests::promising_leader();
        lease.write().update_from_raft(None, None);
        let mut node = reconciler(Duration::from_secs(5));
        node.lease = lease;
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        view.role = Role::Follower {
            leader: 2,
            pg_addr: Some(SocketAddr::from(([10, 0, 0, 2], 5_434))),
            mgmt_addr: None,
        };
        let mut pg = ModelPg::default();
        let demoted = |pg: &ModelPg| pg.calls().iter().any(|call| call.starts_with("demote("));
        let (term, cleared) = (view.term, true);
        let answer = |node: &NodeReconciler| {
            let mut following = node.clearance.following.write();
            following.answer(AskSettled { term, cleared })
        };
        answer(&node);

        node.pass(&mut pg, &view).await;
        assert_eq!(answer(&node), Answer::Settled(Some(MODEL_WAL_END)));
        assert!(!demoted(&pg), "{:?}", pg.calls());

        tokio::time::sleep(promised).await;
        node.pass(&mut pg, &view).await;
        assert!(demoted(&pg), "{:?}", pg.calls());
    }

    /// So does stopping the server, as the node shuts down: a follower may still
    /// relay to it, and is told nothing new meanwhile.
    #[tokio::test(start_paused = true)]
    async fn a_leader_that_shuts_down_stops_its_server_once_its_promise_has_run_out() {
        let (lease, promised) = crate::governor::lease::tests::promising_leader();
        let postgres = tokio::sync::Mutex::new(ModelPg::default());
        let stopped = async || {
            let calls = postgres.lock().await.calls();
            calls.iter().any(|call| call == "stop")
        };
        let mut stopping = std::pin::pin!(stop_postgres(&postgres, &lease));

        let early = tokio::time::timeout(promised / 2, &mut stopping).await;
        assert!(early.is_err() && !stopped().await, "within its promise");
        assert_eq!(lease.write().promise(), Duration::ZERO, "promised anew");
        assert!(!lease.read().relays(), "its own gateway relays on");
        stopping.await;
        assert!(stopped().await);
    }

    /// It led without a sync list. Until the checkpointer has read the one that
    /// names nobody, a session that writes is still told of its commit, which
    /// would lie past the end this node had answered with.
    #[tokio::test]
    async fn a_former_leader_settles_only_once_its_commits_wait() {
        let mut pg = ModelPg {
            checkpointer_reads: false,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        view.role = Role::Follower {
            leader: 2,
            pg_addr: Some(SocketAddr::from(([10, 0, 0, 2], 5_434))),
            mgmt_addr: None,
        };
        let (term, cleared) = (view.term, false);
        let answer = |node: &NodeReconciler| {
            let mut following = node.clearance.following.write();
            following.answer(AskSettled { term, cleared })
        };

        node.pass(&mut pg, &view).await;
        assert!(pg.is_readonly());
        assert!(matches!(answer(&node), Answer::NotYet(_)), "too early");
        pg.checkpointer_reads = true;
        node.pass(&mut pg, &view).await;
        assert_eq!(answer(&node), Answer::Settled(Some(MODEL_WAL_END)));
    }

    /// Its directory went for a clone of a leader that is lost. The other
    /// survivor needs its answer, and must not take it for WAL it can lead with.
    #[tokio::test]
    async fn a_node_answers_with_what_it_gave_up_and_leaves_the_lead_to_another() {
        let mut pg = ModelPg {
            in_recovery: true,
            // Rewound onto that leader, its server waits for WAL and takes no
            // session: a fence would fail.
            fails: Some(ModelOp::IsInRecovery),
            given_up: Some(MODEL_WAL_END),
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        view.role = Role::Follower {
            leader: 2,
            pg_addr: Some(SocketAddr::from(([10, 0, 0, 2], 5_434))),
            mgmt_addr: None,
        };
        node.pass(&mut pg, &view).await;
        assert!(!pg.calls().iter().any(|call| call == "set_readonly(true)"));
        let ask = AskSettled {
            term: 3,
            cleared: false,
        };
        let answer = node.clearance.following.write().answer(ask);
        assert_eq!(answer, Answer::GaveUp(MODEL_WAL_END), "{:?}", pg.calls());

        // It is elected all the same.
        view.role = Role::Leader;
        let less = WalEnd {
            lsn: 1,
            ..MODEL_WAL_END
        };
        node.clearance.hear(3, 2, Answer::Settled(Some(less)));
        node.clearance.hear(3, 3, Answer::Silent);
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(looks_among(&out), Some([2].as_slice()));
        assert!(out.effects.contains(&Effect::AskSettled(ask)));
    }

    /// Its clone was cut short, and nothing says how much it had.
    #[tokio::test]
    async fn a_leader_with_no_database_leaves_the_lead_to_another() {
        let mut pg = ModelPg {
            has_postmaster: false,
            no_database: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        node.clearance.hear(3, 2, Answer::Silent);
        node.clearance
            .hear(3, 3, Answer::Settled(Some(MODEL_WAL_END)));
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(looks_among(&out), Some([3].as_slice()));
    }

    /// Its server may replay for minutes yet, or wait for WAL that a disk lost.
    /// Node 3 has settled. As a follower it says only that it cannot say.
    #[tokio::test]
    async fn a_leader_that_has_yet_to_be_consistent_leaves_the_lead_to_another() {
        let mut pg = ModelPg {
            in_recovery: true,
            fails: Some(ModelOp::IsInRecovery),
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        node.clearance.hear(3, 2, Answer::Silent);
        let settled = Answer::Settled(Some(MODEL_WAL_END));
        node.clearance.hear(3, 3, settled);
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(looks_among(&out), Some([3].as_slice()));

        view.role = Role::Follower {
            leader: 2,
            pg_addr: Some(SocketAddr::from(([10, 0, 0, 2], 5_434))),
            mgmt_addr: None,
        };
        node.pass(&mut pg, &view).await;
        let ask = AskSettled {
            term: 3,
            cleared: false,
        };
        let answer = node.clearance.following.write().answer(ask);
        assert_eq!(answer, Answer::NotYet(Unsettled::Replaying));
    }

    /// The clone never began, so once its server runs it has what it gave up,
    /// and more than this leader.
    #[tokio::test]
    async fn a_voter_that_gave_up_nothing_after_all_is_handed_the_lead() {
        let mut pg = ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        let more = WalEnd {
            lsn: MODEL_WAL_END.lsn + 1,
            ..MODEL_WAL_END
        };
        node.clearance.hear(3, 3, Answer::Silent);
        for (answer, looks) in [
            (Answer::GaveUp(more), None),
            (Answer::Settled(Some(more)), Some([2].as_slice())),
        ] {
            node.clearance.hear(3, 2, answer);
            let out = node.pass(&mut pg, &view).await;
            assert_eq!(looks_among(&out), looks, "{answer:?}");
        }
    }

    /// Whoever holds the most may be cut off from the others, and never win. So
    /// it is asked whom each of them could count on, the one with the most first.
    #[tokio::test]
    async fn of_several_with_more_wal_one_that_can_serve_is_looked_for() {
        let mut pg = ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let five = 1..=5;
        let mut view = View {
            raft_voters: five.clone().collect(),
            voter_sets: vec![five.clone().collect()],
            voters: five.clone().collect(),
            members: five.collect(),
            primary: PrimaryRecord::NotYet,
            ..leading()
        };
        let holds = |more| {
            Answer::Settled(Some(WalEnd {
                lsn: MODEL_WAL_END.lsn + more,
                ..MODEL_WAL_END
            }))
        };
        view.term = 4;
        for (voter, more) in [(3, 2), (4, 1), (5, 3)] {
            node.clearance.hear(4, voter, holds(more));
        }
        node.clearance.hear(4, 2, Answer::Silent);
        let out = node.pass(&mut pg, &view).await;
        assert_eq!(looks_among(&out), Some([5, 3, 4].as_slice()));
    }

    /// Among whom this leader, which has yet to open, looks for a successor.
    fn looks_among(out: &Outcome) -> Option<&[NodeId]> {
        out.effects.iter().find_map(|effect| match effect {
            Effect::LookForSuccessor(from) => {
                assert_eq!(from.streaming, None);
                Some(from.others.as_slice())
            }
            _ => None,
        })
    }

    /// Leads term 3 over a standby, and is asked to take node 3 out. Node 2 was
    /// cloning when the last leader was lost, and cannot say what it had.
    fn closed(accept_write_loss: bool) -> (NodeReconciler, SharedVoterChange, ModelPg, View) {
        let change = SharedVoterChange::default();
        let mut node = reconciler(Duration::from_secs(5));
        node.voter_watch = VoterWatch::new(Arc::clone(&change));
        node.clearance.hear(3, 2, Answer::Gone(None));
        change.ask(Asked {
            term: 3,
            voters: [1, 2].into(),
            accept_write_loss,
        });
        let pg = ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        (node, change, pg, view)
    }

    fn clears(out: &Outcome) -> bool {
        let told = AskSettled {
            term: 3,
            cleared: true,
        };
        out.effects.contains(&Effect::AskSettled(told))
    }

    /// The node to go may be the last to hold an acknowledged write. An operator
    /// learns what is known and how to keep it before how to give it up.
    #[tokio::test(start_paused = true)]
    async fn a_closed_leader_says_what_it_knows_and_changes_nothing() {
        let (mut node, change, mut pg, view) = closed(false);
        node.clearance.hear(3, 3, Answer::Silent);
        let term = change.asked().unwrap().term;
        let asks = change.hold(term, [1, 2].into(), false);
        let (refused, out) = tokio::join!(asks, node.pass(&mut pg, &view));
        assert!(!clears(&out), "{:?}", out.effects);
        let refused = refused.unwrap_err().to_string();
        let told = [
            "Nothing was changed",
            "Its own WAL ends at 0/1000000 on timeline 1.",
            "Node 2 gave up its data and cannot say what it had confirmed.",
            "Node 3 does not answer, and nobody knows what it had confirmed.",
            "bring back every one whose disk is intact",
            "--accept-write-loss",
            "all that was confirmed past the end of this leader's WAL",
        ];
        let told = told.map(|told| refused.find(told));
        assert!(told.is_sorted() && told[0].is_some(), "{refused}");
    }

    /// The change itself waits until the leader has a primary, whose WAL the
    /// voters that stay can be held to.
    #[tokio::test]
    async fn a_leader_opens_without_a_node_an_operator_lets_go_of() {
        let (mut node, change, mut pg, mut view) = closed(true);
        for _ in 0..2 {
            let out = node.pass(&mut pg, &view).await;
            assert!(!clears(&out), "nobody has shown that node 3 is lost");
        }
        node.clearance.hear(3, 3, Answer::Silent);
        assert!(!clears(&node.pass(&mut pg, &view).await));
        let out = node.pass(&mut pg, &view).await;
        assert!(clears(&out), "{:?}", out.effects);
        assert!(!change.is_allowed(), "changed voters before it opened");

        view.timelines.newest = Some(crate::governor::state_machine::TimelineClaim {
            term: 3,
            timeline: 2,
        });
        node.pass(&mut pg, &view).await;
        assert!(
            !change.is_allowed(),
            "node 2 has been cloned from nobody yet"
        );
        pg.sync_standbys = 1;
        pg.replication_stats = vec![node_2_has_it_all()];
        for _ in 0..2 {
            node.pass(&mut pg, &view).await;
        }
        assert!(change.is_allowed(), "{:?}", pg.calls());
        // Whoever gave writes up reads from where on, and whose word they were.
        let given_up = change.given_up_with(3).unwrap();
        for told in [
            "past 0/1000000 on timeline 1 is given up",
            "Node 2 gave up its data and cannot say what it had confirmed.",
            "Node 3 does not answer, and nobody knows what it had confirmed.",
        ] {
            assert!(given_up.contains(told), "{given_up}");
        }
        assert_eq!(change.given_up_with(3), None);

        // The next leader was told nothing.
        view.term = 4;
        node.clearance.hear(4, 2, Answer::Gone(None));
        node.clearance.hear(4, 3, Answer::Silent);
        node.pass(&mut pg, &view).await;
        let ask = AskSettled {
            term: 4,
            cleared: false,
        };
        let out = node.pass(&mut pg, &view).await;
        assert!(out.effects.contains(&Effect::AskSettled(ask)));
    }

    /// Lost for good, an operator said, and it answers: with what the leader
    /// lacks, it is to lead.
    #[tokio::test]
    async fn a_node_that_answers_is_not_let_go_of() {
        let more = Answer::Settled(Some(WalEnd {
            lsn: MODEL_WAL_END.lsn + 1,
            ..MODEL_WAL_END
        }));
        for answers in [vec![more], vec![Answer::Silent, more]] {
            let (mut node, change, mut pg, view) = closed(true);
            for answer in &answers {
                node.clearance.hear(3, 3, *answer);
                // The first lets go of it, and the second is cleared without.
                node.pass(&mut pg, &view).await;
                node.pass(&mut pg, &view).await;
            }
            let out = node.pass(&mut pg, &view).await;
            assert!(!clears(&out), "{answers:?}");
            assert_eq!(looks_among(&out), Some([3].as_slice()), "{answers:?}");
            assert_eq!(change.given_up_with(3), None, "{answers:?}");
        }
    }

    /// M15: the cluster's name and a recipient's boot fence come from the
    /// leader's config once, then from the log on every node.
    #[tokio::test]
    async fn a_leader_commits_its_clusters_name_once() {
        let mut pg = ModelPg::default();
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.naming = Naming::Due;
        let out = node.pass(&mut pg, &view).await;
        assert!(
            out.effects.contains(&Effect::NameCluster),
            "{:?}",
            out.effects
        );

        for settled in [Naming::Settled, Naming::Misnamed] {
            view.naming = settled;
            let out = node.pass(&mut pg, &view).await;
            assert!(
                !out.effects.contains(&Effect::NameCluster),
                "{settled:?}: {:?}",
                out.effects
            );
        }
    }

    #[test]
    fn a_cluster_is_named_only_where_the_log_admits_it() {
        let config = ClientFenceConfig {
            roles: Vec::new(),
            cluster_id: Arc::from("green"),
            awaits_write_authority_from: Some(Arc::from("blue")),
        };
        assert_eq!(
            Naming::read(&ClusterState::default(), &config),
            Naming::Settled,
            "below the feature level nothing is proposed"
        );
        let mut state = ClusterState {
            feature_level: FEATURE_LEVEL,
            ..ClusterState::default()
        };
        assert_eq!(Naming::read(&state, &config), Naming::Due);
        state.apply(ClusterCommand::NameCluster {
            cluster_id: "green".into(),
            awaits_authority_from: Some("blue".into()),
        });
        assert_eq!(Naming::read(&state, &config), Naming::Settled);
        let unconfigured = ClientFenceConfig {
            awaits_write_authority_from: None,
            ..config.clone()
        };
        assert!(
            WantedClientFence::derive(&state, &unconfigured).fenced,
            "a node configured without the fence is fenced by the log"
        );
        let misnamed = ClientFenceConfig {
            cluster_id: Arc::from("blue"),
            ..config
        };
        assert_eq!(Naming::read(&state, &misnamed), Naming::Misnamed);
    }

    /// M16: gateways route to a leader only once the log says its primary is
    /// open in this term, so the leader records that when its writes open,
    /// and not while it still waits on durability.
    #[tokio::test]
    async fn a_leader_records_its_primary_open_once_writes_are() {
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        node.clearance.hear(3, 2, Answer::Settled(None));

        let mut waiting = ModelPg {
            sync_list_empty: false,
            ..ModelPg::default().starting_readonly()
        };
        let out = node.pass(&mut waiting, &view).await;
        assert_eq!(out.again_in, Some(OPENING_INTERVAL));
        assert!(
            !out.effects.contains(&Effect::PrimaryOpened(3)),
            "{:?}",
            out.effects
        );

        let mut open = ModelPg {
            sync_standbys: 1,
            ..ModelPg::default()
        };
        let out = node.pass(&mut open, &view).await;
        assert!(
            out.effects.contains(&Effect::PrimaryOpened(3)),
            "{:?}",
            out.effects
        );

        view.primary = PrimaryRecord::Open;
        let out = node.pass(&mut open, &view).await;
        assert!(!out.effects.contains(&Effect::PrimaryOpened(3)));
    }

    /// A leader re-elected over a primary it never demoted, after another
    /// term claimed a later timeline, must not open writes on the older one:
    /// they would rank below the later timeline's leftovers.
    /// It goes back into recovery instead, and its next promotion claims anew.
    #[tokio::test]
    async fn a_primary_behind_the_newest_claimed_timeline_never_opens() {
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.primary = PrimaryRecord::NotYet;
        node.clearance.hear(3, 2, Answer::Settled(None));
        view.timelines.newest = Some(crate::governor::state_machine::TimelineClaim {
            term: view.term - 1,
            timeline: 4,
        });
        let mut pg = ModelPg::default().on_timeline(3).starting_readonly();

        let out = node.pass(&mut pg, &view).await;
        assert!(pg.is_readonly(), "opened on a superseded timeline");
        assert!(!out.effects.contains(&Effect::PrimaryOpened(view.term)));
        assert!(pg.calls().contains(&"restart_in_recovery".to_string()));
    }

    #[tokio::test]
    async fn a_leader_records_its_lineage_and_its_wal_position() {
        let mut pg = ModelPg::default();
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.lineage_unrecorded = true;

        let out = node.pass(&mut pg, &view).await;
        assert!(out.effects.contains(&Effect::CommitLineage(
            crate::governor::pg_control::MODEL_LINEAGE
        )));
        // P3: its own position goes into its book, not into the log.
        let now = node.lease.read().now();
        assert_eq!(node.wal_positions.fresh(1, now), Some(0x0100_0000));
        assert!(
            !out.effects
                .iter()
                .any(|e| matches!(e, Effect::ReportLsn { .. })),
            "{:?}",
            out.effects
        );
    }

    #[tokio::test]
    async fn a_follower_follows_and_reports_to_its_leader() {
        let leader_pg = SocketAddr::from(([10, 0, 0, 2], 5_434));
        let leader_mgmt = SocketAddr::from(([10, 0, 0, 2], 9_091));
        let mut pg = ModelPg {
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.role = Role::Follower {
            leader: 2,
            pg_addr: Some(leader_pg),
            mgmt_addr: Some(leader_mgmt),
        };

        let out = node.pass(&mut pg, &view).await;
        assert!(pg.calls().contains(&format!("demote({leader_pg})")));
        assert!(!pg.calls().iter().any(|c| c == "set_readonly(false)"));
        assert_eq!(
            out.effects,
            vec![Effect::ReportLsn {
                lsn: 0x0100_0000,
                to: leader_mgmt
            }]
        );
    }

    #[tokio::test]
    async fn an_unchanged_lsn_reports_only_on_the_heartbeat_or_to_a_new_leader() {
        let mut node = reconciler(Duration::from_secs(5));
        let start = node.lease.read().now();
        let leader = SocketAddr::from(([10, 0, 0, 2], 9_091));
        let next_leader = SocketAddr::from(([10, 0, 0, 3], 9_091));
        let mut cadence = LsnCadence::default();
        assert!(cadence.probe_due(start));
        assert!(
            !cadence.probe_due(start),
            "probed twice inside the interval"
        );
        assert!(cadence.report_due(7, leader, start));
        cadence.reported(7, leader, start);
        assert!(!cadence.report_due(7, leader, start + PROBE_INTERVAL));
        assert!(
            cadence.report_due(8, leader, start + PROBE_INTERVAL),
            "a moved LSN waits for nothing"
        );
        assert!(
            cadence.report_due(7, next_leader, start + PROBE_INTERVAL),
            "a new leader's book has nothing for this node yet"
        );
        assert!(cadence.report_due(7, leader, start + LSN_HEARTBEAT));
        node.lsn = cadence;
    }

    #[tokio::test]
    async fn a_leader_starts_its_stopped_postgres_unless_an_upgrade_owns_it() {
        let stopped = || ModelPg {
            has_postmaster: false,
            in_recovery: true,
            ..ModelPg::default()
        };
        let mut pg = stopped();
        reconciler(Duration::from_secs(5))
            .pass(&mut pg, &leading())
            .await;
        let calls = pg.calls();
        assert_eq!(
            calls.first().map(String::as_str),
            Some("start"),
            "{calls:?}"
        );
        assert!(
            calls.contains(&"verify_promotion_safe".to_string()),
            "{calls:?}"
        );

        let mut pg = stopped();
        let mut frozen = leading();
        frozen.pg_upgrade.frozen = true;
        reconciler(Duration::from_secs(5))
            .pass(&mut pg, &frozen)
            .await;
        assert!(
            !pg.calls().contains(&"start".to_string()),
            "started under a frozen upgrade"
        );
    }

    #[tokio::test]
    async fn a_leader_whose_server_does_not_start_looks_for_another_at_once() {
        let mut node = reconciler(Duration::from_secs(5));
        let mut pg = ModelPg {
            has_postmaster: false,
            in_recovery: true,
            fails: Some(ModelOp::Start),
            ..ModelPg::default()
        };
        let out = node.pass(&mut pg, &leading()).await;
        let looks = Effect::LookForSuccessor(node.succession_from(&pg, &leading(), None).await);
        assert!(out.effects.contains(&looks), "{:?}", out.effects);
    }

    /// They are down on purpose, for as long as a large database takes to be
    /// upgraded, and each standby has what the others have.
    #[tokio::test(start_paused = true)]
    async fn nobody_takes_over_while_an_upgrade_has_the_servers_stopped() {
        for frozen in [false, true] {
            for down in [false, true] {
                let mut node = reconciler(Duration::from_hours(1));
                (node.lease, _) = crate::governor::lease::tests::promising_leader();
                let mut pg = ModelPg {
                    has_postmaster: !down,
                    in_recovery: down,
                    ..ModelPg::default()
                };
                let mut view = leading();
                view.pg_upgrade.frozen = frozen;
                node.pass(&mut pg, &view).await;
                pg.fails = Some(ModelOp::Start);
                pg.has_postmaster = !down;
                for _ in 0..=WITHOUT_PRIMARY.as_secs() {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let mut lease = node.lease.write();
                    let now = lease.now();
                    lease.update_from_raft(Some(leading().term), Some(now));
                }
                let out = node.pass(&mut pg, &view).await;
                let is_one = |effect: &Effect| matches!(effect, Effect::LookForSuccessor(_));
                let looks = out.effects.iter().any(is_one);
                assert_eq!(looks, !frozen, "down {down}: {:?}", out.effects);
            }
        }
    }

    /// It is answered too late for its lease most of the time, and has no quorum
    /// when a pass looks.
    #[tokio::test(start_paused = true)]
    async fn a_leader_that_does_not_keep_its_lease_looks_for_another_without_a_quorum() {
        let mut node = reconciler(Duration::from_secs(5));
        (node.lease, _) = crate::governor::lease::tests::promising_leader();
        let mut pg = ModelPg::default();
        let view = View {
            has_quorum: false,
            ..leading()
        };
        for looks in [false, true] {
            let out = node.pass(&mut pg, &view).await;
            let is_one = |effect: &Effect| matches!(effect, Effect::LookForSuccessor(_));
            assert_eq!(out.effects.iter().any(is_one), looks, "{:?}", out.effects);
            tokio::time::sleep(UNSTEADY).await;
        }
    }

    /// It has all the standbys it needs. Who could lead in its place, they say.
    #[tokio::test(start_paused = true)]
    async fn a_leader_with_a_damaged_page_looks_for_a_standby_without_one() {
        let stat = |id: NodeId| ReplicationStat {
            application_name: format!("pgbattery_node_{id}"),
            ..node_2_has_it_all()
        };
        for damaged in [false, true] {
            let mut node = reconciler(Duration::from_secs(5));
            (node.lease, _) = crate::governor::lease::tests::promising_leader();
            let mut pg = ModelPg {
                replication_stats: vec![stat(2), stat(3)],
                sync_standbys: 1,
                damaged,
                ..ModelPg::default()
            };
            node.pass(&mut pg, &leading()).await;
            for _ in 0..WITHOUT_STANDBYS.as_millis() / 500 {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let mut lease = node.lease.write();
                let now = lease.now();
                lease.update_from_raft(Some(leading().term), Some(now));
            }
            // One still under way ends unless it is needed.
            node.succession = Some(tokio::spawn(std::future::pending()));
            let out = node.pass(&mut pg, &leading()).await;
            let is_one = |effect: &Effect| matches!(effect, Effect::LookForSuccessor(_));
            let looks = out.effects.iter().any(is_one);
            assert_eq!(looks, damaged, "{:?}", out.effects);
            assert_eq!(node.succession.is_none(), !damaged);
        }
    }

    /// Of the two standbys that a commit waits for one is back, so the log still
    /// says async, and that lasts for as long as the other stays away.
    #[tokio::test(start_paused = true)]
    async fn a_leader_that_cannot_return_to_sync_looks_for_another() {
        let five = || (1..=5).collect();
        let view = || View {
            raft_voters: vec![1, 2, 3, 4, 5],
            voter_sets: vec![(1..=5).collect()],
            voters: five(),
            members: five(),
            committed_sync: Some(false),
            ..leading()
        };
        for (back, looks) in [(vec![2], true), (vec![2, 3], false)] {
            let mut node = reconciler(Duration::from_secs(1));
            (node.lease, _) = crate::governor::lease::tests::promising_leader();
            let stat = |id: &NodeId| ReplicationStat {
                application_name: format!("pgbattery_node_{id}"),
                ..node_2_has_it_all()
            };
            let mut pg = ModelPg {
                replication_stats: back.iter().map(stat).collect(),
                sync_standbys: back.len(),
                ..ModelPg::default()
            };
            node.pass(&mut pg, &view()).await;
            for _ in 0..WITHOUT_STANDBYS.as_millis() / 500 {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let mut lease = node.lease.write();
                let now = lease.now();
                lease.update_from_raft(Some(leading().term), Some(now));
            }
            let out = node.pass(&mut pg, &view()).await;
            let is_one = |effect: &Effect| matches!(effect, Effect::LookForSuccessor(_));
            let found = out.effects.iter().any(is_one);
            assert_eq!(found, looks, "{back:?}: {:?}", out.effects);
        }
    }

    /// Its standby is back while the voters are still asked, or another leads by
    /// then. One that cannot tell how it stands asks on.
    #[tokio::test]
    async fn a_search_is_over_once_nobody_is_needed() {
        let mut frozen = leading();
        frozen.pg_upgrade.frozen = true;
        let follower = View {
            role: Role::Follower {
                leader: 2,
                pg_addr: None,
                mgmt_addr: None,
            },
            ..leading()
        };
        for (view, over) in [(leading(), false), (frozen, true), (follower, true)] {
            let mut node = reconciler(Duration::from_hours(1));
            node.succession = Some(tokio::spawn(std::future::pending()));
            node.pass(&mut ModelPg::default(), &view).await;
            assert_eq!(node.succession.is_none(), over, "{:?}", view.role);
        }
    }

    #[tokio::test]
    async fn a_dead_postmaster_ends_the_pass() {
        let mut pg = ModelPg {
            exited: true,
            ..ModelPg::default()
        };
        let out = reconciler(Duration::ZERO).pass(&mut pg, &leading()).await;
        assert!(out.died);
        assert!(
            pg.calls().is_empty(),
            "acted on a server that is gone: {:?}",
            pg.calls()
        );
    }

    #[tokio::test]
    async fn a_cutover_in_play_levels_the_client_fence_every_pass() {
        let mut pg = ModelPg::default();
        let mut node = reconciler(Duration::from_secs(5));
        let mut view = leading();
        view.client_fence = WantedClientFence {
            fenced: true,
            phase: CutoverPhase::Sealing,
            roles: vec!["writer".into()],
        };
        node.pass(&mut pg, &view).await;
        assert!(
            pg.calls()
                .contains(&"level_client_fence(fenced=true)".to_string())
        );
    }

    /// A recipient fenced at boot uses its configured roles until its own log
    /// names any; a sealing donor fences the roles its SEAL committed.
    #[test]
    fn the_wanted_client_fence_comes_from_the_log_then_config() {
        let recipient = ClientFenceConfig {
            roles: vec!["app".to_string()],
            cluster_id: Arc::from("green"),
            awaits_write_authority_from: Some(Arc::from("blue")),
        };
        let awaiting = WantedClientFence::derive(&ClusterState::new(), &recipient);
        assert_eq!(
            awaiting,
            WantedClientFence {
                fenced: true,
                phase: CutoverPhase::Idle,
                roles: vec!["app".to_string()],
            }
        );
        assert!(awaiting.needs_reconcile());

        let donor_config = ClientFenceConfig {
            cluster_id: Arc::from("blue"),
            awaits_write_authority_from: None,
            ..recipient
        };
        let mut donor = ClusterState {
            feature_level: FEATURE_LEVEL,
            ..ClusterState::new()
        };
        let untouched = WantedClientFence::derive(&donor, &donor_config);
        assert!(!untouched.fenced);
        assert!(!untouched.needs_reconcile());
        donor.apply(ClusterCommand::CutoverArmed {
            target_cluster_id: "green".into(),
            local_cluster_id: "blue".into(),
        });
        donor.apply(ClusterCommand::CutoverSealing {
            app_roles: vec!["writer".into()],
        });
        assert_eq!(
            WantedClientFence::derive(&donor, &donor_config),
            WantedClientFence {
                fenced: true,
                phase: CutoverPhase::Sealing,
                roles: vec!["writer".to_string()],
            }
        );
    }

    /// An abort clears the fenced roles, yet the grants it took are still to
    /// be restored: an unsealed cluster keeps reconciling until the lift
    /// lands.
    #[test]
    fn an_aborted_cutover_still_reconciles_its_lift() {
        let config = ClientFenceConfig {
            roles: Vec::new(),
            cluster_id: Arc::from("blue"),
            awaits_write_authority_from: None,
        };
        let mut donor = ClusterState {
            feature_level: FEATURE_LEVEL,
            ..ClusterState::new()
        };
        donor.apply(ClusterCommand::CutoverArmed {
            target_cluster_id: "green".into(),
            local_cluster_id: "blue".into(),
        });
        donor.apply(ClusterCommand::CutoverSealing {
            app_roles: vec!["writer".into()],
        });
        donor.apply(ClusterCommand::CutoverAbortUnseal {
            local_cluster_id: "blue".into(),
        });
        let wanted = WantedClientFence::derive(&donor, &config);
        assert!(!wanted.fenced);
        assert_eq!(wanted.roles, Vec::<String>::new());
        assert!(wanted.needs_reconcile());
    }
}
