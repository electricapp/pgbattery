//! Raft consensus integration using openraft.
//!
//! This module implements the openraft traits to integrate with our
//! Redb storage backend and provide leader election + cluster coordination.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{Stream, TryStreamExt as _};
use openraft::alias::{
    EntryOf, LogIdOf, SerdeInstantOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::async_runtime::WatchReceiver as _;
use openraft::errors::{
    InitializeError, RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::impls::leader_id_adv::LeaderId;
use openraft::network::{Backoff, RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogStorage, RaftStateMachine, Snapshot,
};
use openraft::{
    BasicNode, Config as RaftConfig, EntryPayload, Instant as _, Membership, OptionalSend,
    RaftLogReader, RaftSnapshotBuilder,
};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::leader_lease::Asker;
use super::network::{RaftRpcClient, RpcType, SnapshotFrame};
use super::state_machine::{
    ClusterCommand, ClusterState, CommandOutcome, NodeId, NodeInfo, NodeRole,
};
use super::storage::{
    LastAppliedState, LocalStoredMembership, LogEntry, LogEntryPayload, PurgedLogId,
    RedbLogStorage, SnapshotMeta, Vote, panic_payload_text,
};
use crate::config::PeerConfig;
use crate::error::{Error, Result};
use crate::observability::spec_trace::{self, CutoverStep, SpecEvent};

#[cfg(kani)]
mod proofs;

// Use openraft's declare_raft_types! macro for proper type configuration
openraft::declare_raft_types!(
    /// Type configuration for our Raft implementation.
    pub TypeConfig:
        D = ClusterRequest,
        R = ClusterResponse,
        NodeId = NodeId,
        Node = BasicNode,
        AsyncRuntime = super::RaftRuntime,
);

/// This cluster's Raft instance.
pub type Raft = openraft::Raft<TypeConfig, StateMachineStore>;

/// Request type for cluster state changes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterRequest {
    pub command: ClusterCommand,
}

impl std::fmt::Display for ClusterRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.command)
    }
}

/// Response type for cluster state changes.
///
/// `success` means the entry committed; `outcome` means it changed something.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterResponse {
    pub success: bool,
    #[serde(default)]
    pub outcome: CommandOutcome,
}

impl ClusterResponse {
    /// For membership, blanks, and re-deliveries — none carry a phase.
    #[must_use]
    pub const fn applied() -> Self {
        Self {
            success: true,
            outcome: CommandOutcome::Applied,
        }
    }
}

/// State sent on the fence channel.
///
/// Carries both whether a fence is active and whether quorum is held, so
/// consumers can choose an appropriate response timeout without needing a
/// separate channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "fence bits are independent SoT flags on one watch channel; packing obscures meaning"
)]
pub struct FenceState {
    /// True when this node must not accept writes.
    pub fenced: bool,
    /// True when a quorum of peers is reachable.
    /// False during quorum loss — no new leader is coming to lift the fence.
    pub has_quorum: bool,
    /// Track B major-upgrade freeze: gateways **hold** idle queries (step 6)
    /// up to `upgrade_hold_timeout_ms`, then clean error. In-progress
    /// transactions error immediately. Raft fence updates preserve this flag.
    pub upgrade_frozen: bool,
    /// Track C: whether this cluster holds client write authority. Re-derived
    /// every metrics tick from `ClusterState.cutover` against the local
    /// `cluster_id`; never latched, never cached across a restart.
    pub client_write_authority: bool,
    /// Recipient PG address to relay to after TRANSFER. `None` while another
    /// cluster holds authority means hold, never guess.
    pub authority_pg_addr: Option<SocketAddr>,
    /// The current term's leader has opened its primary
    /// (`ClusterState::routes_to_leader`); until then the gateway holds
    /// rather than route clients to a standby.
    pub primary_open: bool,
}

impl FenceState {
    #[must_use]
    pub const fn unfenced() -> Self {
        Self {
            fenced: false,
            has_quorum: true,
            upgrade_frozen: false,
            client_write_authority: true,
            authority_pg_addr: None,
            primary_open: true,
        }
    }

    /// Gateway must hold rather than route: not the authority, and nowhere
    /// confirmed to send clients instead.
    #[must_use]
    pub const fn cutover_client_hold(&self) -> bool {
        !self.client_write_authority && self.authority_pg_addr.is_none()
    }

    /// Local primary must have client DML revoked. Also true while relaying,
    /// since a relay covers the gateway and not the internal PG port.
    #[must_use]
    pub const fn local_client_writes_fenced(&self) -> bool {
        !self.client_write_authority
    }
}

/// The Governor - Raft consensus coordinator.
pub struct Governor {
    node_id: NodeId,
    raft: Raft,
    state: Arc<RwLock<ClusterState>>,
    leader_tx: watch::Sender<Option<SocketAddr>>,
    fence_tx: watch::Sender<FenceState>,
    shutdown_rx: watch::Receiver<bool>,
    lease: super::SharedLeaseState,
    /// Asks the leader this node follows for its lease.
    rpc_client: RaftRpcClient,
    /// `Config::cluster_id`, compared against the committed cutover authority
    /// to decide whether this cluster may accept client writes.
    cluster_id: Arc<str>,
    /// `Config::awaits_write_authority_from`. Present until this cluster's own
    /// log records receiving authority, and it means: not the authority.
    awaits_authority_from: Option<Arc<str>>,
}

impl std::fmt::Debug for Governor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Governor")
            .field("node_id", &self.node_id)
            .field("leader", &*self.leader_tx.borrow())
            .field("fence", &*self.fence_tx.borrow())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct GovernorRunState {
    prev_leader_id: Option<u64>,
    prev_is_leader: bool,
    /// When did we last lose the leader? Used to measure election phase duration.
    leader_lost_at: Option<Instant>,
    /// The Raft term at the previous metrics observation. Seeded from the
    /// term at subscription, so the first observed advance is a real one.
    prev_term: u64,
}

/// What becomes of the promotion hold-down anchor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AnchorChange {
    Keep,
    Stamp,
    Clear,
}

/// Silence publishes no metrics: a leader losing its quorum, or a follower its
/// leader, is seen on this tick.
const METRICS_TICK: Duration = Duration::from_millis(250);

impl GovernorRunState {
    const fn at_boot(term: u64) -> Self {
        Self {
            prev_leader_id: None,
            prev_is_leader: false,
            leader_lost_at: None,
            prev_term: term,
        }
    }
}

impl Governor {
    /// Create a new Governor instance.
    ///
    /// # Errors
    /// Returns an error if Raft storage initialization or network setup fails.
    #[allow(
        clippy::too_many_arguments,
        reason = "wires together node identity, addresses, peers, and channels at construction"
    )]
    pub async fn new(
        node_id: NodeId,
        raft_addr: SocketAddr,
        pg_addr: SocketAddr,
        mgmt_addr: SocketAddr,
        metrics_addr: SocketAddr,
        peers: Vec<PeerConfig>,
        storage: RedbLogStorage,
        leader_tx: watch::Sender<Option<SocketAddr>>,
        fence_tx: watch::Sender<FenceState>,
        shutdown_rx: watch::Receiver<bool>,
        election_timeout_ms: u64,
        heartbeat_interval_ms: u64,
        lease: super::SharedLeaseState,
        rpc_client: RaftRpcClient,
        cluster_id: &str,
        awaits_authority_from: Option<&str>,
    ) -> Result<Self> {
        // Build Raft configuration
        let config = RaftConfig {
            cluster_name: "pgbattery".to_string(),
            heartbeat_interval: heartbeat_interval_ms,
            election_timeout_min: election_timeout_ms,
            election_timeout_max: election_timeout_ms * 2,
            // A node that cannot win, isolated or with a shorter log, asks
            // first and so never moves the term.
            enable_pre_vote: Some(true),
            // A voter that hears a leader does not vote, so one that too few
            // answer falls silent for as long as the others need to elect:
            // the lease it gave them, and one longest timeout.
            quorum_loss_probe_interval: Some(election_timeout_ms * 4),
            ..Default::default()
        };
        let config = Arc::new(config.validate().map_err(|e| Error::Raft(e.to_string()))?);

        // Restore the replicated state machine from durable storage. openraft
        // reports `last_applied` from `applied_state()` and never re-delivers
        // entries at or below it, so the in-memory `ClusterState` must be
        // rebuilt here: verified snapshot as the base, then a replay of
        // applied log entries past it. Without this, a full-cluster restart
        // would forget the committed sync mode, lineage, cutover authority and
        // upgrade record until new entries happened to re-commit them.
        let (mut restored, replay_from) = load_snapshot_state(&storage)?;

        // Layer config-derived node records over the snapshot base (operator
        // intent for addresses at boot), then replay — the same order the
        // original application observed: config nodes are registered before
        // any replicated command applies.
        restored.apply(ClusterCommand::AddNode(NodeInfo {
            id: node_id,
            pg_addr,
            raft_addr,
            mgmt_addr,
            metrics_addr,
            role: NodeRole::Follower,
            last_seen: 0,
        }));

        // Of the configured peers, those the log has not taken out: a removal
        // the snapshot covers is not replayed.
        let members = applied_membership(&storage)?;
        let member = |peer: &&PeerConfig| {
            let listed = |m: &LocalStoredMembership| m.nodes.iter().any(|(id, _)| *id == peer.id);
            members.as_ref().is_none_or(listed)
        };
        for peer in peers.iter().filter(member) {
            restored.apply(ClusterCommand::AddNode(NodeInfo {
                id: peer.id,
                pg_addr: peer.pg_addr,
                raft_addr: peer.raft_addr,
                mgmt_addr: peer.get_mgmt_addr(),
                metrics_addr: peer.get_metrics_addr(),
                role: NodeRole::Follower,
                last_seen: 0,
            }));
        }

        replay_applied_entries(&storage, &mut restored, replay_from)?;
        let state = Arc::new(RwLock::new(restored));
        let state_machine = StateMachineStore::new(state.clone(), storage.clone());
        let log_storage = LogStorageAdapter::new(storage.clone());

        let heartbeat = Duration::from_millis(heartbeat_interval_ms);
        let network_factory = NetworkFactory::new(peers.clone(), heartbeat, rpc_client.clone());

        // Build the Raft node
        let raft =
            openraft::Raft::new(node_id, config, network_factory, log_storage, state_machine)
                .await
                .map_err(|e| Error::Raft(e.to_string()))?;

        tracing::info!(node_id, %raft_addr, "Governor created");

        Ok(Self {
            node_id,
            raft,
            state,
            leader_tx,
            fence_tx,
            shutdown_rx,
            lease,
            rpc_client,
            cluster_id: Arc::from(cluster_id),
            awaits_authority_from: awaits_authority_from.map(Arc::from),
        })
    }

    /// Run the Governor's main loop.
    ///
    /// # Errors
    /// Returns an error if the main loop terminates abnormally (e.g. a fatal
    /// Raft or storage failure).
    pub async fn run(&mut self) -> Result<()> {
        tracing::info!(node_id = self.node_id, "Governor started");

        let mut metrics_rx = self.raft.metrics();
        let mut shutdown_rx = self.shutdown_rx.clone();
        let mut runtime = GovernorRunState::at_boot(metrics_rx.borrow_watched().current_term);
        let mut tick = tokio::time::interval(METRICS_TICK);
        let asker = Asker {
            node_id: self.node_id,
            raft: self.raft.clone(),
            lease: Arc::clone(&self.lease),
            client: self.rpc_client.clone(),
        };
        let mut asking = std::pin::pin!(asker.run());

        loop {
            tokio::select! {
                biased;

                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        tracing::info!("Governor shutting down");
                        if let Err(e) = self.raft.shutdown().await {
                            tracing::error!(error = %e, "openraft shutdown returned error");
                            metrics::counter!("pgbattery_raft_shutdown_errors").increment(1);
                        }
                        break;
                    }
                }

                changed = metrics_rx.changed() => {
                    if changed.is_err() || metrics_rx.borrow_watched().running_state.is_err() {
                        return Err(Error::Raft(
                            "the Raft core stopped; this node can no longer vote or learn who \
                             leads"
                                .to_string(),
                        ));
                    }
                }

                _ = tick.tick() => {}

                () = &mut asking => {}
            }

            // Before the ages in the metrics are taken: a pause in between then
            // only makes the quorum ack read older than it is.
            let observed_at = self.lease.read().now();
            let metrics = MetricsView::from_metrics(&metrics_rx.borrow_watched());
            self.process_metrics_update(&metrics, observed_at, &mut runtime);
        }

        Ok(())
    }

    fn process_metrics_update(
        &self,
        metrics: &MetricsView,
        observed_at: Instant,
        runtime: &mut GovernorRunState,
    ) {
        let leader_id = metrics.current_leader;
        if (metrics.current_term, leader_id) != (runtime.prev_term, runtime.prev_leader_id) {
            spec_trace::record(SpecEvent::Raft {
                term: metrics.current_term,
                leader: leader_id,
            });
        }
        // Before the gateway can learn of a new leader: what was shown of the
        // last one says nothing of it.
        self.lease.write().follow_leader(leader_id);
        let leader_addr =
            leader_id.and_then(|id| self.state.read().nodes.get(&id).map(|n| n.pg_addr));
        // Runs on every heartbeat; subscribers wake only on a change.
        self.leader_tx.send_if_modified(|current| {
            if *current == leader_addr {
                false
            } else {
                *current = leader_addr;
                true
            }
        });

        // On the lease's clock, like everything the hold-down measures, and
        // after the metrics: no term in them began later than this.
        let now = self.lease.read().now();
        if runtime.prev_leader_id.is_some() && leader_id.is_none() {
            runtime.leader_lost_at = Some(now);
        } else if leader_id.is_some()
            && let Some(lost_at) = runtime.leader_lost_at.take()
        {
            let election_secs = now.duration_since(lost_at).as_secs_f64();
            metrics::histogram!("pgbattery_failover_election_seconds").record(election_secs);
            tracing::info!(
                election_secs,
                new_leader = ?leader_id,
                "Failover election phase complete"
            );
        }

        let is_leader = leader_id == Some(self.node_id);

        match Self::anchor_change(
            runtime.prev_leader_id,
            runtime.prev_term,
            metrics.current_term,
            leader_id,
            is_leader,
        ) {
            AnchorChange::Keep => {}
            AnchorChange::Stamp => self.lease.write().set_failover_anchor(Some(now)),
            AnchorChange::Clear => self.lease.write().set_failover_anchor(None),
        }
        runtime.prev_term = metrics.current_term;

        let has_quorum = Self::has_quorum(metrics, is_leader);
        let voter_count = metrics.membership_config.membership().voter_ids().count();
        // Lease first: the fence follows it.
        self.update_lease_state(
            is_leader,
            Self::quorum_acked_at(observed_at, voter_count, metrics.quorum_ack_age),
        );
        self.update_fencing_state(leader_id, has_quorum, metrics.current_term);
        self.log_leadership_changes(leader_id, is_leader, runtime);
        self.emit_raft_metrics(metrics, leader_id, has_quorum);
        self.sync_voter_ids(metrics);
    }

    pub(super) fn has_quorum(metrics: &MetricsView, is_leader: bool) -> bool {
        let voter_count = metrics.membership_config.membership().voter_ids().count();
        Self::has_quorum_decision(
            is_leader,
            metrics.current_leader.is_some(),
            voter_count,
            metrics.quorum_ack_age,
        )
    }

    /// Whether this node currently holds Raft quorum.
    ///
    /// - A non-leader has quorum iff it can see a leader.
    /// - A leader has quorum iff it is a sole voter (its own quorum) or its
    ///   most recent quorum acknowledgement is fresher than `QUORUM_TIMEOUT_MS`.
    fn has_quorum_decision(
        is_leader: bool,
        leader_known: bool,
        voter_count: usize,
        quorum_ack_age: Option<Duration>,
    ) -> bool {
        if !is_leader {
            return leader_known;
        }
        voter_count == 1
            || quorum_ack_age.is_some_and(|age| {
                age < Duration::from_millis(crate::config::constants::QUORUM_TIMEOUT_MS)
            })
    }

    /// When the request behind a leader's latest quorum ack was sent, which is
    /// what its lease runs from; `None` without a quorum. A sole voter is its
    /// own quorum.
    fn quorum_acked_at(
        observed_at: Instant,
        voter_count: usize,
        quorum_ack_age: Option<Duration>,
    ) -> Option<Instant> {
        if !Self::has_quorum_decision(true, true, voter_count, quorum_ack_age) {
            return None;
        }
        if voter_count == 1 {
            return Some(observed_at);
        }
        observed_at.checked_sub(quorum_ack_age?)
    }

    /// What one metrics observation does to the promotion hold-down anchor.
    const fn anchor_change(
        prev_leader_id: Option<NodeId>,
        prev_term: u64,
        current_term: u64,
        leader_id: Option<NodeId>,
        is_leader: bool,
    ) -> AnchorChange {
        if Self::should_clear_stale_failover_anchor(leader_id, is_leader) {
            AnchorChange::Clear
        } else if (prev_leader_id.is_some() && leader_id.is_none())
            || Self::should_anchor_term_advance(prev_term, current_term, leader_id, is_leader)
        {
            AnchorChange::Stamp
        } else {
            AnchorChange::Keep
        }
    }

    /// Whether this tick's Raft term advance must (re-)stamp the promotion
    /// hold-down anchor.
    ///
    /// A deposed leader can hold quorum until a majority moves past its term,
    /// so the anchor follows the term, not the first sight of the leader gone:
    /// a retried election would win with that one already spent (contract L1).
    ///
    /// Not while another node leads, whose failover is not this node's, nor
    /// from term 0, which has no predecessor to wait out.
    ///
    /// Modeled as `RestampAnchorOnCampaign` in `tla/lease_fencing.tla`, with
    /// `lease_fencing.inv-anchor-not-restamped.cfg` as the counterexample.
    const fn should_anchor_term_advance(
        prev_term: u64,
        current_term: u64,
        leader_id: Option<NodeId>,
        is_leader: bool,
    ) -> bool {
        if leader_id.is_some() && !is_leader {
            return false;
        }
        prev_term > 0 && current_term > prev_term
    }

    /// Whether a stale promotion-hold-down anchor must be cleared this tick.
    ///
    /// True when another node leads: an anchor kept from a failover this node
    /// lost would read as long expired at its next win. With none, that win
    /// holds a full lease.
    const fn should_clear_stale_failover_anchor(
        leader_id: Option<NodeId>,
        is_leader: bool,
    ) -> bool {
        leader_id.is_some() && !is_leader
    }

    fn update_fencing_state(&self, leader_id: Option<NodeId>, has_quorum: bool, current_term: u64) {
        // Read before the watch lock is taken, never under it.
        let (client_write_authority, authority_pg_addr, upgrade_frozen, primary_open) = {
            let state = self.state.read();
            let (authority, relay) = Self::cutover_authority_projection(
                &state.cutover,
                &self.cluster_id,
                self.awaits_authority_from.as_deref(),
            );
            (
                authority,
                relay,
                state.pg_upgrade.frozen,
                state.routes_to_leader(current_term),
            )
        };
        // A leader serves while its lease holds, a follower's gateway while
        // there is a leader to route to and that leader's lease is shown to
        // hold (`leader_lease`).
        let elsewhere = authority_pg_addr.is_some();
        let fenced = !has_quorum || !self.lease.read().allows_relay(elsewhere);
        if self.fence_tx.borrow().fenced != fenced {
            tracing::info!(
                has_quorum,
                fenced,
                current_leader = ?leader_id,
                "Fence state changed"
            );
            let ran_out = self.lease.read().ran_out();
            if let Some((leader, ago)) = ran_out.filter(|_| fenced) {
                spec_trace::record(SpecEvent::Unshown {
                    leader,
                    ago_ms: u64::try_from(ago.as_millis()).unwrap_or(u64::MAX),
                });
            }
        }
        // Every parked session wakes on a store, so only a change is stored.
        self.fence_tx.send_if_modified(|current| {
            let new_fence = FenceState {
                fenced,
                has_quorum,
                upgrade_frozen,
                client_write_authority,
                authority_pg_addr,
                primary_open,
            };
            if *current == new_fence {
                false
            } else {
                *current = new_fence;
                true
            }
        });
    }

    /// `(this cluster holds authority, relay address)`.
    ///
    /// A relay is offered only when this cluster does not hold authority and
    /// the recipient address parses; anything else is `None`, which the
    /// gateway reads as hold. Never falls back to the local Raft leader —
    /// that fallback is how a lost cutover entry becomes a split-brain.
    pub(crate) fn cutover_authority_projection(
        cutover: &crate::governor::state_machine::CutoverAuthorityState,
        local_cluster_id: &str,
        awaits_authority_from: Option<&str>,
    ) -> (bool, Option<SocketAddr>) {
        // Config only speaks before this cluster's log says anything: once an
        // entry lands, the committed record is the answer.
        if awaits_authority_from.is_some() && cutover.authority_cluster_id.is_none() {
            return (false, None);
        }
        if cutover.holds_client_write_authority(local_cluster_id) {
            return (true, None);
        }
        let relay = cutover
            .target_pg_addr
            .as_deref()
            .and_then(|s| s.parse::<SocketAddr>().ok());
        (false, relay)
    }

    fn log_leadership_changes(
        &self,
        leader_id: Option<NodeId>,
        is_leader: bool,
        runtime: &mut GovernorRunState,
    ) {
        if is_leader && !runtime.prev_is_leader {
            tracing::info!(node_id = self.node_id, "This node is now the leader");
        } else if !is_leader && runtime.prev_is_leader {
            tracing::info!(
                node_id = self.node_id,
                new_leader = ?leader_id,
                "This node lost leadership"
            );
        } else if leader_id != runtime.prev_leader_id && leader_id.is_some() {
            tracing::info!(new_leader = ?leader_id, "Leader changed");
        }
        runtime.prev_leader_id = leader_id;
        runtime.prev_is_leader = is_leader;
    }

    fn update_lease_state(&self, is_leader: bool, quorum_acked_at: Option<Instant>) {
        self.lease
            .write()
            .update_from_raft(is_leader, quorum_acked_at);
        let (lease_valid, remaining_ms) = {
            let lease = self.lease.read();
            let lease_valid = lease.is_valid();
            let remaining_ms = if lease_valid {
                Some(lease.remaining().as_millis())
            } else {
                None
            };
            (lease_valid, remaining_ms)
        };
        metrics::gauge!("pgbattery_lease_valid").set(if lease_valid { 1.0 } else { 0.0 });
        if let Some(remaining_ms) = remaining_ms {
            #[allow(
                clippy::cast_precision_loss,
                reason = "lease ms always fits in f64 mantissa"
            )]
            metrics::gauge!("pgbattery_lease_remaining_ms").set(remaining_ms as f64);
        } else {
            metrics::gauge!("pgbattery_lease_remaining_ms").set(0.0);
        }
    }

    fn emit_raft_metrics(
        &self,
        metrics: &MetricsView,
        leader_id: Option<NodeId>,
        has_quorum: bool,
    ) {
        tracing::trace!(
            node_id = self.node_id,
            current_term = metrics.current_term,
            current_leader = ?leader_id,
            last_log_index = ?metrics.last_log_index,
            quorum_ack_age = ?metrics.quorum_ack_age,
            has_quorum,
            "Raft metrics update"
        );

        #[allow(clippy::cast_precision_loss, reason = "raft term fits in f64 mantissa")]
        metrics::gauge!("pgbattery_raft_term").set(metrics.current_term as f64);
        #[allow(
            clippy::cast_precision_loss,
            reason = "raft index fits in f64 mantissa"
        )]
        metrics::gauge!("pgbattery_raft_commit_index")
            .set(metrics.committed.map_or(0, |l| l.index) as f64);
        metrics::gauge!("pgbattery_raft_is_leader").set(if leader_id == Some(self.node_id) {
            1.0
        } else {
            0.0
        });

        let membership = metrics.membership_config.membership();
        let is_learner = membership
            .non_write_voter_ids()
            .any(|id| id == self.node_id);
        metrics::gauge!("pgbattery_raft_is_learner").set(if is_learner { 1.0 } else { 0.0 });
        metrics::gauge!("pgbattery_raft_has_quorum").set(if has_quorum { 1.0 } else { 0.0 });

        let node_count = self.state.read().nodes.len();
        #[allow(clippy::cast_precision_loss, reason = "small node count fits in f64")]
        metrics::gauge!("pgbattery_cluster_nodes").set(node_count as f64);
    }

    fn sync_voter_ids(&self, metrics: &MetricsView) {
        let membership = metrics.membership_config.membership();
        // A metrics tick with no voters carries nothing to sync.
        if membership.voter_ids().next().is_none() {
            return;
        }
        // Read-check first: avoids write lock contention on the common case (no change)
        if voter_set_matches(&self.state.read().voter_ids, membership.voter_ids()) {
            return;
        }
        self.state.write().voter_ids = membership.voter_ids().collect();
    }

    /// Initialize the cluster with the given members.
    ///
    /// This is safe to call even if the cluster is already initialized - it will
    /// return Ok(false) in that case. This allows nodes to call `initialize()` on
    /// every startup without worrying about corrupting state.
    ///
    /// Returns Ok(true) if initialization succeeded, Ok(false) if already initialized.
    ///
    /// # Errors
    /// Returns an error if the underlying Raft initialization fails.
    pub async fn initialize(&self, members: BTreeMap<NodeId, BasicNode>) -> Result<bool> {
        match self.raft.initialize(members).await {
            Ok(()) => Ok(true),
            // openraft returns NotAllowed when already initialized.
            // This is expected for rejoining nodes - just log and continue.
            Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {
                tracing::info!("Raft already initialized (node rejoining cluster)");
                Ok(false)
            }
            Err(e) => Err(Error::Raft(e.to_string())),
        }
    }

    /// Check if Raft has been initialized with membership.
    ///
    /// Returns true if there's an existing membership config (meaning `initialize()`
    /// was called previously or membership was received via replication).
    /// Returns false if Raft is in initial empty state.
    #[must_use]
    pub fn has_membership(&self) -> bool {
        let metrics = self.raft.metrics();
        let membership = Arc::clone(&metrics.borrow_watched().membership_config);
        membership.voter_ids().next().is_some()
    }

    /// Check if this node is the current leader.
    pub async fn is_leader(&self) -> bool {
        self.raft.current_leader().await == Some(self.node_id)
    }

    /// Get the current leader ID.
    pub async fn leader_id(&self) -> Option<NodeId> {
        self.raft.current_leader().await
    }

    /// Get a shared reference to the cluster state for external access.
    /// Returns Arc to avoid expensive clones.
    #[must_use]
    pub fn cluster_state_ref(&self) -> Arc<RwLock<ClusterState>> {
        self.state.clone()
    }

    /// Get a reference to the Raft instance for RPC handling.
    #[must_use]
    pub const fn raft(&self) -> &Raft {
        &self.raft
    }

    /// Get this node's ID.
    #[must_use]
    pub const fn node_id(&self) -> NodeId {
        self.node_id
    }
}

// ============================================================================
// Log Storage Adapter
// ============================================================================

/// Adapter to make `RedbLogStorage` work with openraft's storage traits.
#[derive(Debug)]
pub struct LogStorageAdapter {
    storage: RedbLogStorage,
}

impl LogStorageAdapter {
    /// Wrap a log store.
    ///
    /// Exists so `openraft::testing::log::Suite` can run against this adapter rather
    /// than a hand-mirrored copy of its delegation — a conformance violation in
    /// the adapter itself is only reachable through the real type.
    pub(crate) const fn new(storage: RedbLogStorage) -> Self {
        Self { storage }
    }

    fn entries_in<RB: std::ops::RangeBounds<u64>>(
        &self,
        range: &RB,
    ) -> io::Result<Vec<EntryOf<TypeConfig>>> {
        let start = match range.start_bound() {
            std::ops::Bound::Included(&n) => n,
            std::ops::Bound::Excluded(&n) => n.saturating_add(1),
            std::ops::Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            std::ops::Bound::Included(&n) => n.saturating_add(1),
            std::ops::Bound::Excluded(&n) => n,
            std::ops::Bound::Unbounded => u64::MAX,
        };

        self.storage
            .get_entries(start, end)
            .and_then(|entries| entries.into_iter().map(log_entry_to_openraft).collect())
            .map_err(io::Error::other)
    }

    fn log_state(&self) -> io::Result<LogState<TypeConfig>> {
        let last = self.storage.last_entry().map_err(io::Error::other)?;

        // The real purge point recorded by `purge` — not fabricated from
        // snapshot meta, which would claim a purge that never happened (and
        // with a wrong leader node id), making the leader believe followers
        // are missing logs it still has and full-snapshot them needlessly.
        let last_purged = self
            .storage
            .load_last_purged()
            .map_err(io::Error::other)?
            .map(|p| make_log_id(p.term, p.leader_node_id, p.index));

        // Contract: `last_log_id` is the last present entry, or
        // `last_purged_log_id` when the log is empty.
        let last_log_id = last
            .map(|e| make_log_id(e.term, e.leader_node_id, e.index))
            .or(last_purged);

        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id,
        })
    }

    fn stored_vote(&self) -> io::Result<Option<VoteOf<TypeConfig>>> {
        let vote = self.storage.load_vote().map_err(io::Error::other)?;

        tracing::trace!(
            term = vote.term,
            voted_for = ?vote.voted_for,
            committed = vote.committed,
            "read_vote called"
        );

        if vote.term == 0 && vote.voted_for.is_none() {
            tracing::trace!("read_vote returning None (initial state)");
            return Ok(None);
        }

        // Create vote and restore committed status if it was saved.
        // `save_vote` always persists `Some(node_id)` and node 0 is a reserved
        // sentinel that never runs, so a persisted vote with term > 0 but no
        // `voted_for` is corruption, not a legitimate "voted for nobody" state
        // (which is the term == 0 early-return above). Surface it loudly; the
        // sentinel-0 fallback binds the vote to no real candidate.
        let voted_for = vote.voted_for.unwrap_or_else(|| {
            tracing::error!(
                term = vote.term,
                "Persisted vote has term > 0 but no voted_for — vote store may be corrupt"
            );
            metrics::counter!("pgbattery_vote_missing_voted_for").increment(1);
            0
        });
        let result = if vote.committed {
            VoteOf::<TypeConfig>::new_committed(vote.term, voted_for)
        } else {
            VoteOf::<TypeConfig>::new(vote.term, voted_for)
        };

        tracing::trace!(
            term = vote.term,
            voted_for = ?vote.voted_for,
            committed = vote.committed,
            "read_vote returning Some"
        );
        Ok(Some(result))
    }
}

impl RaftLogReader<TypeConfig> for LogStorageAdapter {
    fn try_get_log_entries<
        RB: std::ops::RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend,
    >(
        &mut self,
        range: RB,
    ) -> impl Future<Output = io::Result<Vec<EntryOf<TypeConfig>>>> + Send {
        std::future::ready(self.entries_in(&range))
    }

    fn read_vote(&mut self) -> impl Future<Output = io::Result<Option<VoteOf<TypeConfig>>>> + Send {
        std::future::ready(self.stored_vote())
    }
}

impl RaftLogStorage<TypeConfig> for LogStorageAdapter {
    type LogReader = Self;

    fn get_log_state(&mut self) -> impl Future<Output = io::Result<LogState<TypeConfig>>> + Send {
        std::future::ready(self.log_state())
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> io::Result<()> {
        tracing::trace!(
            term = vote.leader_id().term,
            node_id = vote.leader_id().node_id,
            committed = vote.is_committed(),
            "save_vote called"
        );
        let v = Vote {
            term: vote.leader_id().term,
            voted_for: Some(vote.leader_id().node_id),
            committed: vote.is_committed(),
        };
        storage_io(&self.storage, move |s| s.save_vote(&v))
            .await
            .map_err(io::Error::other)
    }

    fn get_log_reader(&mut self) -> impl Future<Output = Self::LogReader> + Send {
        std::future::ready(Self {
            storage: self.storage.clone(),
        })
    }

    /// Appends are durable before the flush callback fires, and the fsync is
    /// awaited inline — openraft cannot pipeline the next batch into storage
    /// during a flush. Combined with the per-apply-batch `last_applied`
    /// persistence, sustained write throughput ceilings at roughly half the
    /// disk's fsync rate (hundreds of batches/s on ordinary SSDs). That is
    /// orders of magnitude above this log's workload, coordination entries
    /// alone, so simplicity wins over pipelining here. Revisit only if the
    /// log ever carries a high-rate command stream.
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let log_entries: Vec<LogEntry> = entries
            .into_iter()
            .map(|e| {
                tracing::trace!(
                    log_id = ?e.log_id,
                    payload_type = match &e.payload {
                        EntryPayload::Normal(_) => "Normal",
                        EntryPayload::Membership(_) => "Membership",
                        EntryPayload::Blank => "Blank",
                    },
                    "Converting entry"
                );
                openraft_to_log_entry(e)
            })
            .collect();

        if log_entries.is_empty() {
            tracing::trace!("append() called with no entries (flush notification only)");
        } else {
            tracing::trace!(
                count = log_entries.len(),
                indices = ?log_entries.iter().map(|e| e.index).collect::<Vec<_>>(),
                terms = ?log_entries.iter().map(|e| e.term).collect::<Vec<_>>(),
                "Appending log entries to storage"
            );
            if let Err(e) = storage_io(&self.storage, move |s| s.append_entries(&log_entries)).await
            {
                // Storage failed. openraft's `RaftLogStorage::append` contract:
                // the implementation MUST call `callback.io_completed(...)` to
                // notify completion (success OR failure). Returning Err alone
                // leaves the openraft core waiting for a flush ack that never
                // arrives — a hard livelock on the AppendEntries path any time
                // storage hiccups (disk full, I/O error). Notify failure
                // first, then propagate.
                tracing::error!(error = %e, "Log append failed — notifying openraft");
                metrics::counter!("pgbattery_log_append_failures").increment(1);
                callback.io_completed(Err(io::Error::other(e.to_string())));
                return Err(io::Error::other(e));
            }
        }

        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<TypeConfig>>) -> io::Result<()> {
        let from = last.map_or(0, |id| id.index.saturating_add(1));
        storage_io(&self.storage, move |s| s.delete_from(from))
            .await
            .map_err(io::Error::other)
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> io::Result<()> {
        tracing::debug!(
            purge_index = log_id.index,
            "Purging logs covered by snapshot"
        );
        let purge = PurgedLogId {
            term: log_id.leader_id.term,
            leader_node_id: log_id.leader_id.node_id,
            index: log_id.index,
        };
        storage_io(&self.storage, move |s| s.delete_up_to(&purge))
            .await
            .map_err(io::Error::other)
    }
}

// ============================================================================
// State Machine Store
// ============================================================================

/// State machine that manages cluster state.
#[derive(Debug)]
pub struct StateMachineStore {
    state: Arc<RwLock<ClusterState>>,
    storage: RedbLogStorage,
    /// `last_applied_index + 1`, 0 when nothing is applied: index 0 is a real
    /// entry. Mirrors redb's `last_applied`, so `apply` reads no transaction.
    applied_end: Arc<std::sync::atomic::AtomicU64>,
}

/// The applied position and membership `RaftStateMachine::applied_state` reports.
type AppliedState = (Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>);

impl StateMachineStore {
    /// `applied_state`, which openraft calls before any `apply`, seeds
    /// `applied_end` from redb.
    pub(crate) fn new(state: Arc<RwLock<ClusterState>>, storage: RedbLogStorage) -> Self {
        Self {
            state,
            storage,
            applied_end: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    fn load_applied_state(&self) -> Result<AppliedState> {
        let last_applied = self.storage.load_last_applied()?;
        self.applied_end.store(
            last_applied
                .last_applied_index
                .map_or(0, |i| i.saturating_add(1)),
            std::sync::atomic::Ordering::Relaxed,
        );

        let log_id = last_applied_log_id(&last_applied);

        let membership = match applied_membership(&self.storage)? {
            Some(applied) => local_to_stored_membership(&applied)?,
            None => StoredMembershipOf::<TypeConfig>::default(),
        };

        tracing::debug!(
            last_applied_log_id = ?log_id,
            membership_log_id = ?membership.log_id(),
            has_voters = membership.membership().voter_ids().count() > 0,
            "applied_state called"
        );

        Ok((log_id, membership))
    }
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    fn applied_state(&mut self) -> impl Future<Output = io::Result<AppliedState>> + Send {
        std::future::ready(self.load_applied_state().map_err(io::Error::other))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + OptionalSend,
    {
        // Answered only once the batch is durable.
        let mut responses = Vec::new();
        let mut last_applied_log_id: Option<LogIdOf<TypeConfig>> = None;
        let applied_end = self.applied_end.load(std::sync::atomic::Ordering::Relaxed);

        while let Some((entry, responder)) = entries.try_next().await? {
            if Self::is_duplicate_entry(&entry, applied_end) {
                responses.push((responder, ClusterResponse::applied()));
                continue;
            }
            tracing::debug!(
                log_id = ?entry.log_id,
                payload_type = match &entry.payload {
                    EntryPayload::Normal(_) => "Normal",
                    EntryPayload::Membership(_) => "Membership",
                    EntryPayload::Blank => "Blank",
                },
                "Applying entry"
            );
            last_applied_log_id = Some(entry.log_id);

            let response = match entry.payload {
                EntryPayload::Normal(req) => ClusterResponse {
                    success: true,
                    outcome: self.apply_normal_entry(entry.log_id.index, req),
                },
                EntryPayload::Membership(ref membership) => {
                    self.apply_membership_entry_atomic(entry.log_id, membership)
                        .await
                        .map_err(io::Error::other)?;
                    ClusterResponse::applied()
                }
                EntryPayload::Blank => {
                    self.state.write().note_applied(entry.log_id.index);
                    ClusterResponse::applied()
                }
            };
            responses.push((responder, response));
        }

        if let Some(log_id) = last_applied_log_id {
            self.persist_last_applied(log_id)
                .await
                .map_err(io::Error::other)?;
        }
        for (responder, response) in responses {
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    fn get_snapshot_builder(&mut self) -> impl Future<Output = Self::SnapshotBuilder> + Send {
        std::future::ready(Self {
            state: self.state.clone(),
            storage: self.storage.clone(),
            applied_end: self.applied_end.clone(),
        })
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Cursor<Vec<u8>>,
    ) -> io::Result<()> {
        // Unguarded: openraft runs every state-machine call on one task.
        let data = snapshot.into_inner();

        // Decoded before anything changes, so a malformed snapshot is refused whole.
        let state = ClusterState::decode_snapshot(&data).map_err(io::Error::other)?;
        let state = state_at_snapshot_position(state, meta.last_log_id.map(|l| l.index))
            .map_err(io::Error::other)?;

        let snapshot_meta = SnapshotMeta {
            last_applied: log_id_to_last_applied(meta.last_log_id),
            membership: membership_to_local(
                *meta.last_membership.log_id(),
                meta.last_membership.membership(),
            ),
        };
        let installed_end = meta.last_log_id.map_or(0, |l| l.index.saturating_add(1));

        // State first, durable position second, as on every apply path: a
        // builder between the two captures data ahead of its recorded
        // position, which re-delivery skips, never a position its data lacks.
        *self.state.write() = state;

        // One transaction: a restart must not pair this data with an older
        // applied position or membership.
        storage_io(&self.storage, move |s| {
            s.save_installed_snapshot(&snapshot_meta, &data)
        })
        .await
        .map_err(io::Error::other)?;
        self.applied_end
            .store(installed_end, std::sync::atomic::Ordering::Relaxed);

        tracing::info!(last_log_id = ?meta.last_log_id, "Installed snapshot");

        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<TypeConfig, Cursor<Vec<u8>>>>> {
        let (meta, data) = storage_io(&self.storage, |s| {
            Ok((s.load_snapshot_meta()?, s.load_snapshot_verified()?))
        })
        .await
        .map_err(io::Error::other)?;

        match (meta, data) {
            (Some(meta), Some(data)) => Ok(Some(Snapshot {
                meta: openraft_snapshot_meta(&meta).map_err(io::Error::other)?,
                snapshot: Cursor::new(data),
            })),
            _ => Ok(None),
        }
    }
}

impl StateMachineStore {
    /// `applied_end` is the exclusive end of the applied range
    /// (`last_applied_index + 1`, 0 = nothing applied), so an entry is a
    /// duplicate iff its index falls inside the range.
    fn is_duplicate_entry(entry: &EntryOf<TypeConfig>, applied_end: u64) -> bool {
        if entry.log_id.index >= applied_end {
            return false;
        }
        // Expected during normal openraft re-delivery after a snapshot/replay —
        // debug, not warn, so it doesn't desensitize operators to real warnings.
        tracing::debug!(
            log_id = ?entry.log_id,
            applied_end,
            "Skipping already-applied entry (idempotency protection)"
        );
        true
    }

    fn apply_normal_entry(&self, index: u64, req: ClusterRequest) -> CommandOutcome {
        let mut state = self.state.write();
        tracing::debug!(command = ?req.command, "Applied cluster command");
        let before = CutoverStep::from(&state.cutover);
        let outcome = state.apply_entry(index, req.command);
        let after = CutoverStep::from(&state.cutover);
        if before != after {
            // Under the lock, so whatever acts on this entry is traced after it.
            spec_trace::record(SpecEvent::Cutover {
                index,
                before,
                after,
            });
        }
        drop(state);
        outcome
    }

    /// Refuse to make durable a position the in-memory state does not yet
    /// reflect. Every writer of the durable position goes through here, so a
    /// snapshot builder can never record a position ahead of its data.
    fn ensure_state_reflects(&self, index: u64) -> Result<()> {
        if self.state.read().reflects(index) {
            return Ok(());
        }
        Err(Error::Storage(format!(
            "refusing to persist applied index {index} ahead of the state it describes"
        )))
    }

    /// Persist the membership and the applied position in one transaction.
    async fn apply_membership_entry_atomic(
        &self,
        log_id: LogIdOf<TypeConfig>,
        membership: &Membership<NodeId, BasicNode>,
    ) -> Result<()> {
        let local_membership = membership_to_local(Some(log_id), membership);
        let (voters, learners) = split_membership_nodes(&local_membership);
        let last_applied_state = log_id_to_last_applied(Some(log_id));

        let configs_len = local_membership.configs.len();
        let nodes_len = local_membership.nodes.len();
        {
            let mut state = self.state.write();
            if !state.reflects(log_id.index) {
                sync_membership_into(&mut state, &voters, &learners);
                state.note_applied(log_id.index);
            }
        }
        self.ensure_state_reflects(log_id.index)?;
        storage_io(&self.storage, move |s| {
            s.save_applied_membership_and_last_applied(&local_membership, &last_applied_state)
        })
        .await?;
        // Keep the applied-range mirror in sync so the trailing
        // `persist_last_applied` in the batch can short-circuit.
        self.applied_end.store(
            log_id.index.saturating_add(1),
            std::sync::atomic::Ordering::Relaxed,
        );
        tracing::info!(
            configs = configs_len,
            nodes = nodes_len,
            log_index = log_id.index,
            is_joint = configs_len > 1,
            "Applied membership configuration"
        );
        Ok(())
    }

    async fn persist_last_applied(&self, log_id: LogIdOf<TypeConfig>) -> Result<()> {
        use std::sync::atomic::Ordering;

        // A batch ending in a membership entry has persisted it already.
        let applied_end = self.applied_end.load(Ordering::Relaxed);
        if log_id.index.saturating_add(1) <= applied_end {
            tracing::trace!(
                term = log_id.leader_id.term,
                index = log_id.index,
                applied_end,
                "Skipping last_applied persist (index unchanged)"
            );
            return Ok(());
        }

        self.ensure_state_reflects(log_id.index)?;
        let last_applied_state = log_id_to_last_applied(Some(log_id));
        storage_io(&self.storage, move |s| {
            s.save_last_applied(&last_applied_state)
        })
        .await?;
        self.applied_end
            .store(log_id.index.saturating_add(1), Ordering::Relaxed);
        tracing::debug!(
            term = log_id.leader_id.term,
            index = log_id.index,
            "Saved last applied state"
        );
        Ok(())
    }
}

/// Reconcile a `ClusterState`'s membership-derived fields with an applied
/// membership config: voter/learner sets and removal of departed nodes.
/// Shared by the live apply path and the startup replay.
fn sync_membership_into(
    state: &mut ClusterState,
    voters: &[(NodeId, String)],
    learners: &[(NodeId, String)],
) {
    let mut membership_node_ids: std::collections::HashSet<NodeId> =
        std::collections::HashSet::new();

    track_membership_nodes(state, voters, &mut membership_node_ids, false);
    track_membership_nodes(state, learners, &mut membership_node_ids, true);

    let nodes_to_remove: Vec<NodeId> = state
        .nodes
        .keys()
        .filter(|id| !membership_node_ids.contains(id))
        .copied()
        .collect();
    for node_id in nodes_to_remove {
        state.apply(ClusterCommand::RemoveNode(node_id));
        tracing::info!(
            node_id,
            "Removed node from ClusterState (no longer in membership)"
        );
    }

    state.voter_ids = voters.iter().map(|(id, _)| *id).collect();
    state.learner_ids = learners.iter().map(|(id, _)| *id).collect();
}

fn track_membership_nodes(
    state: &ClusterState,
    members: &[(NodeId, String)],
    membership_node_ids: &mut std::collections::HashSet<NodeId>,
    learner: bool,
) {
    for (node_id, raft_addr_str) in members {
        membership_node_ids.insert(*node_id);
        if state.nodes.contains_key(node_id) {
            continue;
        }
        if learner {
            tracing::error!(
                node_id = *node_id,
                raft_addr = %raft_addr_str,
                "Learner not found in ClusterState - join request should have pre-populated addresses"
            );
        } else {
            tracing::error!(
                node_id = *node_id,
                raft_addr = %raft_addr_str,
                "Node not found in ClusterState - join request should have pre-populated addresses"
            );
        }
    }
}

impl StateMachineStore {
    async fn snapshot_now(&self) -> Result<SnapshotOf<TypeConfig, Cursor<Vec<u8>>>> {
        // Position first, state second: writers move the state first, so the
        // clone is never behind the position recorded with it.
        let (last_applied, persisted_membership) = self.storage.load_applied_position()?;
        let state_snapshot: ClusterState = self.state.read().clone();
        if let Some(index) = last_applied.last_applied_index
            && !state_snapshot.reflects(index)
        {
            return Err(Error::Storage(format!(
                "state machine is behind its durable position {index}"
            )));
        }
        let data = postcard::to_allocvec(&state_snapshot)?;

        // Before the first membership entry is applied, the live state names
        // the voters.
        let membership = persisted_membership.unwrap_or_else(|| LocalStoredMembership {
            log_id_index: None,
            log_id_term: None,
            log_id_leader_node_id: 0,
            configs: vec![state_snapshot.voter_ids.iter().copied().collect()],
            nodes: state_snapshot
                .nodes
                .iter()
                .map(|(id, n)| (*id, n.raft_addr.to_string()))
                .collect(),
        });

        let local = SnapshotMeta {
            last_applied,
            membership,
        };
        let meta = openraft_snapshot_meta(&local)?;
        let data = storage_io(&self.storage, move |s| {
            s.save_snapshot(&local, &data)?;
            Ok(data)
        })
        .await?;

        tracing::info!(last_log_id = ?meta.last_log_id, "Built snapshot");
        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<TypeConfig, Cursor<Vec<u8>>>> {
        self.snapshot_now().await.map_err(io::Error::other)
    }
}

// ============================================================================
// Network Factory
// ============================================================================

/// Factory for creating network connections to other nodes.
#[derive(Debug)]
pub struct NetworkFactory {
    peers: Vec<PeerConfig>,
    /// Shared RPC client (may have TLS configured)
    rpc_client: RaftRpcClient,
    /// Configured heartbeat interval, the floor of [`unreachable_backoff`].
    heartbeat: Duration,
}

impl NetworkFactory {
    #[must_use]
    pub const fn new(
        peers: Vec<PeerConfig>,
        heartbeat: Duration,
        rpc_client: RaftRpcClient,
    ) -> Self {
        Self {
            peers,
            rpc_client,
            heartbeat,
        }
    }
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = NetworkConnection;

    fn new_client(
        &mut self,
        target: NodeId,
        node: &BasicNode,
    ) -> impl Future<Output = Self::Network> + Send {
        // Use the address from openraft's membership (node.addr) first,
        // fall back to our peers config if parsing fails
        let addr = node.addr.parse::<SocketAddr>().ok().or_else(|| {
            self.peers
                .iter()
                .find(|p| p.id == target)
                .map(|p| p.raft_addr)
        });

        std::future::ready(NetworkConnection {
            target_addr: addr,
            rpc_client: self.rpc_client.clone(),
            conn: None,
            heartbeat: self.heartbeat,
        })
    }
}

/// Sleep intervals between attempts to reach a peer, from one heartbeat
/// interval doubling to four.
fn unreachable_backoff(heartbeat: Duration) -> impl Iterator<Item = Duration> {
    let cap = heartbeat * 4;
    std::iter::successors(Some(heartbeat), move |d| Some((*d * 2).min(cap)))
}

/// Network connection to a single Raft peer.
#[derive(Debug)]
pub struct NetworkConnection {
    target_addr: Option<SocketAddr>,
    /// RPC client for making requests
    rpc_client: RaftRpcClient,
    /// Persistent framed connection to this peer, reused across RPCs so
    /// every 250 ms heartbeat doesn't pay TCP connect + TLS handshake. The
    /// client `take()`s it for the duration of each exchange and
    /// re-establishes it on failure (see `RaftRpcClient::request`).
    conn: Option<super::network::PeerConnection>,
    /// Configured heartbeat interval, the floor of [`unreachable_backoff`].
    heartbeat: Duration,
}

impl NetworkConnection {
    /// One RPC to this peer.
    ///
    /// Every failure is `Unreachable`, the one error openraft backs off on:
    /// the client has already reconnected and retried once.
    async fn call<Q, R>(
        &mut self,
        rpc: RpcType,
        req: &Q,
    ) -> std::result::Result<R, Unreachable<TypeConfig>>
    where
        Q: Serialize + Sync,
        R: serde::de::DeserializeOwned,
    {
        let Some(addr) = self.target_addr else {
            return Err(Unreachable::new(&io::Error::new(
                io::ErrorKind::NotFound,
                "no address for this peer in membership or peer config",
            )));
        };
        self.rpc_client
            .call(&mut self.conn, addr, rpc, req)
            .await
            .map_err(|e| {
                tracing::warn!(%addr, ?rpc, error = %e, "Raft RPC failed");
                Unreachable::new(&e)
            })
    }
}

impl RaftNetworkV2<TypeConfig> for NetworkConnection {
    type SnapshotData = Cursor<Vec<u8>>;

    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(unreachable_backoff(self.heartbeat)))
    }

    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let reply: StreamAppendResult<TypeConfig> = self.call(RpcType::AppendEntries, &req).await?;
        Ok(reply.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        req: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(self.call(RpcType::Vote, &req).await?)
    }

    async fn pre_vote(
        &mut self,
        req: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(self.call(RpcType::PreVote, &req).await?)
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Cursor<Vec<u8>>>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> std::result::Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let frame = SnapshotFrame {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner(),
        };
        tokio::select! {
            closed = cancel => Err(closed.into()),
            reply = self.call(RpcType::InstallSnapshot, &frame) => Ok(reply?),
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(self.call(RpcType::TransferLeader, &req).await?)
    }
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Create a `LogId` from term, `node_id`, and index.
fn make_log_id(term: u64, node_id: NodeId, index: u64) -> LogIdOf<TypeConfig> {
    LogIdOf::<TypeConfig>::new(LeaderId { term, node_id }, index)
}

/// The leader: this node, or the one it heard from within a lease.
///
/// openraft names a dead leader until a new term begins, and an isolated node
/// never sees one begin.
#[must_use]
pub fn known_leader(m: &openraft::RaftMetrics<TypeConfig>) -> Option<NodeId> {
    m.current_leader.filter(|&leader| {
        leader == m.id
            || age(m.last_leader_contact).is_some_and(|age| age < super::DEFAULT_LEASE_DURATION)
    })
}

/// A leader, and the members that answered it within the time that a quorum has
/// to. Itself alone on any other node.
pub(super) fn answering(m: &openraft::RaftMetrics<TypeConfig>) -> BTreeSet<NodeId> {
    let quorum_timeout = Duration::from_millis(crate::config::constants::QUORUM_TIMEOUT_MS);
    let others = m.heartbeat.iter().flatten();
    let others = others.filter(|(_, acked)| age(**acked).is_some_and(|age| age < quorum_timeout));
    others.map(|(id, _)| *id).chain([m.id]).collect()
}

/// How long ago openraft made `stamp`, as of now rather than of the metric's
/// publication: a process suspended in between must not see it fresh.
pub(super) fn age(stamp: Option<SerdeInstantOf<TypeConfig>>) -> Option<Duration> {
    // clock-lint: allow — openraft keeps its stamps opaque to any other clock.
    stamp.map(|at| at.elapsed())
}

/// The subset of `RaftMetrics` a decision reads, copied out under the watch
/// borrow so the sender is never blocked.
pub(super) struct MetricsView {
    pub(super) current_leader: Option<NodeId>,
    pub(super) current_term: u64,
    quorum_ack_age: Option<Duration>,
    last_log_index: Option<u64>,
    committed: Option<LogIdOf<TypeConfig>>,
    /// The latest in this node's log, committed or not.
    pub(super) membership_config: Arc<StoredMembershipOf<TypeConfig>>,
    committed_membership_config: Arc<StoredMembershipOf<TypeConfig>>,
}

impl MetricsView {
    /// Every set of voters that may elect: those of the committed membership,
    /// then those of a later one still to commit. A joint membership has two.
    pub(super) fn voter_sets(&self) -> Vec<BTreeSet<NodeId>> {
        let (committed, latest) = (&self.committed_membership_config, &self.membership_config);
        let mut sets = committed.membership().get_joint_config().clone();
        if latest.log_id() != committed.log_id() {
            sets.extend_from_slice(latest.membership().get_joint_config());
        }
        sets
    }

    pub(super) fn from_metrics(m: &openraft::RaftMetrics<TypeConfig>) -> Self {
        Self {
            current_leader: known_leader(m),
            current_term: m.current_term,
            quorum_ack_age: age(m.last_quorum_acked),
            last_log_index: m.last_log_index,
            committed: m.local_committed,
            membership_config: Arc::clone(&m.membership_config),
            committed_membership_config: Arc::clone(&m.committed_membership_config),
        }
    }
}

/// True when `ids` yields exactly the members of `current`.
///
/// Precondition: `ids` yields distinct elements (openraft's membership voter
/// set cannot repeat a node id). Runs on every Raft metrics update, so the
/// unchanged steady state must not allocate.
fn voter_set_matches(
    current: &std::collections::HashSet<NodeId>,
    ids: impl Iterator<Item = NodeId>,
) -> bool {
    let mut count = 0_usize;
    for id in ids {
        if !current.contains(&id) {
            return false;
        }
        count += 1;
    }
    count == current.len()
}

/// Run a redb transaction off the async threads; resolves once it has
/// committed.
///
/// redb panics on a damaged structure, so a panic here is reported as a
/// corrupt store.
async fn storage_io<T, F>(storage: &RedbLogStorage, op: F) -> Result<T>
where
    F: FnOnce(&RedbLogStorage) -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    let (done, outcome) = tokio::sync::oneshot::channel();
    let store = storage.clone();
    storage.disk().run(Box::new(move || {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| op(&store)));
        let is_done = matches!(outcome, Ok(Ok(_)));
        // A dropped receiver is a caller that stopped waiting; the
        // transaction stands.
        drop(done.send(outcome));
        is_done
    }));
    match outcome.await {
        Ok(Ok(result)) => result,
        Ok(Err(panic)) => Err(RedbLogStorage::panic_corruption_error(
            &storage.path_handle(),
            &panic_payload_text(panic.as_ref()),
        )),
        Err(_) => Err(Error::Storage(
            "storage task ended without an outcome".to_string(),
        )),
    }
}

/// `LogId` recorded by a `LastAppliedState`, when anything has been applied.
fn last_applied_log_id(s: &LastAppliedState) -> Option<LogIdOf<TypeConfig>> {
    match (s.last_applied_term, s.last_applied_index) {
        (Some(term), Some(index)) => Some(make_log_id(term, s.last_applied_leader_node_id, index)),
        _ => None,
    }
}

fn log_id_to_last_applied(log_id: Option<LogIdOf<TypeConfig>>) -> LastAppliedState {
    LastAppliedState {
        last_applied_term: log_id.map(|l| l.leader_id.term),
        last_applied_index: log_id.map(|l| l.index),
        last_applied_leader_node_id: log_id.map_or(0, |l| l.leader_id.node_id),
    }
}

fn openraft_snapshot_meta(meta: &SnapshotMeta) -> Result<SnapshotMetaOf<TypeConfig>> {
    Ok(SnapshotMetaOf::<TypeConfig> {
        last_log_id: last_applied_log_id(&meta.last_applied),
        last_membership: local_to_stored_membership(&meta.membership)?,
    })
}

/// Convert an openraft membership (and the log id it was committed at) into
/// the storable full-fidelity form: joint configs and the complete node list.
fn membership_to_local(
    log_id: Option<LogIdOf<TypeConfig>>,
    membership: &Membership<NodeId, BasicNode>,
) -> LocalStoredMembership {
    LocalStoredMembership {
        log_id_index: log_id.map(|l| l.index),
        log_id_term: log_id.map(|l| l.leader_id.term),
        log_id_leader_node_id: log_id.map_or(0, |l| l.leader_id.node_id),
        configs: membership
            .get_joint_config()
            .iter()
            .map(|config| config.iter().copied().collect())
            .collect(),
        nodes: membership
            .nodes()
            .map(|(id, node)| (*id, node.addr.clone()))
            .collect(),
    }
}

/// Openraft's membership from the stored form: joint configs preserved, nodes
/// outside every config remain learners.
fn openraft_membership(local: &LocalStoredMembership) -> Result<Membership<NodeId, BasicNode>> {
    let configs: Vec<BTreeSet<NodeId>> = local
        .configs
        .iter()
        .map(|config| config.iter().copied().collect())
        .collect();
    let all_nodes: BTreeMap<NodeId, BasicNode> = local
        .nodes
        .iter()
        .map(|(id, addr)| (*id, BasicNode { addr: addr.clone() }))
        .collect();
    Membership::new(configs, all_nodes)
        .map_err(|e| Error::Storage(format!("stored membership names an unknown voter: {e}")))
}

fn local_to_stored_membership(
    local: &LocalStoredMembership,
) -> Result<StoredMembershipOf<TypeConfig>> {
    let log_id = match (local.log_id_term, local.log_id_index) {
        (Some(term), Some(index)) => Some(make_log_id(term, local.log_id_leader_node_id, index)),
        _ => None,
    };
    Ok(StoredMembershipOf::<TypeConfig>::new(
        log_id,
        openraft_membership(local)?,
    ))
}

/// Node-id/raft-address pairs for one side of a membership split.
type MembershipNodes = Vec<(NodeId, String)>;

/// Split a stored membership's node list into `(voters, learners)` by config
/// membership.
fn split_membership_nodes(local: &LocalStoredMembership) -> (MembershipNodes, MembershipNodes) {
    let voter_ids: std::collections::HashSet<NodeId> = local
        .configs
        .iter()
        .flat_map(|c| c.iter().copied())
        .collect();
    local
        .nodes
        .iter()
        .cloned()
        .partition(|(id, _)| voter_ids.contains(id))
}

/// Reconcile snapshot data with the position its metadata records.
///
/// Data captured ahead of its position is expected and harmless: re-delivery
/// skips what it reflects. Data that does not record a position predates the
/// field and reflects exactly its metadata. Data behind its position would
/// silently drop the entries in between, so it is refused.
fn state_at_snapshot_position(
    mut state: ClusterState,
    position: Option<u64>,
) -> Result<ClusterState> {
    let Some(position) = position else {
        return Ok(state);
    };
    match state.applied_index {
        None => state.applied_index = Some(position),
        Some(applied) if applied < position => {
            return Err(Error::Storage(format!(
                "snapshot data reflects index {applied} but its metadata records {position}"
            )));
        }
        Some(_) => {}
    }
    Ok(state)
}

/// The membership this node last applied, or the one its snapshot carries;
/// `None` before it has either.
fn applied_membership(storage: &RedbLogStorage) -> Result<Option<LocalStoredMembership>> {
    if let Some(applied) = storage.load_applied_membership()? {
        return Ok(Some(applied));
    }
    Ok(storage.load_snapshot_meta()?.map(|meta| meta.membership))
}

/// Load the persisted state-machine snapshot as the startup rebuild base.
///
/// Returns the deserialized state plus the first log index whose effects are
/// NOT included in it. With no snapshot, the base is empty and replay starts
/// from the beginning of the log.
fn load_snapshot_state(storage: &RedbLogStorage) -> Result<(ClusterState, u64)> {
    let Some(meta) = storage.load_snapshot_meta()? else {
        return Ok((ClusterState::new(), 0));
    };
    let data = storage.load_snapshot_verified()?.ok_or_else(|| {
        Error::Storage("snapshot metadata present without snapshot data".to_string())
    })?;
    let state = ClusterState::decode_snapshot(&data)?;
    let position = meta.last_applied.last_applied_index;
    let state = state_at_snapshot_position(state, position)?;
    Ok((state, position.map_or(0, |i| i.saturating_add(1))))
}

/// Re-apply the effects of log entries in `[from, last_applied]` to `state`.
///
/// Entries beyond `last_applied` are present in the log but not yet
/// committed-and-applied; openraft delivers them through `apply` once
/// committed, so they must not be replayed here.
fn replay_applied_entries(
    storage: &RedbLogStorage,
    state: &mut ClusterState,
    from: u64,
) -> Result<()> {
    let last_applied = storage.load_last_applied()?;
    let Some(last) = last_applied.last_applied_index else {
        return Ok(());
    };
    if from > last {
        return Ok(());
    }
    for entry in storage.get_entries(from, last.saturating_add(1))? {
        match entry.payload {
            LogEntryPayload::Normal(cmd) => {
                // Replay only rebuilds state; an out-of-phase entry was
                // already a no-op when it was first applied.
                let _outcome = state.apply_entry(entry.index, cmd);
            }
            LogEntryPayload::Membership(membership) => {
                if !state.reflects(entry.index) {
                    let (voters, learners) = split_membership_nodes(&membership);
                    sync_membership_into(state, &voters, &learners);
                    state.note_applied(entry.index);
                }
            }
            LogEntryPayload::Blank => state.note_applied(entry.index),
        }
    }
    Ok(())
}

/// Convert our `LogEntry` to openraft's.
fn log_entry_to_openraft(entry: LogEntry) -> Result<EntryOf<TypeConfig>> {
    let payload = match entry.payload {
        LogEntryPayload::Blank => EntryPayload::Blank,
        LogEntryPayload::Normal(cmd) => EntryPayload::Normal(ClusterRequest { command: cmd }),
        LogEntryPayload::Membership(stored) => {
            EntryPayload::Membership(openraft_membership(&stored)?)
        }
    };

    Ok(EntryOf::<TypeConfig> {
        log_id: make_log_id(entry.term, entry.leader_node_id, entry.index),
        payload,
    })
}

/// Convert openraft's entry to our `LogEntry`.
fn openraft_to_log_entry(entry: EntryOf<TypeConfig>) -> LogEntry {
    let payload = match entry.payload {
        EntryPayload::Blank => LogEntryPayload::Blank,
        EntryPayload::Normal(req) => LogEntryPayload::Normal(req.command),
        EntryPayload::Membership(membership) => {
            LogEntryPayload::Membership(membership_to_local(Some(entry.log_id), &membership))
        }
    };

    LogEntry {
        index: entry.log_id.index,
        term: entry.log_id.leader_id.term,
        leader_node_id: entry.log_id.leader_id.node_id,
        payload,
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;
    use crate::governor::state_machine::ClusterCommand;

    /// A `NetworkConnection` aimed at a port nothing is listening on.
    async fn connection_to_a_closed_port() -> NetworkConnection {
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        NetworkConnection {
            target_addr: Some(addr),
            rpc_client: RaftRpcClient::new(None),
            conn: None,
            heartbeat: Duration::from_millis(250),
        }
    }

    #[tokio::test]
    async fn a_refused_peer_is_reported_unreachable_so_openraft_backs_off() {
        // NetworkError would have openraft retry at once, and a refused
        // connect refuses again instantly: thousands of attempts a second
        // against a peer that is simply down.
        let mut conn = connection_to_a_closed_port().await;
        let appended = conn
            .append_entries(
                AppendEntriesRequest {
                    vote: openraft::Vote::new(1, 1),
                    prev_log_id: None,
                    entries: vec![],
                    leader_commit: None,
                },
                RPCOption::new(Duration::from_secs(1)),
            )
            .await;
        let Err(err) = appended else {
            panic!("nothing is listening on that port");
        };
        assert!(
            matches!(err, RPCError::Unreachable(_)),
            "expected Unreachable, got {err:?}"
        );

        let mut conn = connection_to_a_closed_port().await;
        let voted = conn
            .vote(
                VoteRequest::new(openraft::Vote::new(1, 1), None),
                RPCOption::new(Duration::from_secs(1)),
            )
            .await;
        let Err(err) = voted else {
            panic!("nothing is listening on that port");
        };
        assert!(
            matches!(err, RPCError::Unreachable(_)),
            "expected Unreachable, got {err:?}"
        );
    }

    #[tokio::test]
    async fn a_peer_with_no_address_is_unreachable_rather_than_retried_at_once() {
        let mut conn = NetworkConnection {
            target_addr: None,
            rpc_client: RaftRpcClient::new(None),
            conn: None,
            heartbeat: Duration::from_millis(250),
        };
        let voted = conn
            .vote(
                VoteRequest::new(openraft::Vote::new(1, 1), None),
                RPCOption::new(Duration::from_secs(1)),
            )
            .await;
        let Err(err) = voted else {
            panic!("no address to dial");
        };
        assert!(
            matches!(err, RPCError::Unreachable(_)),
            "expected Unreachable, got {err:?}"
        );
    }

    #[tokio::test]
    async fn unreachable_backoff_runs_from_one_heartbeat_to_four_forever() {
        // Read through `backoff()` — openraft only consults that, so an
        // unused iterator would leave the default 500 ms constant in force.
        let conn = connection_to_a_closed_port().await;
        let waits: Vec<Duration> = conn.backoff().unwrap().take(6).collect();
        assert_eq!(
            waits,
            vec![
                Duration::from_millis(250),
                Duration::from_millis(500),
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
            ]
        );
    }

    #[test]
    fn voter_set_matches_is_allocation_free_and_correct() {
        let current: std::collections::HashSet<NodeId> = (1..=5).collect();
        let (matched, stats) = crate::alloc_meter::measure(|| voter_set_matches(&current, 1..=5));
        assert!(matched);
        assert_eq!(
            stats.count, 0,
            "steady-state voter compare must not allocate: {stats:?}"
        );
        assert!(!voter_set_matches(&current, 1..=4), "subset must differ");
        assert!(!voter_set_matches(&current, 1..=6), "superset must differ");
        assert!(
            !voter_set_matches(&current, [1, 2, 3, 4, 6].into_iter()),
            "same size, different member must differ"
        );
        assert!(!voter_set_matches(&current, std::iter::empty()));
    }

    #[test]
    fn test_fence_state_unfenced() {
        let f = FenceState::unfenced();
        assert!(!f.fenced, "unfenced() must have fenced=false");
        assert!(f.has_quorum, "unfenced() must have has_quorum=true");
    }

    #[test]
    fn test_fence_state_fenced_no_quorum() {
        let f = FenceState {
            fenced: true,
            has_quorum: false,
            ..FenceState::unfenced()
        };
        assert!(f.fenced);
        assert!(!f.has_quorum);
    }

    #[test]
    fn test_cluster_request_serde_roundtrip() {
        let req = ClusterRequest {
            command: ClusterCommand::RemoveNode(42),
        };
        let json = serde_json::to_string(&req).unwrap();
        let decoded: ClusterRequest = serde_json::from_str(&json).unwrap();
        assert!(matches!(decoded.command, ClusterCommand::RemoveNode(42)));
    }

    #[test]
    fn test_cluster_response_serde_roundtrip() {
        for success in [true, false] {
            for outcome in [CommandOutcome::Applied, CommandOutcome::OutOfOrder] {
                let resp = ClusterResponse { success, outcome };
                let json = serde_json::to_string(&resp).unwrap();
                let decoded: ClusterResponse = serde_json::from_str(&json).unwrap();
                assert_eq!(decoded.success, success);
                assert_eq!(decoded.outcome, outcome);
            }
        }
    }

    /// Not the authority and no confirmed address means hold.
    #[test]
    fn cutover_projection_holds_when_authority_is_elsewhere() {
        use crate::governor::state_machine::{CutoverAuthorityState, CutoverPhase};

        let idle = CutoverAuthorityState::default();
        assert_eq!(
            Governor::cutover_authority_projection(&idle, "blue-1", None),
            (true, None)
        );

        let sealed = CutoverAuthorityState {
            phase: CutoverPhase::Sealed,
            authority_cluster_id: Some("blue-1".into()),
            ..CutoverAuthorityState::default()
        };
        assert_eq!(
            Governor::cutover_authority_projection(&sealed, "blue-1", None),
            (false, None),
            "sealed donor holds its clients rather than routing them"
        );

        // A recipient that has never applied a cutover entry is fenced by
        // config, so a second Raft group cannot elect itself into authority
        // simply by booting.
        assert_eq!(
            Governor::cutover_authority_projection(&idle, "green-1", Some("blue-1")),
            (false, None),
            "a cluster awaiting authority does not hold it"
        );

        let transferred = CutoverAuthorityState {
            phase: CutoverPhase::Transferred,
            authority_cluster_id: Some("green-1".into()),
            target_pg_addr: Some("10.9.0.4:5434".into()),
            ..CutoverAuthorityState::default()
        };
        let (authority, relay) =
            Governor::cutover_authority_projection(&transferred, "blue-1", None);
        assert!(!authority);
        assert_eq!(relay, Some("10.9.0.4:5434".parse().unwrap()));

        // Once its own log records the handoff, the recipient's config no
        // longer speaks.
        let received = CutoverAuthorityState {
            phase: CutoverPhase::Transferred,
            authority_cluster_id: Some("green-1".into()),
            epoch: 1,
            ..CutoverAuthorityState::default()
        };
        assert_eq!(
            Governor::cutover_authority_projection(&received, "green-1", Some("blue-1")),
            (true, None),
            "a committed handoff overrides the config fence"
        );

        let unparseable = CutoverAuthorityState {
            target_pg_addr: Some("not-an-address".into()),
            ..transferred
        };
        assert_eq!(
            Governor::cutover_authority_projection(&unparseable, "blue-1", None),
            (false, None),
            "an address that does not parse is a hold, not a guess"
        );
    }

    #[test]
    fn test_fence_state_equality() {
        assert_eq!(FenceState::unfenced(), FenceState::unfenced());
        assert_ne!(
            FenceState::unfenced(),
            FenceState {
                fenced: true,
                has_quorum: false,
                ..FenceState::unfenced()
            }
        );
    }

    const QUORUM_TIMEOUT: Duration =
        Duration::from_millis(crate::config::constants::QUORUM_TIMEOUT_MS);

    #[test]
    fn a_leader_without_a_recent_quorum_ack_has_no_quorum() {
        for age in [None, Some(QUORUM_TIMEOUT), Some(QUORUM_TIMEOUT * 6)] {
            assert!(!Governor::has_quorum_decision(true, true, 3, age));
        }
    }

    #[test]
    fn a_leader_with_a_recent_quorum_ack_has_quorum() {
        for age in [Duration::ZERO, QUORUM_TIMEOUT / 2] {
            assert!(Governor::has_quorum_decision(true, true, 3, Some(age)));
        }
    }

    /// The lease runs from the ack, counted back from an instant read before
    /// the ack's age was.
    #[test]
    fn a_quorum_ack_is_placed_by_its_age() {
        let observed_at = Instant::now();
        let acked_at = |voters, age| Governor::quorum_acked_at(observed_at, voters, age);
        let age = Duration::from_millis(900);
        assert_eq!(acked_at(3, Some(age)), observed_at.checked_sub(age));
        assert_eq!(acked_at(3, Some(Duration::from_secs(1))), None);
        assert_eq!(acked_at(3, None), None);
        assert_eq!(acked_at(1, None), Some(observed_at));
    }

    #[test]
    fn sole_voter_is_its_own_quorum() {
        // A single-voter cluster is always its own quorum regardless of ack age.
        assert!(Governor::has_quorum_decision(true, true, 1, None));
        assert!(Governor::has_quorum_decision(
            true,
            true,
            1,
            Some(QUORUM_TIMEOUT * 10)
        ));
    }

    #[test]
    fn follower_quorum_tracks_visible_leader() {
        // A follower "has quorum" iff it can see a leader; quorum-ack age is
        // irrelevant for non-leaders.
        assert!(Governor::has_quorum_decision(false, true, 3, None));
        assert!(!Governor::has_quorum_decision(
            false,
            false,
            3,
            Some(Duration::ZERO)
        ));
    }

    // ---- Hold-down anchor lifecycle ----

    #[test]
    fn stale_anchor_cleared_when_another_node_leads() {
        // A different node is the stable leader: clear the anchor.
        assert!(Governor::should_clear_stale_failover_anchor(Some(7), false));
        // We are the leader: keep the anchor (promote consumes it).
        assert!(!Governor::should_clear_stale_failover_anchor(Some(3), true));
        // Leaderless (mid-failover): keep/stamp, don't clear.
        assert!(!Governor::should_clear_stale_failover_anchor(None, false));
    }

    // ---- Term-advance hold-down anchor (RW-1) ----

    #[test]
    fn a_term_advance_while_leaderless_moves_the_anchor() {
        // Mid-failover: this node is campaigning, or watching somebody else
        // campaign. Either way a majority is moving past the deposed leader's
        // term right now, which is the bound the hold-down needs.
        assert!(Governor::should_anchor_term_advance(4, 5, None, false));
    }

    #[test]
    fn a_term_advance_on_the_winning_edge_moves_the_anchor() {
        // The watch collapsed none → self: the leaderless edge was never
        // observed, but the term advance across it was.
        assert!(Governor::should_anchor_term_advance(4, 5, Some(3), true));
    }

    #[test]
    fn a_steady_term_leaves_the_anchor_alone() {
        // Heartbeat ticks must not push the anchor forward forever, or a
        // leader would never clear its own hold-down.
        assert!(!Governor::should_anchor_term_advance(5, 5, Some(3), true));
        assert!(!Governor::should_anchor_term_advance(5, 5, None, false));
    }

    #[test]
    fn a_term_advance_under_another_leader_does_not_re_anchor() {
        // A different node won this term. `should_clear_stale_failover_anchor`
        // is dropping the anchor on this same tick; re-stamping would put back
        // exactly the stale value that clear exists to remove.
        assert!(!Governor::should_anchor_term_advance(4, 5, Some(7), false));
    }

    #[test]
    fn bootstrap_does_not_arm_a_holddown_against_nobody() {
        // Term 0 means this node has never been in a term, so there is no
        // predecessor whose lease could still be running. `Raft::initialize`
        // takes term 0 → 1; holding the first promotion for a lease duration
        // would delay every cluster creation to guard against no one.
        assert!(!Governor::should_anchor_term_advance(0, 1, Some(3), true));
        assert!(!Governor::should_anchor_term_advance(0, 1, None, false));
    }

    #[test]
    fn a_retried_election_promotes_on_the_winning_term_not_the_first_one() {
        // The RW-1 shape, in one node's decisions — the same behaviour
        // `tla/lease_fencing.inv-anchor-not-restamped.cfg` makes TLC produce.
        // Node 3 sees the leader vanish at term 4 and stamps its anchor, its
        // term-5 candidacy does not win, and its term-6 attempt does, a full
        // lease later. The deposed leader's last quorum
        // ack is bounded by the vote that unseated it, not by node 3's first
        // observation, so promoting on the term-4 anchor leaves both writable
        // until the deposed leader's quorum-loss self-fence catches up.
        const SELF_ID: NodeId = 3;
        let lease = crate::governor::DEFAULT_LEASE_DURATION;
        let lost_at = Instant::now();

        // Term 5: this node campaigns and loses. Still leaderless, so the
        // anchor follows the term.
        let campaign_at = lost_at + Duration::from_millis(50);
        assert!(Governor::should_anchor_term_advance(4, 5, None, false));

        // A full lease passes with no leader, then the retry wins. An anchor
        // left at the first observation is spent by now — this assertion is
        // the defect, stated as the arithmetic that produces it.
        let retry_at = campaign_at + lease + Duration::from_millis(10);
        assert_eq!(
            crate::governor::reconciler::follow::promotion_lease_holddown(
                Some(lost_at),
                retry_at,
                lease
            ),
            None,
            "the first observation has counted out; promoting on it is the split-brain"
        );

        // Term 6 arrives coalesced with the win, so the leaderless edge is
        // never seen — the term advance is the only signal left, and it is
        // enough.
        assert!(Governor::should_anchor_term_advance(
            5,
            6,
            Some(SELF_ID),
            true
        ));

        // The gate now measures the winning candidacy and holds through it.
        assert_eq!(
            crate::governor::reconciler::follow::promotion_lease_holddown(
                Some(retry_at),
                retry_at,
                lease
            ),
            Some(Duration::ZERO)
        );
        assert!(
            crate::governor::reconciler::follow::promotion_lease_holddown(
                Some(retry_at),
                retry_at + lease.saturating_sub(Duration::from_millis(1)),
                lease
            )
            .is_some(),
            "the hold-down must still be running one millisecond short of a lease"
        );
        assert_eq!(
            crate::governor::reconciler::follow::promotion_lease_holddown(
                Some(retry_at),
                retry_at + lease,
                lease
            ),
            None,
            "and must release at exactly one lease duration, not later"
        );
    }

    #[test]
    fn witnessed_but_unwon_failover_does_not_skip_holddown_on_next_win() {
        // Regression for the stale-anchor split-brain. Node 3 witnesses two
        // failovers: it loses the first (node 7 wins) and wins the second via
        // a coalesced 7→none→3 transition that stamps nothing.
        use crate::governor::reconciler::follow::promotion_lease_holddown;
        let lease_duration = crate::governor::DEFAULT_LEASE_DURATION;

        // Failover #1: node 3 stamped an anchor on A→none, then node 7 won,
        // and the stable other leader clears it.
        let mut lease = crate::governor::lease::LeaseState::new();
        lease.set_failover_anchor(lease.now().checked_sub(lease_duration * 10));
        assert!(Governor::should_clear_stale_failover_anchor(
            Some(7),
            /* is_leader */ false
        ));
        lease.set_failover_anchor(None);

        // Failover #2: the promotion finds no anchor and stamps its own, so
        // it holds a full lease instead of reading an ancient one as spent.
        let anchor = lease.promotion_anchor();
        assert!(promotion_lease_holddown(Some(anchor), lease.now(), lease_duration).is_some());
    }

    // ---- Snapshot membership fidelity ----

    #[test]
    fn snapshot_membership_roundtrip_preserves_joint_config_and_learners() {
        let local = LocalStoredMembership {
            log_id_index: Some(7),
            log_id_term: Some(2),
            log_id_leader_node_id: 1,
            configs: vec![vec![1, 2], vec![1, 2, 3]],
            nodes: vec![
                (1, "10.0.0.1:7001".to_string()),
                (2, "10.0.0.2:7001".to_string()),
                (3, "10.0.0.3:7001".to_string()),
                (4, "10.0.0.4:7001".to_string()),
            ],
        };

        let stored = local_to_stored_membership(&local).unwrap();
        // Joint config survives as two distinct voter sets; node 4 (outside
        // every config) remains a learner instead of being promoted.
        assert_eq!(stored.membership().get_joint_config().len(), 2);
        let learners: Vec<NodeId> = stored.membership().non_write_voter_ids().collect();
        assert_eq!(learners, vec![4]);
        assert_eq!(stored.log_id().map(|l| l.index), Some(7));

        let back = membership_to_local(*stored.log_id(), stored.membership());
        assert_eq!(back.configs, local.configs);
        assert_eq!(back.nodes, local.nodes);
        assert_eq!(back.log_id_leader_node_id, 1);
    }

    // ---- Startup state restore: snapshot base + log replay ----

    fn test_node_info(id: NodeId) -> NodeInfo {
        let octet = u8::try_from(id).unwrap();
        NodeInfo {
            id,
            pg_addr: format!("10.0.0.{octet}:5432").parse().unwrap(),
            raft_addr: format!("10.0.0.{octet}:5433").parse().unwrap(),
            mgmt_addr: format!("10.0.0.{octet}:9091").parse().unwrap(),
            metrics_addr: format!("10.0.0.{octet}:9090").parse().unwrap(),
            role: NodeRole::Follower,
            last_seen: 0,
        }
    }

    fn add_node_entry(index: u64, node_id: NodeId) -> LogEntry {
        LogEntry {
            index,
            term: 1,
            leader_node_id: 1,
            payload: LogEntryPayload::Normal(ClusterCommand::AddNode(test_node_info(node_id))),
        }
    }

    /// redb panics rather than returning an error when it walks a damaged
    /// structure, and every runtime read and write goes through `storage_io`
    /// on the blocking pool. A panic there arrives as a `JoinError`, whose
    /// own message says only that a task panicked — so without translation
    /// the operator learns nothing about the store, which is the shape a
    /// damaged `raft.db` was observed to take in practice.
    #[tokio::test]
    async fn a_panicking_storage_task_reports_the_store_as_corrupt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft.db");
        let storage = RedbLogStorage::new(&path).unwrap();

        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let result = storage_io(&storage, |_| -> Result<()> {
            unreachable!("internal error: entered unreachable code")
        })
        .await;
        std::panic::set_hook(previous);

        let Err(err) = result else {
            panic!("a panicking storage op must not report success")
        };
        let msg = err.to_string();
        assert!(
            msg.contains("corrupted"),
            "expected corruption error: {msg}"
        );
        assert!(msg.contains("re-join"), "error must be actionable: {msg}");
        assert!(
            msg.contains(&path.display().to_string()),
            "error must name the store: {msg}"
        );
        assert!(
            msg.contains("entered unreachable code"),
            "error must carry what redb found: {msg}"
        );
    }

    /// After restart the state machine must be rebuilt from the snapshot plus
    /// a replay of `(snapshot, last_applied]` — openraft never re-delivers
    /// entries at or below `last_applied`, so without the rebuild the node
    /// would run on a state missing everything it had already applied.
    /// Entries beyond `last_applied` must NOT be replayed.
    #[test]
    fn restore_replays_snapshot_then_log_up_to_last_applied() {
        let dir = tempfile::tempdir().unwrap();
        let storage = RedbLogStorage::new(dir.path().join("raft.db")).unwrap();

        // Snapshot at index 5: nodes 1 and 2 known.
        let mut snap_state = ClusterState::new();
        snap_state.apply(ClusterCommand::AddNode(test_node_info(1)));
        snap_state.apply(ClusterCommand::AddNode(test_node_info(2)));
        let meta = SnapshotMeta {
            last_applied: LastAppliedState {
                last_applied_term: Some(1),
                last_applied_index: Some(5),
                last_applied_leader_node_id: 1,
            },
            membership: LocalStoredMembership {
                log_id_index: Some(0),
                log_id_term: Some(0),
                log_id_leader_node_id: 0,
                configs: vec![vec![1, 2]],
                nodes: vec![(1, "10.0.0.1:5433".into()), (2, "10.0.0.2:5433".into())],
            },
        };
        let data = postcard::to_allocvec(&snap_state).unwrap();
        storage.save_snapshot(&meta, &data).unwrap();

        // Log entries 6..=8; last_applied = 7, so entry 8 is uncommitted
        // from the state machine's point of view and must not replay.
        storage
            .append_entries(&[
                add_node_entry(6, 3),
                add_node_entry(7, 4),
                add_node_entry(8, 5),
            ])
            .unwrap();
        storage
            .save_last_applied(&LastAppliedState {
                last_applied_term: Some(1),
                last_applied_index: Some(7),
                last_applied_leader_node_id: 1,
            })
            .unwrap();

        let (mut state, replay_from) = load_snapshot_state(&storage).unwrap();
        assert_eq!(replay_from, 6, "replay must start just past the snapshot");
        let known = |state: &ClusterState| {
            let mut ids: Vec<NodeId> = state.nodes.keys().copied().collect();
            ids.sort_unstable();
            ids
        };
        assert_eq!(known(&state), [1, 2], "snapshot base must carry its nodes");

        replay_applied_entries(&storage, &mut state, replay_from).unwrap();
        assert_eq!(
            known(&state),
            [1, 2, 3, 4],
            "entry 8 (beyond last_applied) must not be replayed"
        );
    }

    /// `build_snapshot` must emit a self-consistent meta: the membership index
    /// never ahead of `last_applied` (openraft requires
    /// `last_membership.log_id <= last_log_id`), and the serialized data must
    /// round-trip.
    #[tokio::test]
    async fn build_snapshot_meta_is_self_consistent() {
        use std::sync::atomic::AtomicU64;

        let dir = tempfile::tempdir().unwrap();
        let storage = RedbLogStorage::new(dir.path().join("raft.db")).unwrap();

        // Membership applied at index 3; later normal entries advance
        // last_applied to 7. build_snapshot must never report membership > 7.
        let membership = LocalStoredMembership {
            log_id_index: Some(3),
            log_id_term: Some(1),
            log_id_leader_node_id: 1,
            configs: vec![vec![1, 2, 3]],
            nodes: vec![
                (1, "10.0.0.1:5433".into()),
                (2, "10.0.0.2:5433".into()),
                (3, "10.0.0.3:5433".into()),
            ],
        };
        storage
            .save_applied_membership_and_last_applied(
                &membership,
                &LastAppliedState {
                    last_applied_term: Some(1),
                    last_applied_index: Some(3),
                    last_applied_leader_node_id: 1,
                },
            )
            .unwrap();
        storage
            .save_last_applied(&LastAppliedState {
                last_applied_term: Some(1),
                last_applied_index: Some(7),
                last_applied_leader_node_id: 1,
            })
            .unwrap();

        let mut state = ClusterState::new();
        state.apply(ClusterCommand::AddNode(test_node_info(1)));
        state.apply(ClusterCommand::AddNode(test_node_info(2)));
        state.apply(ClusterCommand::AddNode(test_node_info(3)));
        state.note_applied(7);

        let mut sm = StateMachineStore {
            state: Arc::new(RwLock::new(state)),
            storage,
            applied_end: Arc::new(AtomicU64::new(8)),
        };

        let snap = sm.build_snapshot().await.unwrap();
        let last_applied_idx = snap.meta.last_log_id.as_ref().map(|l| l.index);
        let membership_idx = snap.meta.last_membership.log_id().as_ref().map(|l| l.index);
        assert_eq!(last_applied_idx, Some(7));
        assert_eq!(membership_idx, Some(3));
        assert!(
            membership_idx.unwrap() <= last_applied_idx.unwrap(),
            "membership index {membership_idx:?} must be <= last_applied {last_applied_idx:?}"
        );

        // The serialized snapshot data round-trips to the state we cloned.
        let restored: ClusterState = postcard::from_bytes(snap.snapshot.get_ref()).unwrap();
        assert_eq!(restored.nodes.len(), 3);
    }

    /// A store whose durable position and state both sit at index 7 with three
    /// nodes, plus the meta of a snapshot at index 99.
    fn store_at_seven_and_meta_at_99() -> (
        tempfile::TempDir,
        StateMachineStore,
        SnapshotMetaOf<TypeConfig>,
    ) {
        use std::sync::atomic::AtomicU64;

        let dir = tempfile::tempdir().unwrap();
        let storage = RedbLogStorage::new(dir.path().join("raft.db")).unwrap();
        storage
            .save_last_applied(&LastAppliedState {
                last_applied_term: Some(1),
                last_applied_index: Some(7),
                last_applied_leader_node_id: 1,
            })
            .unwrap();
        let mut state = ClusterState::new();
        for id in 1..=3 {
            state.apply(ClusterCommand::AddNode(test_node_info(id)));
        }
        state.note_applied(7);
        let sm = StateMachineStore {
            state: Arc::new(RwLock::new(state)),
            storage,
            applied_end: Arc::new(AtomicU64::new(8)),
        };
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: Some(make_log_id(1, 1, 99)),
            last_membership: StoredMembershipOf::<TypeConfig>::new(
                None,
                Membership::new_with_defaults(vec![(1..=5).collect()], []),
            ),
        };
        (dir, sm, meta)
    }

    /// Five nodes, reflecting log index `applied`.
    fn five_nodes_at(applied: u64) -> Vec<u8> {
        let mut state = ClusterState::new();
        for id in 1..=5 {
            state.apply(ClusterCommand::AddNode(test_node_info(id)));
        }
        state.note_applied(applied);
        postcard::to_allocvec(&state).unwrap()
    }

    /// The durable position has one writer, and it will not run ahead of the
    /// state: a builder could otherwise record a position its data lacks.
    #[tokio::test]
    async fn the_durable_position_never_runs_ahead_of_the_state() {
        let (_dir, sm, _meta) = store_at_seven_and_meta_at_99();
        let refused = sm.persist_last_applied(make_log_id(1, 1, 9)).await;
        assert!(refused.is_err(), "persisted index 9 over a state at 7");
        assert_eq!(
            sm.storage.load_last_applied().unwrap().last_applied_index,
            Some(7)
        );
    }

    /// A builder refuses to emit a snapshot whose data trails its position.
    #[tokio::test]
    async fn a_builder_refuses_state_behind_its_durable_position() {
        let (_dir, mut sm, _meta) = store_at_seven_and_meta_at_99();
        sm.state.write().applied_index = Some(3);
        assert!(sm.build_snapshot().await.is_err());
    }

    /// An installed snapshot leaves state and durable position together.
    #[tokio::test]
    async fn an_install_moves_state_and_position_together() {
        let (_dir, mut sm, meta) = store_at_seven_and_meta_at_99();
        sm.install_snapshot(&meta, Cursor::new(five_nodes_at(99)))
            .await
            .unwrap();
        assert_eq!(sm.state.read().nodes.len(), 5);
        assert!(sm.state.read().reflects(99));
        assert_eq!(
            sm.storage.load_last_applied().unwrap().last_applied_index,
            Some(99)
        );
    }

    /// Mid-roll, a leader still on the schema-0 binary sends its snapshot to
    /// an upgraded follower; refusing it would crash-loop the follower until
    /// the leader is upgraded too.
    #[tokio::test]
    async fn an_install_accepts_a_schema_zero_snapshot_from_an_older_leader() {
        use crate::governor::state_machine::ClusterStateV0;

        let (_dir, mut sm, meta) = store_at_seven_and_meta_at_99();
        let mut nodes = std::collections::HashMap::new();
        for id in 1..=5 {
            nodes.insert(id, test_node_info(id));
        }
        let old_leader = ClusterStateV0 {
            nodes,
            voter_ids: (1..=5).collect(),
            learner_ids: std::collections::HashSet::new(),
            node_lsns: std::collections::HashMap::new(),
            max_cluster_lsn: 0,
            sync_replication_active: Some(true),
        };
        sm.install_snapshot(
            &meta,
            Cursor::new(postcard::to_allocvec(&old_leader).unwrap()),
        )
        .await
        .unwrap();
        assert_eq!(sm.state.read().nodes.len(), 5);
        assert!(sm.state.read().reflects(99));
        // The next boot reads the same bytes back.
        let (restored, _) = load_snapshot_state(&sm.storage).unwrap();
        assert_eq!(restored.nodes.len(), 5);
    }

    /// Snapshot data behind its metadata would silently drop the entries in
    /// between, so the install refuses it and changes nothing.
    #[tokio::test]
    async fn an_install_refuses_data_behind_its_metadata() {
        let (_dir, mut sm, meta) = store_at_seven_and_meta_at_99();
        let refused = sm
            .install_snapshot(&meta, Cursor::new(five_nodes_at(50)))
            .await;
        assert!(refused.is_err());
        assert_eq!(sm.state.read().nodes.len(), 3);
        assert_eq!(
            sm.storage.load_last_applied().unwrap().last_applied_index,
            Some(7)
        );
    }

    /// A stopped core never votes again and never learns of a new leader, so
    /// the governor must not run on over its last metrics.
    #[tokio::test]
    async fn a_governor_ends_when_its_raft_core_stops() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut governor = lone_governor(dir.path(), shutdown_rx).await;
        governor.raft().shutdown().await.unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(5), governor.run()).await;
        assert!(matches!(ended, Ok(Err(_))), "{ended:?}");
    }

    /// A leader giving leadership away still has its quorum, and its clients
    /// must wait for the next leader rather than be severed.
    #[tokio::test]
    async fn a_leader_handing_over_fences_its_gateway() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let governor = lone_governor(dir.path(), shutdown_rx).await;
        let acked_at = Some(governor.lease.read().now());
        governor.update_lease_state(true, acked_at);
        let exposures = governor.lease.read().exposures();
        governor.lease.write().saw_writes_open(exposures);
        governor.update_fencing_state(Some(1), true, 1);
        assert!(!governor.fence_tx.borrow().fenced);

        let _handing_over =
            super::super::lease::HandOver::begin(&governor.lease, &governor.fence_tx).await;
        assert!(governor.fence_tx.borrow().fenced);
        governor.update_lease_state(true, acked_at);
        governor.update_fencing_state(Some(1), true, 1);
        assert!(
            governor.fence_tx.borrow().fenced,
            "a quorum ack reopened it"
        );
    }

    /// The leader keeps a replication slot, and the WAL behind it, for every
    /// node in this map. A peer the config still names was removed for good
    /// once the removal is in the snapshot: no log entry after it says so.
    #[tokio::test]
    async fn a_restart_does_not_bring_back_a_removed_peer() {
        let dir = tempfile::tempdir().unwrap();
        let storage = RedbLogStorage::new(dir.path().join("raft.db")).unwrap();
        let mut snapshot = ClusterState::new();
        snapshot.apply(ClusterCommand::AddNode(test_node_info(1)));
        snapshot.apply(ClusterCommand::AddNode(test_node_info(2)));
        let membership = LocalStoredMembership {
            log_id_index: Some(5),
            log_id_term: Some(1),
            log_id_leader_node_id: 1,
            configs: vec![vec![1, 2]],
            nodes: vec![(1, "10.0.0.1:5433".into()), (2, "10.0.0.2:5433".into())],
        };
        let applied = LastAppliedState {
            last_applied_term: Some(1),
            last_applied_index: Some(5),
            last_applied_leader_node_id: 1,
        };
        storage
            .save_applied_membership_and_last_applied(&membership, &applied)
            .unwrap();
        let meta = SnapshotMeta {
            last_applied: applied,
            membership,
        };
        let data = postcard::to_allocvec(&snapshot).unwrap();
        storage.save_snapshot(&meta, &data).unwrap();

        let peer = |id| PeerConfig {
            id,
            raft_addr: test_node_info(id).raft_addr,
            pg_addr: test_node_info(id).pg_addr,
            mgmt_addr: None,
            metrics_addr: None,
        };
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let governor = governor_on(storage, vec![peer(2), peer(3)], shutdown_rx).await;
        let known: BTreeSet<NodeId> = governor.state.read().nodes.keys().copied().collect();
        assert_eq!(known, [1, 2].into(), "node 3 was removed");
    }

    async fn lone_governor(dir: &std::path::Path, shutdown_rx: watch::Receiver<bool>) -> Governor {
        let storage = RedbLogStorage::new(dir.join("raft.db")).unwrap();
        governor_on(storage, Vec::new(), shutdown_rx).await
    }

    async fn governor_on(
        storage: RedbLogStorage,
        peers: Vec<PeerConfig>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Governor {
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        Governor::new(
            1,
            addr,
            addr,
            addr,
            addr,
            peers,
            storage,
            watch::channel(None).0,
            watch::channel(FenceState::unfenced()).0,
            shutdown_rx,
            1_000,
            250,
            Arc::new(RwLock::new(crate::governor::lease::LeaseState::new())),
            RaftRpcClient::new(None),
            "blue",
            None,
        )
        .await
        .unwrap()
    }

    /// With no snapshot, the rebuild replays the whole applied log prefix.
    #[test]
    fn restore_without_snapshot_replays_from_log_start() {
        let dir = tempfile::tempdir().unwrap();
        let storage = RedbLogStorage::new(dir.path().join("raft.db")).unwrap();

        storage
            .append_entries(&[add_node_entry(1, 1), add_node_entry(2, 2)])
            .unwrap();
        storage
            .save_last_applied(&LastAppliedState {
                last_applied_term: Some(1),
                last_applied_index: Some(2),
                last_applied_leader_node_id: 1,
            })
            .unwrap();

        let (mut state, replay_from) = load_snapshot_state(&storage).unwrap();
        assert_eq!(replay_from, 0);
        assert!(state.nodes.is_empty());

        replay_applied_entries(&storage, &mut state, replay_from).unwrap();
        assert_eq!(state.nodes.len(), 2);
    }

    /// A fresh node (no snapshot, nothing applied) restores to an empty
    /// state without error.
    #[test]
    fn restore_on_fresh_storage_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let storage = RedbLogStorage::new(dir.path().join("raft.db")).unwrap();

        let (mut state, replay_from) = load_snapshot_state(&storage).unwrap();
        assert_eq!(replay_from, 0);
        replay_applied_entries(&storage, &mut state, replay_from).unwrap();
        assert!(state.nodes.is_empty());
    }

    /// An arm and an abort, once the level admits them: together they move
    /// the epoch once, and they are not idempotent, because arming is legal
    /// again from ABORTED.
    fn arm_then_abort() -> Vec<ClusterCommand> {
        vec![
            ClusterCommand::SetFeatureLevel {
                level: crate::governor::state_machine::FEATURE_LEVEL,
            },
            ClusterCommand::CutoverArmed {
                target_cluster_id: "green".to_string(),
                local_cluster_id: "blue".to_string(),
            },
            ClusterCommand::CutoverAbortUnseal {
                local_cluster_id: "blue".to_string(),
            },
        ]
    }

    /// `commands` as the committed batch openraft hands to `apply`.
    fn normal_entries(
        commands: Vec<ClusterCommand>,
    ) -> impl Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin {
        futures_util::stream::iter((1..).zip(commands).map(|(index, command)| {
            let entry = EntryOf::<TypeConfig> {
                log_id: make_log_id(1, 1, index),
                payload: EntryPayload::Normal(ClusterRequest { command }),
            };
            Ok((entry, None))
        }))
    }

    /// A store that has applied `arm_then_abort` while the batch's durable
    /// position is not yet written: the window a concurrent builder can see.
    async fn store_with_position_not_yet_durable() -> (tempfile::TempDir, StateMachineStore) {
        let dir = tempfile::tempdir().unwrap();
        let storage = RedbLogStorage::new(dir.path().join("raft.db")).unwrap();
        let mut sm = StateMachineStore::new(Arc::new(RwLock::new(ClusterState::new())), storage);
        sm.applied_state().await.unwrap();
        sm.apply(normal_entries(arm_then_abort())).await.unwrap();
        assert_eq!(
            sm.state.read().cutover.epoch,
            1,
            "the abort must move the epoch"
        );
        sm.storage
            .save_last_applied(&LastAppliedState::default())
            .unwrap();
        (dir, sm)
    }

    /// A snapshot can capture state ahead of the position it records. The
    /// installing follower is then re-sent every entry after that position,
    /// and must not apply the ones its state already reflects.
    #[tokio::test]
    async fn a_snapshot_ahead_of_its_position_does_not_reapply_entries() {
        let (_leader_dir, mut leader) = store_with_position_not_yet_durable().await;
        let epoch = leader.state.read().cutover.epoch;
        let snapshot = leader
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();

        let follower_dir = tempfile::tempdir().unwrap();
        let follower_storage = RedbLogStorage::new(follower_dir.path().join("raft.db")).unwrap();
        let mut follower =
            StateMachineStore::new(Arc::new(RwLock::new(ClusterState::new())), follower_storage);
        follower.applied_state().await.unwrap();
        follower
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();
        follower
            .apply(normal_entries(arm_then_abort()))
            .await
            .unwrap();

        assert_eq!(
            follower.state.read().cutover.epoch,
            epoch,
            "the follower re-applied entries its snapshot already reflected"
        );
    }

    /// The same snapshot, rebuilt at boot: replay from the recorded position
    /// must not re-apply entries the snapshot data already reflects.
    #[tokio::test]
    async fn boot_replay_over_a_snapshot_ahead_of_its_position_does_not_reapply() {
        let (_dir, mut sm) = store_with_position_not_yet_durable().await;
        let epoch = sm.state.read().cutover.epoch;
        sm.get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let log: Vec<LogEntry> = (1..)
            .zip(arm_then_abort())
            .map(|(index, command)| LogEntry {
                index,
                term: 1,
                leader_node_id: 1,
                payload: LogEntryPayload::Normal(command),
            })
            .collect();
        sm.storage.append_entries(&log).unwrap();
        sm.storage
            .save_last_applied(&LastAppliedState {
                last_applied_term: Some(1),
                last_applied_index: Some(2),
                last_applied_leader_node_id: 1,
            })
            .unwrap();

        let (mut state, replay_from) = load_snapshot_state(&sm.storage).unwrap();
        replay_applied_entries(&sm.storage, &mut state, replay_from).unwrap();

        assert_eq!(
            state.cutover.epoch, epoch,
            "boot replay re-applied entries the snapshot already reflected"
        );
    }
}
