//! One simulated machine: the production components on a runtime of its own.
//!
//! A runtime per host is what makes a crash a crash: dropping it drops every
//! task where it stood, and only the Raft store and the data directory remain.
//! Its clock is paused, so the host runs exactly as far as it is stepped, and
//! a suspended host wakes to find the time gone.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use openraft::async_runtime::WatchReceiver as _;
use openraft::{BasicNode, Instant as _};
use parking_lot::{Mutex, RwLock};
use rand::RngExt as _;
use rand::rngs::SmallRng;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::time::{sleep, sleep_until, timeout};

use super::Sabotage;
use super::boundary::Boundary;
use super::clients::{Client, Routing};
use super::coverage::Situation;
use super::history::{History, Observation};
use super::net::{Net, mgmt_addr, node_at, pg_addr, raft_addr};
use super::postgres::{DataDirectory, FenceSession, PEER_TIMEOUT, Pg};
use super::runtime::HostClock;
use super::schedule::FOUNDER_LEADS_BY;
use super::swarm::Timings;
use super::transcript::Transcript;
use crate::config::PeerConfig;
use crate::config::constants::{
    LSN_CATCHUP_THRESHOLD_BYTES_ASYNC, QUORUM_TIMEOUT_MS, REPLICA_CHECK_INTERVAL_MS,
};
use crate::governor::core::Core;
use crate::governor::disk_watch::Disks;
use crate::governor::lease::LeaseState;
use crate::governor::membership;
use crate::governor::network::{RaftRpcClient, RpcService, serve_peer};
use crate::governor::propose::finalize_feature_level;
use crate::governor::raft::{FenceState, Raft, known_leader};
use crate::governor::reconciler::{ClientFenceConfig, Driver, Management, NodeReconciler};
use crate::governor::settlement::SharedFollowing;
use crate::governor::state_machine::{ClusterState, FEATURE_LEVEL, NodeId};
use crate::governor::storage::{Disk, RedbLogStorage};
use crate::governor::transfer::hand_leadership_to;
use crate::governor::voter_change::SharedVoterChange;
use crate::governor::wal_positions::{SharedWalPositions, WalPositions};
use crate::governor::{DEFAULT_LEASE_DURATION, Governor, SharedLeaseState};

/// What a host is built from, and builds itself from again after a crash.
#[derive(Clone)]
pub(super) struct Seat {
    pub node: NodeId,
    pub members: Vec<NodeId>,
    pub net: Net,
    pub history: History,
    pub transcript: Transcript,
    pub rng: Arc<Mutex<SmallRng>>,
    /// The next client transaction, unique across the cluster.
    pub transactions: Arc<AtomicU64>,
    pub timings: Timings,
    /// Clients on this host.
    pub clients: usize,
    /// The longest one waits between two transactions.
    pub pause_ms: u64,
    /// Whether `PostgreSQL` archives its WAL (`wal_archive_dir`).
    pub archiving: bool,
    pub sabotage: Option<Sabotage>,
}

pub(super) struct Host {
    seat: Seat,
    data: DataDirectory,
    store: RedbLogStorage,
    disk: SimDisk,
    running: Option<Incarnation>,
    /// Since when the host has been suspended.
    suspended: Option<Duration>,
    /// When it was last elected.
    led_since: Cell<Duration>,
}

struct Incarnation {
    runtime: tokio::runtime::Runtime,
    clock: HostClock,
    parts: Arc<OnceLock<Parts>>,
}

/// The handles of a node that has finished starting.
struct Parts {
    raft: Arc<Raft>,
    cluster_state: Arc<RwLock<ClusterState>>,
    lease: SharedLeaseState,
    fence_tx: watch::Sender<FenceState>,
    drain: Pg,
    wal_positions: SharedWalPositions,
    voter_change: SharedVoterChange,
    shutdown_tx: watch::Sender<bool>,
}

impl Host {
    /// The longest a healthy disk takes over an fsync.
    pub(super) const ORDINARY_FSYNC: Duration = Duration::from_millis(8);

    pub(super) fn new(seat: Seat) -> Self {
        let disk = SimDisk {
            rng: Arc::clone(&seat.rng),
            slowest: Arc::new(Mutex::new(Self::ORDINARY_FSYNC)),
        };
        let file = redb::backends::InMemoryBackend::new();
        Self {
            data: DataDirectory::founding(seat.node),
            store: RedbLogStorage::on(disk.clone(), &RedbLogStorage::builder(), file).unwrap(),
            disk,
            running: None,
            suspended: None,
            led_since: Cell::default(),
            seat,
        }
    }

    pub(super) const fn is_up(&self) -> bool {
        self.running.is_some()
    }

    pub(super) const fn is_running(&self) -> bool {
        self.running.is_some() && self.suspended.is_none()
    }

    pub(super) const fn data(&self) -> &DataDirectory {
        &self.data
    }

    /// Power on, `now` into the simulation.
    pub(super) fn boot(&mut self, now: Duration) {
        // Neither IO nor blocking threads: production code that reached for
        // a socket or the blocking pool here would panic, not go unseeded.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .on_thread_start(|| panic!("a blocking thread cannot be replayed"))
            .build()
            .unwrap();
        let clock = runtime.block_on(async { HostClock::starting_at(now) });
        let parts = Arc::new(OnceLock::new());
        let pg = Pg {
            node: self.seat.node,
            data: self.data.clone(),
            net: self.seat.net.clone(),
            clock,
            history: self.seat.history.clone(),
            transcript: self.seat.transcript.clone(),
            rng: Arc::clone(&self.seat.rng),
            archiving: self.seat.archiving,
            log_state: Arc::default(),
            sabotage: self.seat.sabotage,
        };
        runtime.spawn(run(
            self.seat.clone(),
            pg,
            self.store.clone(),
            self.disk.clone(),
            Arc::clone(&parts),
        ));
        self.running = Some(Incarnation {
            runtime,
            clock,
            parts,
        });
    }

    /// Lose power: every task stops where it is.
    pub(super) fn crash(&mut self, now: Duration) {
        self.seat.net.lose_host(self.seat.node, now);
        self.running = None;
        self.suspended = None;
        self.data.lost_server();
        self.seat.history.died(self.seat.node);
    }

    pub(super) fn suspend(&mut self, now: Duration) {
        self.suspended = Some(now);
        self.seat.history.stopped_running(self.seat.node);
    }

    /// Wake a suspended host, whose clock went on without it.
    pub(super) fn resume(&mut self, now: Duration) {
        if let (Some(since), Some(up)) = (self.suspended.take(), &self.running) {
            up.runtime
                .block_on(tokio::time::advance(now.saturating_sub(since)));
        }
    }

    pub(super) fn set_slowest_fsync(&self, slowest: Duration) {
        *self.disk.slowest.lock() = slowest;
    }

    /// Run this host until the simulation is `until` old.
    pub(super) fn step(&self, until: Duration) -> Option<Observation> {
        let up = self.running.as_ref().filter(|_| self.is_running())?;
        up.runtime
            .block_on(async { sleep_until(up.clock.instant(until)).await });
        let _reads_its_clock = up.runtime.enter();
        assert_eq!(up.clock.elapsed(), until, "a host left its step");
        let parts = up.parts.get()?;
        if self.seat.sabotage == Some(Sabotage::LeaseIgnoresQuorum) {
            let mut lease = parts.lease.write();
            if lease.is_leader() {
                let now = lease.now();
                lease.update_from_raft(true, Some(now));
            }
        }
        if self.seat.sabotage == Some(Sabotage::ReturnedLeaseServes) {
            let mut lease = parts.lease.write();
            if lease.is_valid() {
                let exposures = lease.exposures();
                lease.saw_writes_open(exposures);
            }
        }
        let committed_mode = parts.cluster_state.read().sync_replication_active;
        let led_term = {
            let metrics = parts.raft.metrics();
            let metrics = metrics.borrow_watched();
            (metrics.current_leader == Some(metrics.id)).then_some(metrics.current_term)
        };
        let lease_valid = parts.lease.read().is_valid();
        let history = &self.seat.history;
        if let Some(term) = led_term
            && history.newly_elected(term, self.seat.node)
        {
            self.led_since.set(until);
        }
        // One deposed in the middle of a promotion ends up a fenced primary,
        // which its next pass rewinds.
        if self.data.take_promotion()
            && lease_valid
            && let Some(term) = led_term
        {
            history.promoted(until, self.seat.node, term, &self.data.writes());
        }
        if self.seat.sabotage == Some(Sabotage::PromisesForgotten) {
            parts.lease.write().forget_promises();
        }
        Some(Observation {
            node: self.seat.node,
            leads: led_term.is_some(),
            lease_valid,
            client_writable: self.data.client_writable(),
            committed_async: committed_mode == Some(false),
        })
    }

    /// When the timer behind `boundary` runs out on this node, which has run
    /// until `now`, unless something renews it.
    pub(super) fn runs_out(&self, boundary: Boundary, now: Duration) -> Option<Duration> {
        let up = self.running.as_ref().filter(|_| self.is_running())?;
        let parts = up.parts.get()?;
        let _reads_its_clock = up.runtime.enter();
        let (leads, acked, heard) = {
            let metrics = parts.raft.metrics();
            let metrics = metrics.borrow_watched();
            let leads = metrics.current_leader == Some(metrics.id);
            let acked = metrics.last_quorum_acked.map(|at| at.elapsed());
            (
                leads,
                acked,
                metrics.last_leader_contact.map(|at| at.elapsed()),
            )
        };
        let (acked, heard) = (acked.filter(|_| leads), heard.filter(|_| !leads));
        let counted = |of: Boundary| self.data.counts_from(of).filter(|_| leads);
        let election = Duration::from_millis(self.seat.timings.election_ms);
        let ago = |age: Duration| now.saturating_sub(age);
        Some(match boundary {
            Boundary::LeaseGivenUp => ago(acked?) + Duration::from_millis(QUORUM_TIMEOUT_MS),
            Boundary::LeaderForgotten => ago(heard?) + DEFAULT_LEASE_DURATION,
            // Openraft holds to a leader for its longest election timeout, two
            // of ours, and then waits one to two more.
            Boundary::CampaignOpens => ago(heard?) + election * 3,
            Boundary::CampaignCloses => ago(heard?) + election * 4,
            Boundary::HoldDownEnds => {
                let lease = parts.lease.read();
                let anchor = lease.failover_anchor().filter(|_| leads)?;
                ago(lease.now().saturating_duration_since(anchor)) + DEFAULT_LEASE_DURATION
            }
            Boundary::PeerTimeout => counted(boundary)? + PEER_TIMEOUT,
            Boundary::AsyncFallback => {
                counted(boundary)?.max(self.led_since.get())
                    + Duration::from_millis(self.seat.timings.disconnect_ms)
            }
            Boundary::ReturnToSync => {
                counted(boundary)? + Duration::from_millis(REPLICA_CHECK_INTERVAL_MS)
            }
        })
    }

    fn parts(&self) -> Option<&Parts> {
        self.running.as_ref()?.parts.get()
    }

    /// The leader whose `PostgreSQL` this node's gateway relays to now.
    pub(super) fn relays_to(&self) -> Option<NodeId> {
        let up = self.running.as_ref().filter(|_| self.is_running())?;
        let _reads_its_clock = up.runtime.enter();
        let lease = up.parts.get()?.lease.read();
        if !lease.relays() {
            None
        } else if lease.is_leader() {
            Some(self.seat.node)
        } else {
            lease.shown_leader()
        }
    }

    /// Whether this node believes it leads.
    pub(super) fn leads(&self) -> bool {
        self.is_running()
            && self
                .parts()
                .is_some_and(|parts| parts.lease.read().is_leader())
    }

    /// Whether a component ended and took the process with it.
    pub(super) fn has_exited(&self) -> bool {
        self.parts()
            .is_some_and(|parts| *parts.shutdown_tx.borrow())
    }

    /// Whether this node leads a primary that takes writes under sync, which
    /// two voters do without, with every other voter streaming from it.
    pub(super) fn serves_whole_cluster(&self) -> bool {
        let Some(parts) = self.parts() else {
            return false;
        };
        let state = parts.cluster_state.read();
        let voters = state.voter_ids.len();
        self.serves()
            && state.feature_level == FEATURE_LEVEL
            && state.sync_replication_active == Some(voters > 2)
            && self.data.standbys() + 1 == voters
    }

    /// What an election weighs: where this node's Raft log ends, as `(term,
    /// leader, index)`, and where its WAL does, as `(timeline, lsn)`. Openraft
    /// lets two nodes lead one term, the higher id after the lower.
    pub(super) fn holds(&self) -> ((u64, NodeId, u64), (u32, u64)) {
        let last = self.store.last_entry().unwrap();
        let log = last.map_or((0, 0, 0), |entry| {
            (entry.term, entry.leader_node_id, entry.index)
        });
        (log, self.data.wal_end())
    }

    /// Whether this node leads a primary that takes writes, on a lease that
    /// holds: one that was suspended wakes to believe what it did before.
    pub(super) fn serves(&self) -> bool {
        let Some(up) = self.running.as_ref().filter(|_| self.is_running()) else {
            return false;
        };
        let _reads_its_clock = up.runtime.enter();
        let holds = up.parts.get().map(|parts| parts.lease.read().is_valid());
        holds == Some(true) && self.data.client_writable()
    }

    /// An operator asks this node to remove `lost`, which is gone for good.
    pub(super) fn remove(&self, lost: NodeId) {
        if let (Some(up), Some(parts)) = (&self.running, self.parts()) {
            let (raft, change) = (Arc::clone(&parts.raft), Arc::clone(&parts.voter_change));
            up.runtime.spawn(remove(lost, raft, change));
        }
    }

    /// An operator asks this node to hand leadership to `target`.
    pub(super) fn transfer(&self, target: NodeId) {
        if let (Some(up), Some(parts)) = (&self.running, self.parts()) {
            up.runtime.spawn(transfer(
                self.seat.history.clone(),
                target,
                Arc::clone(&parts.raft),
                Arc::clone(&parts.lease),
                parts.fence_tx.clone(),
                parts.drain.clone(),
                Arc::clone(&parts.wal_positions),
            ));
        }
    }
}

/// The endpoint's part of `cluster remove --accept-write-loss`.
async fn remove(lost: NodeId, raft: Arc<Raft>, change: SharedVoterChange) {
    let (by, seen) = {
        let metrics = raft.metrics();
        let metrics = metrics.borrow_watched();
        let seen = Arc::clone(&metrics.membership_config);
        (*metrics.vote.leader_id(), seen)
    };
    let stay = seen.voter_ids().filter(|id| *id != lost).collect();
    if let Ok(held) = change.hold(by, stay, true).await {
        drop(membership::remove(&raft, lost, &seen, Some(&held)).await);
    }
}

/// Runs redb transactions on the host's own thread, after as long as the
/// seed says an fsync takes. A crash before then loses the transaction.
#[derive(Debug, Clone)]
struct SimDisk {
    rng: Arc<Mutex<SmallRng>>,
    slowest: Arc<Mutex<Duration>>,
}

impl Disk for SimDisk {
    fn run(&self, transaction: Box<dyn FnOnce() + Send>) {
        let slowest = u64::try_from(self.slowest.lock().as_millis()).unwrap();
        let fsync = Duration::from_millis(self.rng.lock().random_range(1..=slowest));
        drop(tokio::spawn(async move {
            sleep(fsync).await;
            transaction();
        }));
    }
}

/// None of these disks hangs.
impl Disks for SimDisk {
    fn write(&self) -> impl Future<Output = std::io::Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}

fn peer(node: NodeId) -> PeerConfig {
    PeerConfig {
        id: node,
        raft_addr: raft_addr(node),
        pg_addr: pg_addr(node),
        mgmt_addr: Some(mgmt_addr(node)),
        metrics_addr: None,
    }
}

/// Start a node in the order `App::run_data_node` does: `PostgreSQL` fenced,
/// unless its directory is a primary's, then Raft, then the components that act
/// on both.
#[allow(
    clippy::too_many_lines,
    reason = "one node's wiring, in the order it happens"
)]
async fn run(
    seat: Seat,
    pg: Pg,
    store: RedbLogStorage,
    disks: SimDisk,
    started: Arc<OnceLock<Parts>>,
) {
    let clock = pg.clock;
    let node = seat.node;
    let forgets = seat.sabotage == Some(Sabotage::PromisesForgotten);
    let found_primary = pg.data.is_a_primarys() && !forgets;
    if !found_primary {
        crate::governor::pg_control::PgControl::start(&mut pg.clone())
            .await
            .unwrap();
    }
    let lease = Arc::new(RwLock::new(LeaseState::with_clock_and_duration(
        Arc::new(clock),
        DEFAULT_LEASE_DURATION,
    )));
    let (leader_tx, leader_rx) = watch::channel(None);
    let (fence_tx, fence_rx) = watch::channel(FenceState::unfenced());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    for _ in 0..seat.clients {
        let client = Client {
            host: pg.clone(),
            routing: Routing {
                leader: leader_rx.clone(),
                fence: fence_rx.clone(),
                lease: Arc::clone(&lease),
            },
            transactions: Arc::clone(&seat.transactions),
            pause_ms: seat.pause_ms,
        };
        drop(tokio::spawn(client.run()));
    }
    let governor = Governor::new(
        node,
        raft_addr(node),
        pg_addr(node),
        mgmt_addr(node),
        mgmt_addr(node),
        seat.members
            .iter()
            .filter(|id| **id != node)
            .map(|id| peer(*id))
            .collect(),
        store.clone(),
        leader_tx,
        fence_tx.clone(),
        shutdown_rx.clone(),
        seat.timings.election_ms,
        seat.timings.heartbeat_ms,
        Arc::clone(&lease),
        RaftRpcClient::over(seat.net.dialer(node, clock)),
        "blue",
        None,
    )
    .await
    .unwrap();
    if node == 1 && !governor.has_membership() {
        let founders: BTreeMap<_, _> = seat
            .members
            .iter()
            .map(|id| (*id, BasicNode::new(raft_addr(*id))))
            .collect();
        // Once the others run: a second election waits out a hold-down.
        sleep_until(clock.instant(FOUNDER_LEADS_BY * 2)).await;
        governor.initialize(founders).await.unwrap();
    }

    let raft = Arc::new(governor.raft().clone());
    let cluster_state = governor.cluster_state_ref();
    assert!(pg.log_state.set(Arc::clone(&cluster_state)).is_ok());
    let wal_positions: SharedWalPositions = Arc::new(WalPositions::default());
    let management = SimManagement {
        net: seat.net.clone(),
        history: seat.history.clone(),
        node,
        clock,
        raft: Arc::clone(&raft),
        lease: Arc::clone(&lease),
        fence_tx: fence_tx.clone(),
        drain: pg.clone(),
        wal_positions: Arc::clone(&wal_positions),
    };
    drop(tokio::spawn(management.clone().serve()));
    let following: SharedFollowing = Arc::default();
    let voter_change = SharedVoterChange::default();
    let core = Core {
        governor,
        reconciler: Driver {
            reconciler: NodeReconciler::new(
                node,
                pg_addr(node),
                Arc::clone(&cluster_state),
                Arc::clone(&lease),
                ClientFenceConfig {
                    roles: Vec::new(),
                    cluster_id: Arc::from("blue"),
                    awaits_write_authority_from: None,
                },
                Duration::from_millis(seat.timings.disconnect_ms),
                Arc::clone(&wal_positions),
                Arc::clone(&voter_change),
                Arc::clone(&following),
            ),
            postgres: Arc::new(tokio::sync::Mutex::new(pg.clone())),
            raft: Arc::clone(&raft),
            log: store,
            leader_rx,
            fence_rx,
            shutdown_rx: shutdown_rx.clone(),
            shutdown_tx: shutdown_tx.clone(),
            management,
            peers: RaftRpcClient::over(seat.net.dialer(node, clock)),
            found_primary,
        },
        fence_session: FenceSession(pg.clone()),
        lease: Arc::clone(&lease),
        rpc_server: answer_peers(
            seat.net.listen(raft_addr(node), clock),
            RpcService {
                raft: Arc::clone(&raft),
                following,
                lease: Arc::clone(&lease),
            },
        ),
        disks,
    };
    drop(core.spawn(&shutdown_tx, shutdown_rx));
    drop(tokio::spawn(raise_feature_level(
        seat.members.clone(),
        Arc::clone(&raft),
        Arc::clone(&cluster_state),
    )));
    drop(tokio::spawn(watch_raft(seat, clock, Arc::clone(&raft))));

    let parts = Parts {
        raft,
        cluster_state,
        lease,
        fence_tx,
        drain: pg,
        wal_positions,
        voter_change,
        shutdown_tx,
    };
    assert!(started.set(parts).is_ok(), "a node starts once");
}

/// The Raft RPC server without its socket.
async fn answer_peers(
    listener: super::net::Listener,
    service: RpcService,
) -> crate::error::Result<()> {
    let service = Arc::new(service);
    loop {
        let (stream, from) = listener.accept().await;
        let service = Arc::clone(&service);
        drop(tokio::spawn(async move {
            drop(serve_peer(stream, raft_addr(from), &service).await);
        }));
    }
}

/// The operator who finalizes the founding cluster's feature level.
async fn raise_feature_level(
    members: Vec<NodeId>,
    raft: Arc<Raft>,
    state: Arc<RwLock<ClusterState>>,
) {
    let support: Vec<_> = members
        .iter()
        .map(|id| (*id, Some(FEATURE_LEVEL)))
        .collect();
    while state.read().feature_level < FEATURE_LEVEL {
        let leads = known_leader(&raft.metrics().borrow_watched())
            == Some(raft.metrics().borrow_watched().id);
        if leads {
            drop(finalize_feature_level(&raft, &state, &support).await);
        }
        sleep(Duration::from_millis(500)).await;
    }
}

/// Log every term and leader this node sees.
async fn watch_raft(seat: Seat, clock: HostClock, raft: Arc<Raft>) {
    let mut metrics = raft.metrics();
    let mut seen = (0, None);
    loop {
        let now = {
            let metrics = metrics.borrow_watched();
            (metrics.current_term, metrics.current_leader)
        };
        if now != seen {
            seen = now;
            let (term, leader) = now;
            let leader = leader.map_or_else(|| "nobody".to_string(), |id| format!("node{id}"));
            seat.history.event(
                clock.elapsed(),
                seat.node,
                format_args!("sees {leader} lead term {term}"),
            );
        }
        if metrics.changed().await.is_err() {
            return;
        }
    }
}

/// The endpoint's refusals, then the hand-over itself.
async fn transfer(
    history: History,
    target: NodeId,
    raft: Arc<Raft>,
    lease: SharedLeaseState,
    fence_tx: watch::Sender<FenceState>,
    drain: Pg,
    wal_positions: SharedWalPositions,
) {
    let (term, leader) = {
        let metrics = raft.metrics();
        let metrics = metrics.borrow_watched();
        (metrics.current_term, known_leader(&metrics))
    };
    let now = lease.read().now();
    let (caught_up, _) = wal_positions.caught_up(target, LSN_CATCHUP_THRESHOLD_BYTES_ASYNC, now);
    if let Some(leader) = leader
        && caught_up
    {
        history.begins(leader, Situation::HandOverCutShort);
        let now_leads = hand_leadership_to(target, term, &raft, &lease, &fence_tx, &drain).await;
        history.ends(leader, Situation::HandOverCutShort);
        history.reached(match now_leads {
            Ok(Some(leader)) if leader == target => Situation::HandOver,
            _ => Situation::HandOverMissed,
        });
    }
}

/// The two management calls the reconciler makes, over the simulated network.
#[derive(Clone)]
struct SimManagement {
    net: Net,
    history: History,
    node: NodeId,
    clock: HostClock,
    raft: Arc<Raft>,
    lease: SharedLeaseState,
    fence_tx: watch::Sender<FenceState>,
    drain: Pg,
    wal_positions: SharedWalPositions,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct LsnReport {
    node: NodeId,
    lsn: u64,
}

impl SimManagement {
    /// Take other nodes' reports into this one's book while it leads.
    async fn serve(self) {
        let listener = self.net.listen(mgmt_addr(self.node), self.clock);
        loop {
            let (mut stream, _) = listener.accept().await;
            let api = self.clone();
            drop(tokio::spawn(async move {
                while let Ok(report) = stream.recv::<LsnReport>().await {
                    let leads = known_leader(&api.raft.metrics().borrow_watched());
                    let taken = leads == Some(api.node);
                    if taken {
                        let now = api.lease.read().now();
                        api.wal_positions.record(report.node, report.lsn, now);
                    }
                    stream.send(&taken);
                }
            }));
        }
    }
}

impl Management for SimManagement {
    async fn report_lsn(&self, leader: SocketAddr, node_id: NodeId, lsn_bytes: u64) -> bool {
        let report = async {
            let to = mgmt_addr(node_at(leader));
            let mut stream = self.net.connect(self.clock, self.node, to).await?;
            stream.send(&LsnReport {
                node: node_id,
                lsn: lsn_bytes,
            });
            stream.recv::<bool>().await
        };
        matches!(timeout(Duration::from_secs(2), report).await, Ok(Ok(true)))
    }

    fn yield_to(&self, target: NodeId) -> impl Future<Output = ()> + Send + 'static {
        transfer(
            self.history.clone(),
            target,
            Arc::clone(&self.raft),
            Arc::clone(&self.lease),
            self.fence_tx.clone(),
            self.drain.clone(),
            Arc::clone(&self.wal_positions),
        )
    }
}
