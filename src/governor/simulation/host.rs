//! One simulated machine: the production components on a runtime of its own.
//!
//! A runtime per host is what makes a crash a crash: dropping it drops every
//! task where it stood, and only the Raft store and the data directory remain.
//! Its clock is paused, so the host runs exactly as far as it is stepped, and
//! a suspended host wakes to find the time gone.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::ready;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::future::BoxFuture;
use openraft::async_runtime::WatchReceiver as _;
use openraft::{BasicNode, Instant as _};
use parking_lot::{Mutex, RwLock};
use rand::RngExt as _;
use rand::rngs::SmallRng;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{sleep, sleep_until, timeout};

use super::Sabotage;
use super::boundary::Boundary;
use super::clients::{Client, Routing};
use super::coverage::Situation;
use super::drive::{Drive, Ending};
use super::history::{History, Observation};
use super::net::{Net, mgmt_addr, node_at, pg_addr, raft_addr};
use super::pg_disk::{DiskHealth, Watched};
use super::postgres::{DataDirectory, FenceSession, PEER_TIMEOUT, Pg};
use super::raft_disk::RaftDisk;
use super::runtime::HostClock;
use super::schedule::FOUNDER_LEADS_BY;
use super::swarm::Timings;
use super::transcript::Transcript;
use crate::config::PeerConfig;
use crate::config::constants::{QUORUM_TIMEOUT_MS, REPLICA_CHECK_INTERVAL_MS};
use crate::governor::core::{Core, until_ended};
use crate::governor::disk_watch::{self, TakesAWrite, takes_a_write};
use crate::governor::lease::LeaseState;
use crate::governor::membership;
use crate::governor::network::{RaftRpcClient, RpcService, serve_peer};
use crate::governor::pg_control::{PgControl as _, PgFence as _};
use crate::governor::propose::finalize_feature_level;
use crate::governor::raft::{FenceState, Raft, known_leader};
use crate::governor::reconciler::{ClientFenceConfig, Driver, Found, Management, NodeReconciler};
use crate::governor::settlement::SharedFollowing;
use crate::governor::state_machine::{ClusterState, FEATURE_LEVEL, NodeId};
use crate::governor::storage::{RedbLogStorage, Vote};
use crate::governor::support::Means;
use crate::governor::transfer::{Drain, hand_leadership_to};
use crate::governor::voter_change::SharedVoterChange;
use crate::governor::wal_positions::{SharedWalPositions, WalPositions};
use crate::governor::{DEFAULT_LEASE_DURATION, Governor, SharedLeaseState};
use crate::supervisor::Holds;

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
    pub shares_blocks: bool,
    /// Of the data directory's disk, and of the Raft store's. They may be one.
    pub disk: DiskHealth,
    pub raft_disk: DiskHealth,
    pub sabotage: Option<Sabotage>,
}

pub(super) struct Host {
    seat: Seat,
    data: DataDirectory,
    raft_disk: RaftDisk,
    running: Option<Incarnation>,
    /// Since when the host has been suspended.
    suspended: Option<Duration>,
    /// When it was last elected.
    led_since: Cell<Duration>,
    /// The term its Raft was last seen in, and since when.
    term_since: Cell<(u64, Duration)>,
    start: Start,
}

/// How the last start went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Start {
    Up,
    /// The Raft store did not open, for something that passes.
    Failed,
    /// It did not and never will: an operator has to rebuild the node.
    Refused,
}

struct Incarnation {
    runtime: tokio::runtime::Runtime,
    clock: HostClock,
    pg: Pg,
    /// An error is a node that gave up while it started.
    parts: Arc<OnceLock<crate::error::Result<Parts>>>,
}

/// The handles of a node that has finished starting.
struct Parts {
    raft: Arc<Raft>,
    cluster_state: Arc<RwLock<ClusterState>>,
    lease: SharedLeaseState,
    fence_tx: watch::Sender<FenceState>,
    drain: Pg,
    voter_change: SharedVoterChange,
    shutdown_tx: watch::Sender<bool>,
    /// The supervisor's lock.
    postgres: Arc<tokio::sync::Mutex<Pg>>,
    /// Whether every component has ended since the shutdown signal.
    ended: Arc<AtomicBool>,
}

impl Host {
    pub(super) fn new(seat: Seat) -> Self {
        Self {
            data: DataDirectory::founding(seat.node),
            raft_disk: RaftDisk::new(&seat),
            running: None,
            suspended: None,
            led_since: Cell::default(),
            term_since: Cell::default(),
            start: Start::Up,
            seat,
        }
    }

    pub(super) const fn is_up(&self) -> bool {
        self.running.is_some()
    }

    pub(super) const fn is_running(&self) -> bool {
        self.running.is_some() && self.suspended.is_none()
    }

    /// Whether its Raft store is refused, so that no restart brings it back.
    pub(super) fn is_refused(&self) -> bool {
        self.start == Start::Refused
    }

    pub(super) const fn data(&self) -> &DataDirectory {
        &self.data
    }

    pub(super) const fn drive(&self) -> &Drive {
        self.raft_disk.drive()
    }

    pub(super) const fn disk(&self) -> &DiskHealth {
        &self.seat.disk
    }

    pub(super) const fn raft_health(&self) -> &DiskHealth {
        &self.seat.raft_disk
    }

    /// Open the Raft store as a starting node does, and hold it to what it
    /// acknowledged before.
    fn open_store(&mut self, now: Duration) -> Option<RedbLogStorage> {
        let (node, history) = (self.seat.node, &self.seat.history);
        match self.raft_disk.open() {
            Ok(store) => {
                self.start = Start::Up;
                if let Some(lie) = self.raft_disk.lie() {
                    history.violate(now, "R3", format_args!("node{node} restarts and {lie}"));
                }
                if self.seat.sabotage == Some(Sabotage::VotesAgain) {
                    let vote = store.load_vote().unwrap();
                    if !vote.committed && vote.term > 0 {
                        let term = vote.term - 1;
                        // On a disk that fails now it remembers its vote.
                        store.save_vote(&Vote { term, ..vote }).unwrap_or_default();
                    }
                }
                Some(store)
            }
            Err(e) => {
                let why = e.to_string();
                let why = why.split(". ").next().unwrap_or_default();
                history.event(now, node, format_args!("does not start: {why}"));
                self.start = if self.raft_disk.went_wrong() {
                    Start::Failed
                } else {
                    history.reached(Situation::StoreRefused);
                    Start::Refused
                };
                None
            }
        }
    }

    /// Power on, `now` into the simulation.
    pub(super) fn boot(&mut self, now: Duration) {
        let Some(store) = self.open_store(now) else {
            return;
        };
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
            disk: self.seat.disk.clone(),
            copy_ms: self.seat.timings.copy_ms,
            over: Arc::default(),
            archiving: self.seat.archiving,
            shares_blocks: self.seat.shares_blocks,
            log_state: Arc::default(),
            sabotage: self.seat.sabotage,
        };
        let started = Arc::clone(&parts);
        let starting = run(self.seat.clone(), pg.clone(), store);
        runtime.spawn(async move {
            assert!(started.set(starting.await).is_ok(), "a node starts once");
        });
        self.running = Some(Incarnation {
            runtime,
            clock,
            pg,
            parts,
        });
    }

    /// Lose power: every task stops where it is.
    pub(super) fn crash(&mut self, now: Duration) {
        self.stop(now, Ending::PowerLoss);
    }

    /// Tell the process to shut down, as SIGTERM does. If `held`, once a pass
    /// waits for the supervisor's lock, which an operation keeps. False if it
    /// does not run, or was told already.
    pub(super) fn shut_down(&self, held: bool) -> bool {
        let running = self.running.as_ref().filter(|_| self.is_running());
        let (Some(up), Some(parts)) = (running, self.parts()) else {
            return false;
        };
        if *parts.shutdown_tx.borrow() {
            return false;
        }
        let (postgres, shutdown_tx) = (Arc::clone(&parts.postgres), parts.shutdown_tx.clone());
        up.runtime.spawn(async move {
            let lock = if held {
                let lock = postgres.lock_owned().await;
                sleep(Duration::from_millis(1_500)).await;
                Some(lock)
            } else {
                None
            };
            shutdown_tx.send_replace(true);
            std::future::pending::<()>().await;
            drop(lock);
        });
        true
    }

    /// The process is gone while its machine runs on, one way or the other.
    pub(super) fn exit(&mut self, now: Duration) {
        if self.parts().is_some() && self.data.has_server() {
            self.seat.history.violate(
                now,
                "L2",
                format_args!("node{} left its server running", self.seat.node),
            );
        }
        let killed = self.seat.rng.lock().random_bool(0.5);
        self.stop(
            now,
            [Ending::CleanStop, Ending::Killed][usize::from(killed)],
        );
    }

    /// End the process, and what it was doing.
    pub(super) fn stop(&mut self, now: Duration, ending: Ending) {
        if ending == Ending::PowerLoss {
            self.seat.net.lose_unsent(self.seat.node);
        }
        self.seat.net.lose_host(self.seat.node, now);
        self.raft_disk.end(ending);
        if self.start == Start::Failed {
            self.start = Start::Up;
        }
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
        self.raft_disk.set_slowest_fsync(slowest);
    }

    /// A backend of this node's `PostgreSQL` dies. False without a server.
    pub(super) fn lose_backend(&self) -> bool {
        let Some(up) = self.running.as_ref() else {
            return false;
        };
        let _reads_its_clock = up.runtime.enter();
        let mut pg = self.data.0.lock();
        let runs = pg.server.is_some();
        up.pg.lose_backend(&mut pg);
        runs
    }

    /// Run this host until the simulation is `until` old.
    pub(super) fn step(&self, until: Duration) -> Option<Observation> {
        let up = self.running.as_ref().filter(|_| self.is_running())?;
        let was_told = self
            .parts()
            .is_some_and(|parts| *parts.shutdown_tx.borrow());
        up.runtime
            .block_on(async { sleep_until(up.clock.instant(until)).await });
        let _reads_its_clock = up.runtime.enter();
        assert_eq!(up.clock.elapsed(), until, "a host left its step");
        let parts = self.parts()?;
        if self.seat.sabotage == Some(Sabotage::LeaseIgnoresQuorum) {
            let mut lease = parts.lease.write();
            if lease.is_leader() {
                let now = lease.now();
                let term = parts.raft.metrics().borrow_watched().current_term;
                lease.update_from_raft(Some(term), Some(now));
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
        let (term, leads) = {
            let metrics = parts.raft.metrics();
            let metrics = metrics.borrow_watched();
            let leads = metrics.current_leader == Some(metrics.id);
            (metrics.current_term, leads)
        };
        let led_term = leads.then_some(term);
        if self.term_since.get().0 != term {
            self.term_since.set((term, until));
        }
        let held_down_from = match self.seat.sabotage {
            Some(Sabotage::HoldDownFromTheCampaign) => Some(self.term_since.get().1),
            Some(Sabotage::HoldDownSparesTheOpen) if self.data.client_writable() => {
                Some(until.saturating_sub(DEFAULT_LEASE_DURATION))
            }
            _ => None,
        };
        if let Some(from) = held_down_from.filter(|_| leads) {
            let since = up.clock.instant(from).into_std();
            parts.lease.write().hold_down_from(term, since);
        }
        let lease_valid = parts.lease.read().is_valid();
        let history = &self.seat.history;
        if was_told && lease_valid {
            let node = self.seat.node;
            history.violate(
                until,
                "L1",
                format_args!("node{node} shuts down under a lease"),
            );
        }
        if let Some(term) = led_term
            && history.newly_elected(until, term, self.seat.node)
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
            // On a stalled disk no commit completes, and no fence closes.
            client_writable: self.data.client_writable() && !self.seat.disk.is_stalled(),
            committed_async: committed_mode == Some(false),
        })
    }

    /// When the timer behind `boundary` runs out on this node, which has run
    /// until `now`, unless something renews it.
    pub(super) fn runs_out(&self, boundary: Boundary, now: Duration) -> Option<Duration> {
        let up = self.running.as_ref().filter(|_| self.is_running())?;
        let parts = self.parts()?;
        let _reads_its_clock = up.runtime.enter();
        let (term, leads, acked, heard) = {
            let metrics = parts.raft.metrics();
            let metrics = metrics.borrow_watched();
            let leads = metrics.current_leader == Some(metrics.id);
            let acked = metrics.last_quorum_acked.map(|at| at.elapsed());
            (
                metrics.current_term,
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
                leads.then_some(())?;
                now + parts.lease.write().hold_down_left(term)
            }
            Boundary::PeerTimeout => counted(boundary)? + PEER_TIMEOUT,
            Boundary::AsyncFallback => {
                counted(boundary)?.max(self.led_since.get())
                    + Duration::from_millis(self.seat.timings.disconnect_ms?)
            }
            Boundary::ReturnToSync => {
                counted(boundary)? + Duration::from_millis(REPLICA_CHECK_INTERVAL_MS)
            }
        })
    }

    fn parts(&self) -> Option<&Parts> {
        self.running.as_ref()?.parts.get()?.as_ref().ok()
    }

    /// The leader whose `PostgreSQL` this node's gateway relays to now.
    pub(super) fn relays_to(&self) -> Option<NodeId> {
        let up = self.running.as_ref().filter(|_| self.is_running())?;
        let _reads_its_clock = up.runtime.enter();
        let parts = self.parts()?;
        let lease = parts.lease.read();
        if !lease.relays() || *parts.shutdown_tx.borrow() {
            None
        } else if lease.is_leader() {
            Some(self.seat.node)
        } else {
            lease.shown_leader()
        }
    }

    /// Whether this node believes it leads.
    pub(super) fn leads(&self) -> bool {
        self.leads_in().is_some()
    }

    /// The term this node believes it leads.
    pub(super) fn leads_in(&self) -> Option<u64> {
        let parts = self.parts().filter(|_| self.is_running())?;
        let leads = parts.lease.read().is_leader();
        leads.then(|| parts.raft.metrics().borrow_watched().current_term)
    }

    /// Whether the process ended by itself: it did not start, or a component
    /// ended and took it along.
    pub(super) fn has_exited(&self) -> bool {
        let started = self.running.as_ref().and_then(|up| up.parts.get());
        self.start == Start::Failed
            || started.is_some_and(|started| {
                let parts = started.as_ref().ok();
                parts.is_none_or(|parts| parts.ended.load(Ordering::Relaxed))
            })
    }

    /// Whether this node leads a primary that takes writes under sync, which
    /// only a lone voter does without, with every other voter streaming from it
    /// but the `refused`.
    pub(super) fn serves_whole_cluster(&self, refused: usize) -> bool {
        let Some(parts) = self.parts() else {
            return false;
        };
        let state = parts.cluster_state.read();
        let voters = state.voter_ids.len();
        self.serves()
            && state.feature_level == FEATURE_LEVEL
            && state.sync_replication_active == Some(voters > 1)
            && self.data.standbys() + 1 + refused == voters
    }

    /// What an election weighs: where this node's Raft log ends, as `(term,
    /// index)`, and where its WAL does, as `(timeline, lsn)`.
    pub(super) fn holds(&self) -> ((u64, u64), (u32, u64)) {
        (self.raft_disk.log_end(), self.data.wal_end())
    }

    /// Whether this node leads a primary that takes writes, on a lease that
    /// holds: one that was suspended wakes to believe what it did before.
    pub(super) fn serves(&self) -> bool {
        let Some(up) = self.running.as_ref().filter(|_| self.is_running()) else {
            return false;
        };
        let _reads_its_clock = up.runtime.enter();
        let holds = self.parts().map(|parts| parts.lease.read().is_valid());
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
                Drain::ToTarget,
                Arc::clone(&parts.raft),
                Arc::clone(&parts.lease),
                parts.fence_tx.clone(),
                parts.drain.clone(),
            ));
        }
    }
}

/// The endpoint's part of `cluster remove --accept-write-loss`.
async fn remove(lost: NodeId, raft: Arc<Raft>, change: SharedVoterChange) {
    let (term, seen) = {
        let metrics = raft.metrics();
        let metrics = metrics.borrow_watched();
        let seen = Arc::clone(&metrics.membership_config);
        (metrics.current_term, seen)
    };
    let stay = seen.voter_ids().filter(|id| *id != lost).collect();
    if let Ok(held) = change.hold(term, stay, true).await {
        drop(membership::remove(&raft, lost, &seen, Some(&held)).await);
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
async fn run(seat: Seat, pg: Pg, store: RedbLogStorage) -> crate::error::Result<Parts> {
    // redb writes and syncs its header as it opens.
    seat.raft_disk.writes().await;
    let clock = pg.clock;
    let node = seat.node;
    let forgets = seat.sabotage == Some(Sabotage::PromisesForgotten);
    let found = if pg.data.is_a_primarys() {
        Found::Primary
    } else {
        Found::Standby
    };
    if forgets && let Err(e) = pg.clone().start().await {
        pg.log(format_args!("PostgreSQL did not start: {e}"));
    }
    let disks = Watched {
        disk: seat.disk.clone(),
        sabotage: seat.sabotage,
    };
    disk_watch::until_written(&disks).await;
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
                ending: shutdown_rx.clone(),
            },
            transactions: Arc::clone(&seat.transactions),
            pause_ms: seat.pause_ms,
        };
        drop(tokio::spawn(client.run()));
    }
    let dialer = seat.net.dialer(node, clock);
    let peers = RaftRpcClient::over(dialer, seat.timings.election_ms);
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
        peers.clone(),
        "blue",
        None,
    )
    .await?;
    if node == 1 && !governor.has_membership() {
        let founders: BTreeMap<_, _> = seat
            .members
            .iter()
            .map(|id| (*id, BasicNode::new(raft_addr(*id))))
            .collect();
        // Once the others run: a second election waits out a hold-down.
        sleep_until(clock.instant(FOUNDER_LEADS_BY * 2)).await;
        governor.initialize(founders).await?;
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
        only_to_standbys: seat.sabotage == Some(Sabotage::OnlyStandbysTakeOver),
    };
    drop(tokio::spawn(management.clone().serve()));
    let following: SharedFollowing = Arc::default();
    let voter_change = SharedVoterChange::default();
    let postgres = Arc::new(tokio::sync::Mutex::new(pg.clone()));
    let fence_session = FenceSession {
        pg: pg.clone(),
        ending: shutdown_rx.clone(),
    };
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
                seat.timings.disconnect_ms.map(Duration::from_millis),
                Arc::clone(&wal_positions),
                Arc::clone(&voter_change),
                Arc::clone(&following),
            ),
            postgres: Arc::clone(&postgres),
            raft: Arc::clone(&raft),
            log: store,
            leader_rx,
            fence_rx,
            shutdown_rx: shutdown_rx.clone(),
            shutdown_tx: shutdown_tx.clone(),
            management,
            peers: peers.clone(),
            found: (!forgets).then_some(found),
        },
        fence_session: fence_session.clone(),
        lease: Arc::clone(&lease),
        rpc_server: answer_peers(
            seat.net.listen(raft_addr(node), clock),
            RpcService {
                raft: Arc::clone(&raft),
                following,
                lease: Arc::clone(&lease),
                peers: peers.clone(),
                means: Box::new(SimMeans {
                    net: seat.net.clone(),
                    clock,
                    node,
                    disks: takes_a_write(disks.clone()),
                    data: pg.data.clone(),
                    damage_is_kept: seat.sabotage == Some(Sabotage::DamageIsKept),
                }),
            },
            shutdown_rx.clone(),
        ),
        disks,
    };
    let components = core.spawn(&shutdown_tx, shutdown_rx.clone());
    let ended = Arc::new(AtomicBool::new(false));
    drop(tokio::spawn(leave(
        shutdown_rx,
        components,
        fence_session,
        Arc::clone(&ended),
    )));
    drop(tokio::spawn(raise_feature_level(
        seat.members.clone(),
        Arc::clone(&raft),
        Arc::clone(&cluster_state),
    )));
    drop(tokio::spawn(watch_raft(seat, clock, Arc::clone(&raft))));

    Ok(Parts {
        raft,
        cluster_state,
        lease,
        fence_tx,
        drain: pg,
        voter_change,
        shutdown_tx,
        postgres,
        ended,
    })
}

/// The process is gone once its components are, and takes its server along as
/// the `ServerGuard` does.
async fn leave(
    mut shutdown_rx: watch::Receiver<bool>,
    components: Vec<JoinHandle<()>>,
    server: FenceSession,
    ended: Arc<AtomicBool>,
) {
    drop(shutdown_rx.wait_for(|ending| *ending).await);
    let end_server = || {
        if server.pg.sabotage != Some(Sabotage::ServerOutlivesItsNode) {
            server.end_server_for_good();
        }
    };
    until_ended(components, end_server).await;
    ended.store(true, Ordering::Relaxed);
}

/// The Raft RPC server without its socket, until shutdown.
async fn answer_peers(
    listener: super::net::Listener,
    service: RpcService,
    mut shutdown_rx: watch::Receiver<bool>,
) -> crate::error::Result<()> {
    let service = Arc::new(service);
    loop {
        let (stream, from) = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|ending| *ending) => return Ok(()),
            accepted = listener.accept() => accepted,
        };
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
    drain: Drain,
    raft: Arc<Raft>,
    lease: SharedLeaseState,
    fence_tx: watch::Sender<FenceState>,
    pg: Pg,
) -> bool {
    let (term, leader) = {
        let metrics = raft.metrics();
        let metrics = metrics.borrow_watched();
        (metrics.current_term, known_leader(&metrics))
    };
    let Some(leader) = leader else {
        return false;
    };
    history.begins(leader, Situation::HandOverCutShort);
    let now_leads = hand_leadership_to(target, drain, term, &raft, &lease, &fence_tx, &pg).await;
    history.ends(leader, Situation::HandOverCutShort);
    let took_over = matches!(now_leads, Ok(Some(leader)) if leader == target);
    history.reached(if took_over {
        Situation::HandOver
    } else {
        Situation::HandOverMissed
    });
    took_over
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
    only_to_standbys: bool,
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

    fn yield_to(
        &self,
        target: NodeId,
        drain: Drain,
    ) -> impl Future<Output = bool> + Send + 'static {
        let refuses = drain == Drain::Nothing && self.only_to_standbys;
        let yields = transfer(
            self.history.clone(),
            target,
            drain,
            Arc::clone(&self.raft),
            Arc::clone(&self.lease),
            self.fence_tx.clone(),
            self.drain.clone(),
        );
        async move { !refuses && yields.await }
    }
}

/// What a voter here finds out of itself.
struct SimMeans {
    net: Net,
    clock: HostClock,
    node: NodeId,
    disks: TakesAWrite,
    data: DataDirectory,
    damage_is_kept: bool,
}

impl Means for SimMeans {
    fn takes_a_write(&self) -> BoxFuture<'_, bool> {
        (self.disks)()
    }

    fn reaches(&self, postgres: SocketAddr) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            if node_at(postgres) == self.node {
                return true;
            }
            let connection = self.net.connect(self.clock, self.node, postgres).await;
            let refused = |e: &io::Error| e.kind() == io::ErrorKind::ConnectionRefused;
            connection.as_ref().err().is_none_or(refused)
        })
    }

    fn holds(&self) -> BoxFuture<'_, Option<Holds>> {
        let says = self.data.holds().map(|holds| Holds {
            damaged: holds.damaged && !self.damage_is_kept,
            ..holds
        });
        Box::pin(ready(says))
    }
}
