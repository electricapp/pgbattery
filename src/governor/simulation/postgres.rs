//! A model `PostgreSQL` whose replication runs over the simulated network.
//!
//! It keeps the properties the contracts rest on: a commit is acknowledged
//! once the standbys its sync list names have flushed it, a promotion opens the
//! timeline after the newest one its directory knows, a standby streams only
//! from a history it is on, and a rewind discards back to the fork. Every
//! statement takes time from the seed, so a crash can land inside any of them.

use std::collections::{BTreeMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use pgbattery_core::{Error, ReplicationSlot, Result, WalEnd};
use rand::RngExt as _;
use rand::rngs::SmallRng;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout, timeout_at};

use super::Sabotage;
use super::history::{History, Shown};
use super::net::{Net, Stream, node_at, pg_addr};
use super::runtime::HostClock;
use super::wal::{Record, Wal};
use crate::governor::pg_control::{MODEL_LINEAGE, PgControl, PgFence, VoteSession};
use crate::governor::state_machine::{ClusterState, NodeId};
use crate::supervisor::{
    FollowTerms, Followed, PgWriteState, PostmasterState, ReadOnlyGuc, ReplicationStat,
    ReplicationState, RunningWal, SyncState, TimelineInfo,
};

/// `wal_sender_timeout`, and how long a libpq client waits on a silent peer.
const PEER_TIMEOUT: Duration = Duration::from_secs(10);
/// `wal_receiver_timeout`, left at its default.
const RECEIVER_TIMEOUT: Duration = Duration::from_mins(1);
/// `wal_retrieve_retry_interval`, left at its default.
const RECEIVER_RETRY: Duration = Duration::from_secs(5);
/// How long the leader probe of a demotion waits.
const LEADER_PROBE: Duration = Duration::from_millis(1_500);
const KEEPALIVE: Duration = Duration::from_secs(3);

/// What one server asks another over a fresh connection.
#[derive(Debug, Serialize, Deserialize)]
enum Ask {
    /// Stream WAL to `node` from where its own ends.
    Follow { node: NodeId, from: WalEnd },
    /// Where the primary's WAL ends.
    Position,
    /// The primary's directory, for a rewind.
    Directory,
}

#[derive(Debug, Serialize, Deserialize)]
enum Answer {
    Following {
        timeline: u32,
    },
    Wal(Vec<Record>),
    Alive,
    Position(WalEnd),
    Directory {
        wal: Wal,
        newest_history: u32,
    },
    /// Not a primary, or not on its history.
    Refused,
}

/// A standby's report of how far it has flushed.
#[derive(Debug, Serialize, Deserialize)]
struct Flushed(u64);

/// One node's data directory, which a crash keeps, and its server, which a
/// crash does not.
struct Postgres {
    wal: Wal,
    /// The newest timeline a history file here names.
    newest_history: u32,
    standby: bool,
    upstream: Option<SocketAddr>,
    readonly: bool,
    sync_names: String,
    slots: HashSet<String>,
    server: Option<Server>,
}

struct Server {
    /// One walsender per connection, as `pg_stat_replication` lists them: a
    /// standby that reconnected is there twice until the old one times out.
    standbys: BTreeMap<u64, Walsender>,
    /// Commits waiting for a standby.
    waiting: Vec<Commit>,
    wal_moved: Arc<Notify>,
    /// Whether this standby's receiver is streaming.
    streaming: bool,
    receiver: Option<JoinHandle<()>>,
    postmaster: JoinHandle<()>,
}

#[derive(Debug, Clone, Copy)]
struct Walsender {
    node: NodeId,
    flushed: u64,
}

struct Commit {
    write: u64,
    end: u64,
    /// Dropped unanswered when the session is severed: outcome unknown.
    committed: oneshot::Sender<()>,
}

impl Postgres {
    fn is_primary(&self) -> bool {
        self.server.is_some() && !self.standby
    }

    fn client_writable(&self) -> bool {
        self.is_primary() && !self.readonly
    }

    /// `FIRST k (a, b)`, as the standbys it names and how many must hold a
    /// commit.
    #[allow(
        clippy::unwrap_in_result,
        reason = "`None` is an empty list; one this model cannot read is a bug"
    )]
    fn sync_list(&self) -> Option<(usize, Vec<NodeId>)> {
        let list = self.sync_names.strip_prefix("FIRST ")?;
        let (required, names) = list.split_once(" (").unwrap();
        let names = names
            .trim_end_matches(')')
            .split(", ")
            .map(|name| name.strip_prefix("pgbattery_node_").unwrap())
            .map(|id| id.parse().unwrap())
            .collect();
        Some((required.parse().unwrap(), names))
    }

    /// The connections `PostgreSQL` designates `sync`: those of the standby
    /// listed first, first.
    fn sync_standbys(&self) -> Vec<u64> {
        let (Some((required, names)), Some(server)) = (self.sync_list(), &self.server) else {
            return Vec::new();
        };
        let connections = |name: NodeId| {
            let on = server.standbys.iter();
            on.filter(move |(_, standby)| standby.node == name)
                .map(|(connection, _)| *connection)
        };
        names
            .into_iter()
            .flat_map(connections)
            .take(required)
            .collect()
    }

    /// How many of those have flushed this server's WAL up to `end`.
    fn sync_standbys_holding(&self, end: u64) -> usize {
        let Some(server) = &self.server else {
            return 0;
        };
        let sync = self.sync_standbys().into_iter();
        sync.filter_map(|connection| server.standbys.get(&connection))
            .filter(|standby| standby.flushed >= end)
            .count()
    }

    /// Up to where every commit is acknowledged, and whether a standby holds
    /// them.
    fn acknowledged_to(&self, sabotage: Option<Sabotage>) -> Option<(u64, bool)> {
        let waits = sabotage != Some(Sabotage::CommitWaitsForNobody);
        let Some((required, _)) = self.sync_list().filter(|_| waits) else {
            return Some((u64::MAX, false));
        };
        let server = self.server.as_ref()?;
        let sync = self.sync_standbys();
        if sync.len() < required {
            return None;
        }
        sync.iter()
            .filter_map(|connection| server.standbys.get(connection))
            .map(|standby| standby.flushed)
            .min()
            .map(|lsn| (lsn, true))
    }
}

/// The disk one node's `PostgreSQL` lives on; outlives every incarnation.
#[derive(Clone)]
pub(super) struct DataDirectory(Arc<Mutex<Postgres>>);

impl DataDirectory {
    /// The founding cluster: node 1 is the primary the others were cloned from.
    pub(super) fn founding(node: NodeId) -> Self {
        let primary = 1;
        Self(Arc::new(Mutex::new(Postgres {
            wal: Wal::founding(),
            newest_history: 1,
            standby: node != primary,
            upstream: (node != primary).then(|| pg_addr(primary)),
            readonly: true,
            sync_names: String::new(),
            slots: HashSet::new(),
            server: None,
        })))
    }

    pub(super) fn client_writable(&self) -> bool {
        self.0.lock().client_writable()
    }

    /// Where its WAL ends, as `(timeline, lsn)`.
    pub(super) fn wal_end(&self) -> (u32, u64) {
        let end = self.0.lock().wal.end();
        (end.timeline, end.lsn)
    }

    pub(super) fn writes(&self) -> Vec<u64> {
        self.0.lock().wal.writes()
    }

    /// What a reader of `node`'s server sees: a commit that waits for its
    /// standbys is not there yet.
    pub(super) fn shows(&self, node: NodeId) -> Shown {
        let pg = self.0.lock();
        let waiting = pg.server.iter().flat_map(|server| &server.waiting);
        let waiting: HashSet<u64> = waiting.map(|commit| commit.write).collect();
        let mut writes = pg.wal.writes();
        writes.retain(|write| !waiting.contains(write));
        let list = pg.sync_list().filter(|_| pg.is_primary());
        Shown {
            node,
            writes,
            required: list.map_or(0, |(required, _)| required),
        }
    }

    /// How many standbys stream from this server.
    pub(super) fn standbys(&self) -> usize {
        let pg = self.0.lock();
        let Some(server) = &pg.server else {
            return 0;
        };
        let nodes: HashSet<NodeId> = server.standbys.values().map(|s| s.node).collect();
        nodes.len()
    }

    /// The host died: its server went with it.
    pub(super) fn lost_server(&self) {
        self.0.lock().server = None;
    }
}

/// One host's sessions with its `PostgreSQL`.
#[derive(Clone)]
pub(super) struct Pg {
    pub node: NodeId,
    pub data: DataDirectory,
    pub net: Net,
    pub clock: HostClock,
    pub history: History,
    pub rng: Arc<Mutex<SmallRng>>,
    pub archiving: bool,
    /// What this node has applied of the log, once its Raft runs: the oracle's
    /// view of which mode an acknowledgement was given under.
    pub log_state: Arc<OnceLock<Arc<RwLock<ClusterState>>>>,
    pub sabotage: Option<Sabotage>,
}

impl std::fmt::Debug for Pg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pg")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

fn not_running() -> Error {
    Error::PostgresNotReady("model: nothing listening on the port".to_string())
}

impl Pg {
    fn log(&self, what: impl std::fmt::Display) {
        self.history.event(self.clock.elapsed(), self.node, what);
    }

    pub(super) async fn takes(&self, millis: std::ops::Range<u64>) {
        let millis = self.rng.lock().random_range(millis);
        sleep(Duration::from_millis(millis)).await;
    }

    /// One statement on a running server.
    async fn query<T>(&self, statement: impl FnOnce(&mut Postgres) -> T + Send) -> Result<T> {
        self.takes(1..4).await;
        let mut pg = self.data.0.lock();
        if pg.server.is_none() {
            return Err(not_running());
        }
        Ok(statement(&mut pg))
    }

    /// Commit `write` as a client would, returning once it is acknowledged,
    /// refused, or its session is gone.
    pub(super) async fn write(&self, write: u64) {
        let committed = self.query(|pg| {
            if !pg.client_writable() {
                return None;
            }
            let end = pg.wal.commit(write);
            let (committed, acknowledged) = oneshot::channel();
            let server = pg.server.as_mut()?;
            server.waiting.push(Commit {
                write,
                end,
                committed,
            });
            server.wal_moved.notify_waiters();
            self.acknowledge(pg);
            Some(acknowledged)
        });
        if let Ok(Some(acknowledged)) = committed.await {
            drop(acknowledged.await);
        }
    }

    /// Answer every commit the sync list is satisfied for.
    fn acknowledge(&self, pg: &mut Postgres) {
        let Some((lsn, held)) = pg.acknowledged_to(self.sabotage) else {
            return;
        };
        let Some(server) = pg.server.as_mut() else {
            return;
        };
        let done: Vec<Commit> = server
            .waiting
            .extract_if(.., |commit| commit.end <= lsn)
            .collect();
        let log = self.log_state.get();
        let by_async = log.is_some_and(|log| log.read().sync_replication_active == Some(false));
        for commit in done {
            let at = self.clock.elapsed();
            self.history
                .acked(at, self.node, commit.write, held, by_async);
            // The client may have died with its host.
            commit.committed.send(()).unwrap_or_default();
        }
    }

    /// Bring a server up on the directory as it stands.
    fn launch(&self, pg: &mut Postgres) {
        let upstream = pg.upstream.filter(|_| pg.standby);
        pg.server = Some(Server {
            standbys: BTreeMap::new(),
            waiting: Vec::new(),
            wal_moved: Arc::new(Notify::new()),
            streaming: false,
            receiver: upstream.map(|upstream| tokio::spawn(self.clone().receive(upstream))),
            postmaster: tokio::spawn(self.clone().accept()),
        });
    }

    async fn accept(self) {
        let listener = self.net.listen(pg_addr(self.node), self.clock);
        let mut sessions = JoinSet::new();
        for connection in 0..u64::MAX {
            let (stream, _) = listener.accept().await;
            let pg = self.clone();
            sessions.spawn(async move { drop(pg.serve(connection, stream).await) });
        }
    }

    async fn serve(&self, connection: u64, mut stream: Stream) -> io::Result<()> {
        let ask = stream.recv().await?;
        self.takes(1..4).await;
        if let Ask::Follow { node, from } = ask {
            return self.send_wal(connection, stream, node, from).await;
        }
        let answer = {
            let pg = self.data.0.lock();
            match ask {
                _ if !pg.is_primary() => Answer::Refused,
                Ask::Directory => Answer::Directory {
                    wal: pg.wal.clone(),
                    newest_history: pg.newest_history,
                },
                Ask::Position | Ask::Follow { .. } => Answer::Position(pg.wal.end()),
            }
        };
        stream.send(&answer);
        // The asker closes.
        drop(stream.recv::<Flushed>().await);
        Ok(())
    }

    /// A walsender: stream to `node` until it goes or falls silent.
    async fn send_wal(
        &self,
        connection: u64,
        mut stream: Stream,
        node: NodeId,
        from: WalEnd,
    ) -> io::Result<()> {
        let wal_moved = {
            let mut pg = self.data.0.lock();
            if !pg.is_primary() || !pg.wal.serves(from) || pg.wal.after(from.lsn).is_none() {
                stream.send(&Answer::Refused);
                return Ok(());
            }
            let timeline = pg.newest_history;
            stream.send(&Answer::Following { timeline });
            let server = pg.server.as_mut().unwrap();
            let flushed = from.lsn;
            server
                .standbys
                .insert(connection, Walsender { node, flushed });
            Arc::clone(&server.wal_moved)
        };
        let mut sent = from.lsn;
        let mut heard = tokio::time::Instant::now();
        let ended = loop {
            let moved = wal_moved.notified();
            let records = {
                let pg = self.data.0.lock();
                pg.wal.after(sent).unwrap_or_default().to_vec()
            };
            if let Some(last) = records.last() {
                sent = last.end;
                stream.send(&Answer::Wal(records));
            }
            tokio::select! {
                biased;
                flushed = timeout_at(heard + PEER_TIMEOUT, stream.recv::<Flushed>()) => {
                    let Ok(Ok(Flushed(lsn))) = flushed else {
                        break flushed.map(drop);
                    };
                    heard = tokio::time::Instant::now();
                    let mut pg = self.data.0.lock();
                    // The server may have stopped since; its sessions end next.
                    let server = pg.server.as_mut();
                    if let Some(standby) = server.and_then(|s| s.standbys.get_mut(&connection)) {
                        standby.flushed = lsn;
                    }
                    self.acknowledge(&mut pg);
                }
                () = moved => {}
                () = sleep(KEEPALIVE) => stream.send(&Answer::Alive),
            }
        };
        let mut pg = self.data.0.lock();
        if let Some(server) = pg.server.as_mut() {
            server.standbys.remove(&connection);
            self.log(format_args!("lost standby node{node}"));
            self.acknowledge(&mut pg);
        }
        ended.map_err(io::Error::from)
    }

    /// The walreceiver, which retries for as long as its server runs.
    async fn receive(self, upstream: SocketAddr) {
        loop {
            drop(self.stream_from(upstream).await);
            if let Some(server) = self.data.0.lock().server.as_mut() {
                server.streaming = false;
            }
            sleep(RECEIVER_RETRY).await;
        }
    }

    async fn stream_from(&self, upstream: SocketAddr) -> io::Result<()> {
        let connect = self.net.connect(self.clock, self.node, upstream);
        let mut stream = timeout(PEER_TIMEOUT, connect).await??;
        let from = self.data.0.lock().wal.end();
        let node = self.node;
        stream.send(&Ask::Follow { node, from });
        let Answer::Following { timeline } = timeout(PEER_TIMEOUT, stream.recv()).await?? else {
            return Err(io::ErrorKind::ConnectionRefused.into());
        };
        {
            let mut pg = self.data.0.lock();
            // The receiver fetches the leader's history files first.
            pg.newest_history = pg.newest_history.max(timeline);
            let Some(server) = pg.server.as_mut() else {
                return Err(io::ErrorKind::ConnectionAborted.into());
            };
            server.streaming = true;
        }
        self.log(format_args!(
            "streams from node{} at {}/{:X}",
            node_at(upstream),
            from.timeline,
            from.lsn
        ));
        loop {
            match timeout(RECEIVER_TIMEOUT, stream.recv()).await?? {
                Answer::Wal(records) => {
                    self.takes(1..3).await;
                    if !self.data.0.lock().wal.append(&records) {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                }
                Answer::Alive => {}
                _ => return Err(io::ErrorKind::InvalidData.into()),
            }
            let flushed = self.data.0.lock().wal.end().lsn;
            stream.send(&Flushed(flushed));
        }
    }

    /// Point a running standby at `upstream`, or at nothing.
    fn follow(&self, pg: &mut Postgres, upstream: Option<SocketAddr>) {
        pg.upstream = upstream;
        if let Some(server) = pg.server.as_mut() {
            server.streaming = false;
            if let Some(receiver) = server.receiver.take() {
                receiver.abort();
            }
            server.receiver = upstream.map(|upstream| tokio::spawn(self.clone().receive(upstream)));
        }
    }

    /// One question to another node's primary, `None` when it cannot answer.
    async fn ask(&self, addr: SocketAddr, ask: Ask, budget: Duration) -> Option<Answer> {
        let answer = async {
            let mut stream = self.net.connect(self.clock, self.node, addr).await?;
            stream.send(&ask);
            stream.recv::<Answer>().await
        };
        match timeout(budget, answer).await {
            Ok(Ok(Answer::Refused) | Err(_)) | Err(_) => None,
            Ok(Ok(answer)) => Some(answer),
        }
    }

    /// Fast shutdown: sever the clients, then let every standby take the last
    /// record before the server goes.
    async fn shut_down(&self) {
        let last = {
            let mut pg = self.data.0.lock();
            let primary = pg.is_primary();
            let last = primary.then(|| pg.wal.shutdown_checkpoint(self.archiving));
            if let Some(server) = pg.server.as_mut() {
                server.waiting.clear();
                server.wal_moved.notify_waiters();
            }
            last
        };
        self.takes(30..150).await;
        while let Some(last) = last
            && self.data.0.lock().server.as_ref().is_some_and(|server| {
                server
                    .standbys
                    .values()
                    .any(|standby| standby.flushed < last)
            })
        {
            sleep(Duration::from_millis(20)).await;
        }
        let server = self.data.0.lock().server.take();
        if let Some(server) = server {
            for task in server.receiver.into_iter().chain([server.postmaster]) {
                // Awaited, or its port would outlive it into the next start.
                task.abort();
                drop(task.await);
            }
            let WalEnd { timeline, lsn } = self.data.0.lock().wal.end();
            self.log(format_args!("PostgreSQL stopped at {timeline}/{lsn:X}"));
        }
    }

    async fn start_up(&self) {
        self.takes(200..600).await;
        let mut pg = self.data.0.lock();
        // Every start is born fenced.
        pg.readonly = true;
        self.launch(&mut pg);
        let role = if pg.standby { "standby" } else { "primary" };
        drop(pg);
        self.log(format_args!("PostgreSQL started, a fenced {role}"));
    }

    /// Stop, discard what the leader does not have, and come back following it.
    async fn rewind_onto(&self, leader: SocketAddr, terms: FollowTerms) -> Result<()> {
        let end = self.data.0.lock().wal.end().lsn;
        self.shut_down().await;
        let Some(Answer::Directory {
            wal,
            newest_history,
        }) = self.ask(leader, Ask::Directory, PEER_TIMEOUT).await
        else {
            self.start_up().await;
            return Err(Error::Postgres("model: rewind source gone".to_string()));
        };
        self.takes(300..1_500).await;
        let fork = self.data.0.lock().wal.fork_from(&wal);
        let Some(fork) = fork else {
            self.start_up().await;
            return Err(Error::Postgres("model: same timeline".to_string()));
        };
        let discarded = end.saturating_sub(fork.lsn);
        let budget = crate::config::constants::LSN_CATCHUP_THRESHOLD_BYTES_ASYNC;
        let may_hold_acknowledged = fork.timeline <= terms.async_through;
        if may_hold_acknowledged && discarded > budget {
            self.start_up().await;
            return Err(Error::Postgres("model: rewind past the RPO".to_string()));
        }
        {
            let mut pg = self.data.0.lock();
            pg.wal.truncate(fork.lsn);
            pg.newest_history = newest_history;
            pg.standby = true;
            pg.upstream = Some(leader);
            pg.sync_names.clear();
        }
        self.history.tally(|t| t.rewinds += 1);
        self.log(format_args!(
            "rewound {discarded} bytes to {}/{:X}",
            fork.timeline, fork.lsn
        ));
        self.start_up().await;
        Ok(())
    }
}

#[allow(
    clippy::unused_async_trait_impl,
    reason = "some operations need no wait here and do against a real server"
)]
impl PgControl for Pg {
    fn has_postmaster(&self) -> bool {
        self.data.0.lock().server.is_some()
    }

    fn postmaster_state(&mut self) -> Result<PostmasterState> {
        Ok(if self.has_postmaster() {
            PostmasterState::Running
        } else {
            PostmasterState::NotRunning
        })
    }

    async fn start(&mut self) -> Result<()> {
        if !self.has_postmaster() {
            self.start_up().await;
        }
        Ok(())
    }

    async fn is_in_recovery(&self) -> Result<bool> {
        self.query(|pg| pg.standby).await
    }

    async fn verify_promotion_safe(&self) -> Result<TimelineInfo> {
        let end = self.query(|pg| pg.wal.end()).await?;
        Ok(TimelineInfo {
            timeline_id: u64::from(end.timeline),
            redo_lsn: format!("0/{:X}", end.lsn),
            checkpoint_lsn: format!("0/{:X}", end.lsn),
        })
    }

    async fn promote(&mut self, sync_standby_names: &str) -> Result<()> {
        let standby = self
            .query(|pg| {
                if pg.standby {
                    // Armed before the promotion, which ends the receiver.
                    pg.sync_names = sync_standby_names.to_string();
                    pg.readonly |= !sync_standby_names.is_empty();
                    self.follow(pg, None);
                }
                pg.standby
            })
            .await?;
        if !standby {
            return Ok(());
        }
        self.takes(50..300).await;
        let mut pg = self.data.0.lock();
        pg.newest_history += 1;
        let timeline = pg.newest_history;
        pg.wal.begin_timeline(timeline);
        pg.standby = false;
        drop(pg);
        self.history.tally(|t| t.promotions += 1);
        self.log(format_args!("promoted onto timeline {timeline}"));
        Ok(())
    }

    async fn newest_timeline_history(&self) -> Result<u32> {
        Ok(self.data.0.lock().newest_history)
    }

    async fn prepare_promotion_onto(&self, claimed: u32) -> Result<()> {
        let mut pg = self.data.0.lock();
        pg.newest_history = pg.newest_history.max(claimed.saturating_sub(1));
        Ok(())
    }

    async fn timeline(&self) -> Result<u32> {
        self.query(|pg| pg.wal.end().timeline).await
    }

    async fn restart_in_recovery(&mut self) -> Result<()> {
        self.shut_down().await;
        {
            let mut pg = self.data.0.lock();
            pg.standby = true;
            pg.upstream = None;
        }
        self.start_up().await;
        Ok(())
    }

    /// The supervisor's decision tree, over the model's facts.
    async fn demote(&mut self, leader: SocketAddr, terms: FollowTerms) -> Result<Followed> {
        if !self.has_postmaster() {
            {
                let mut pg = self.data.0.lock();
                pg.standby = true;
                pg.upstream = Some(leader);
            }
            self.start_up().await;
            return Ok(Followed::Settled);
        }
        let (standby, following, streaming) = self
            .query(|pg| {
                let streaming = pg.server.as_ref().is_some_and(|server| server.streaming);
                (pg.standby, pg.upstream == Some(leader), streaming)
            })
            .await?;
        if standby && following && streaming {
            return Ok(Followed::Settled);
        }
        let Some(Answer::Position(theirs)) = self.ask(leader, Ask::Position, LEADER_PROBE).await
        else {
            if standby && !following {
                // What the former primary still writes may be past the point
                // the new leader forks at.
                self.query(|pg| self.follow(pg, None)).await?;
            }
            return Ok(Followed::Deferred);
        };
        let ours = self.data.0.lock().wal.end();
        let ahead = ours.lsn > theirs.lsn;
        let same_timeline = ours.timeline == theirs.timeline;
        if standby && following && same_timeline && !ahead {
            return Ok(Followed::Deferred);
        }
        if standby && !following && (same_timeline || !ahead) {
            self.log(format_args!("re-points to node{}", node_at(leader)));
            self.query(|pg| self.follow(pg, Some(leader))).await?;
            return Ok(Followed::Settled);
        }
        self.rewind_onto(leader, terms).await?;
        Ok(Followed::Settled)
    }

    async fn set_readonly(&self, readonly: bool) -> Result<()> {
        self.query(|pg| {
            if pg.standby || pg.readonly == readonly {
                return;
            }
            pg.readonly = readonly;
            if readonly {
                self.log("writes closed");
            } else {
                self.history
                    .opened(self.clock.elapsed(), self.node, &pg.wal.writes());
            }
        })
        .await
    }

    async fn get_reportable_lsn(&self) -> Result<String> {
        self.query(|pg| pg.wal.end().lsn)
            .await
            .map(|lsn| format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF))
    }

    async fn system_identifier(&self) -> Result<Option<u64>> {
        Ok(Some(MODEL_LINEAGE))
    }

    async fn probe_role_and_readonly(&self) -> Result<PgWriteState> {
        self.query(|pg| PgWriteState {
            in_recovery: pg.standby,
            read_only: ReadOnlyGuc {
                live: pg.readonly,
                on_reload: pg.readonly,
            },
            sync_list_empty: pg.sync_names.is_empty(),
            sync_standbys: pg.sync_standbys().len(),
        })
        .await
    }

    async fn released_wal_end(&self) -> Result<Option<u64>> {
        self.query(|pg| {
            let committing = pg.server.as_ref().is_some_and(|s| !s.waiting.is_empty());
            (!committing).then(|| pg.wal.end().lsn)
        })
        .await
    }

    async fn sync_standbys_holding(&self, end: u64) -> Result<usize> {
        let level = self.sabotage == Some(Sabotage::StandbysTakenAsLevel);
        self.query(|pg| pg.sync_standbys_holding(if level { 0 } else { end }))
            .await
    }

    async fn terminate_client_backends(&self) -> Result<String> {
        self.query(|pg| {
            let severed = pg.server.as_mut().map(|s| std::mem::take(&mut s.waiting));
            severed.map_or(0, |severed| severed.len()).to_string()
        })
        .await
    }

    async fn get_replication_stats(&self) -> Result<Vec<ReplicationStat>> {
        self.query(|pg| {
            let sync = pg.sync_standbys();
            let listed = pg.sync_list().map_or_default(|(_, names)| names);
            let end = pg.wal.end().lsn;
            let Some(server) = &pg.server else {
                return Vec::new();
            };
            server
                .standbys
                .iter()
                .map(|(connection, standby)| ReplicationStat {
                    application_name: format!("pgbattery_node_{}", standby.node),
                    state: ReplicationState::Streaming,
                    lag_bytes: end.saturating_sub(standby.flushed),
                    lag_seconds: 0.0,
                    sync_state: if sync.contains(connection) {
                        SyncState::Sync
                    } else if listed.contains(&standby.node) {
                        SyncState::Potential
                    } else {
                        SyncState::Async
                    },
                    flushed: standby.flushed,
                    primary_flushed: end,
                })
                .collect()
        })
        .await
    }

    async fn set_sync_standby_names(&self, names: &str) -> Result<()> {
        let lands = self.sabotage != Some(Sabotage::SyncListNeverLands);
        self.query(|pg| {
            if lands && pg.sync_names != names {
                self.log(format_args!("sync list becomes \"{names}\""));
                pg.sync_names = names.to_string();
                self.acknowledge(pg);
            }
        })
        .await
    }

    async fn create_replication_slot(&self, node_id: NodeId) -> Result<()> {
        let slot = ReplicationSlot::for_node(node_id).to_string();
        self.query(|pg| pg.slots.insert(slot)).await.map(drop)
    }

    async fn drop_replication_slot(&self, node_id: NodeId) -> Result<()> {
        let slot = ReplicationSlot::for_node(node_id).to_string();
        self.query(|pg| pg.slots.remove(&slot)).await.map(drop)
    }

    async fn list_physical_replication_slots(&self) -> Result<HashSet<String>> {
        self.query(|pg| pg.slots.clone()).await
    }

    async fn level_client_fence(
        &self,
        _wanted: &crate::governor::reconciler::WantedClientFence,
        _cluster_id: &str,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn answers(&self, budget: Duration) -> impl Future<Output = bool> + Send + 'static {
        let pg = self.clone();
        async move { matches!(timeout(budget, pg.query(|_| ())).await, Ok(Ok(()))) }
    }

    async fn server_version_num(&self) -> Result<u32> {
        self.query(|_| 180_000).await
    }

    async fn stop(&mut self) -> Result<()> {
        self.shut_down().await;
        Ok(())
    }
}

/// The fence's own session with the same server.
#[derive(Debug, Clone)]
pub(super) struct FenceSession(pub Pg);

impl PgFence for FenceSession {
    async fn probe(&self) -> Result<PgWriteState> {
        self.0.probe_role_and_readonly().await
    }

    async fn close(&self) -> Result<()> {
        if self.0.sabotage == Some(Sabotage::FenceClosesNothing) {
            return Ok(());
        }
        self.0.history.tally(|t| t.fences += 1);
        self.0.set_readonly(true).await
    }

    async fn terminate_client_backends(&self) -> Result<String> {
        self.0.terminate_client_backends().await
    }
}

impl VoteSession for Pg {
    fn wal_end(&self) -> BoxFuture<'_, Result<RunningWal>> {
        Box::pin(async {
            if self.sabotage == Some(Sabotage::VotesIgnoreWal) {
                return Err(not_running());
            }
            self.query(|pg| RunningWal::At(pg.wal.end())).await
        })
    }

    fn has_data_directory(&self) -> bool {
        self.sabotage != Some(Sabotage::VotesIgnoreWal)
    }

    fn stopped_wal_end(&self) -> BoxFuture<'_, Result<Option<WalEnd>>> {
        // A server that is not running stopped cleanly: a crash takes the
        // whole host with it.
        Box::pin(async {
            let pg = self.data.0.lock();
            Ok(pg.server.is_none().then(|| pg.wal.end()))
        })
    }

    fn write_state(&self) -> BoxFuture<'_, Result<PgWriteState>> {
        Box::pin(self.probe_role_and_readonly())
    }

    fn standby_holds_all_wal(&self, node: NodeId) -> BoxFuture<'_, Result<bool>> {
        Box::pin(self.query(move |pg| {
            let end = pg.wal.end().lsn;
            let mut standbys = pg.server.iter().flat_map(|s| s.standbys.values());
            standbys.any(|standby| standby.node == node && standby.flushed >= end)
        }))
    }
}
