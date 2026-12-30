//! A model `PostgreSQL` whose replication runs over the simulated network.
//!
//! It keeps the properties the contracts rest on: a commit is acknowledged
//! once the standbys its sync list names have flushed it, a promotion opens the
//! timeline after the newest one its directory knows, a standby streams only
//! from a history it is on, and a clone replaces a directory once it is whole.
//! Every statement takes time from the seed, so a crash can land inside any of
//! them.

mod session;
mod transactions;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use pgbattery_core::{Error, ReplicationSlot, Result, WalEnd};
use rand::RngExt as _;
use rand::rngs::SmallRng;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout, timeout_at};

use super::Sabotage;
use super::boundary::Boundary;
use super::coverage::Situation;
use super::history::{History, Shown};
use super::net::{Net, Stream, node_at, pg_addr};
use super::pg_disk::DiskHealth;
use super::runtime::HostClock;
use super::transcript::Transcript;
use super::wal::{Place, RECORD, Record, Wal};
use crate::governor::pg_control::{DrainSession, MODEL_LINEAGE, PgControl, PgFence};
use crate::governor::state_machine::{ClusterState, NodeId};
use crate::supervisor::{
    CommitsWait, Deposal, Divergence, FollowTerms, Followed, FormerPrimaryAction, Holds,
    NO_STANDBY, PgWriteState, PostmasterState, ReadOnlyGuc, ReplicationStat, ReplicationState,
    RewindDecision, SettledWal, StandbyAction, SyncState, TimelineInfo, WalHistory, WalStanding,
    action_to_follow, action_to_go_on, action_to_step_down, rewind_divergence_decision,
};
use session::Clients;
pub(super) use session::{Reply, Statement};
pub(super) use transactions::{Key, Refusal, Row};

/// `wal_sender_timeout`, and how long a libpq client waits on a silent peer.
pub(super) const PEER_TIMEOUT: Duration = Duration::from_secs(10);
/// `wal_receiver_timeout`, left at its default.
const RECEIVER_TIMEOUT: Duration = Duration::from_mins(1);
/// How long `pg_ctl promote -w` waits.
const PROMOTE_TIMEOUT: Duration = Duration::from_mins(1);
/// `wal_retrieve_retry_interval`, left at its default.
pub(super) const RECEIVER_RETRY: Duration = Duration::from_secs(5);
/// `archive_timeout`, as pgbattery configures it.
const ARCHIVE_TIMEOUT: Duration = Duration::from_mins(1);
/// How long a question to another server waits.
const LEADER_PROBE: Duration = Duration::from_secs(6);
const KEEPALIVE: Duration = Duration::from_secs(3);

/// What one server asks another over a fresh connection.
#[derive(Debug, Serialize, Deserialize)]
pub(super) enum Ask {
    /// A client's session, a [`Statement`] at a time.
    Session,
    /// Stream WAL to `node` from where its own ends.
    Follow {
        node: NodeId,
        from: WalEnd,
        /// The timeline in the name that a sync list counts it by, if it gives
        /// one.
        named_on: Option<u32>,
    },
    /// Where the primary's WAL ends, and the way it came there.
    History,
    /// The primary's directory, for a rewind, or for a clone, whose every page is
    /// `checked`.
    Directory { checked: bool },
    /// Whether the server, whatever its role, knows of a damaged page.
    Damage,
}

#[derive(Debug, Serialize, Deserialize)]
enum Answer {
    Following {
        timeline: u32,
    },
    Wal(Vec<Record>),
    Alive,
    History {
        left: Vec<WalEnd>,
        end: WalEnd,
    },
    Directory {
        wal: Wal,
        newest_history: u32,
    },
    /// Whether a page fails its checksum, as a clone finds or was found before.
    Damaged(bool),
    /// Not a primary, or not on its history.
    Refused,
}

/// A standby's report of how far it has flushed.
#[derive(Debug, Serialize, Deserialize)]
struct Flushed(u64);

/// One node's data directory, which a crash keeps, and its server, which a
/// crash does not.
#[allow(
    clippy::struct_excessive_bools,
    reason = "each is a fact a data directory holds by itself"
)]
pub(super) struct Postgres {
    pub(super) wal: Wal,
    /// The newest timeline a history file here names.
    newest_history: u32,
    pub(super) standby: bool,
    upstream: Option<SocketAddr>,
    /// The timeline of the leader it follows under the name a sync list counts
    /// it by, if it does.
    named_on: Option<u32>,
    readonly: bool,
    sync_names: String,
    slots: HashSet<String>,
    /// Where crash recovery begins. What comes before is in the pages.
    pub(super) redo: u64,
    /// The rows on damaged pages.
    pub(super) bad_pages: BTreeSet<Key>,
    /// Whether this directory is marked for one.
    marked_damaged: bool,
    /// Whether queries here lock what a standby is about to replay, one after
    /// the other.
    queried: bool,
    pub(super) server: Option<Server>,
    /// Whether its last server shut down. A primary that did not comes up as a
    /// standby of nobody.
    pub(super) shut_down: bool,
    /// Whether its last server exited by itself, under a node that still runs.
    pub(super) exited: bool,
    /// How often it has come to show commits it never acknowledged since the
    /// oracle last looked.
    releases: u32,
    /// How often it has promoted since the oracle last looked.
    promotions: u32,
    /// Whom it told where its WAL ends, and what, until it attaches or opens:
    /// it may take nothing from anyone else meanwhile, nor confirm a commit.
    pub(super) said: Option<(SocketAddr, WalEnd)>,
    /// The same, if a disk lost some of what it said that it holds.
    pub(super) no_longer_has: Option<(SocketAddr, WalEnd)>,
    /// What it has on record as given up.
    given_up: Option<WalEnd>,
    /// Whether it crashed as a primary, and has followed nobody since.
    crashed: bool,
    /// Where its WAL ended as it crashed as a primary, on record because its
    /// recovery wrote past that.
    recovered_from: Option<WalEnd>,
}

pub(super) struct Server {
    /// One walsender per connection, as `pg_stat_replication` lists them: a
    /// standby that reconnected is there twice until the old one times out.
    standbys: BTreeMap<u64, Walsender>,
    clients: Clients,
    /// Commits waiting for a standby.
    waiting: Vec<Commit>,
    /// Whether they do: the checkpointer has read that there is a sync list.
    commits_wait: bool,
    /// Whether it has met a damaged page, in a query or a clone.
    met_damage: bool,
    started: Duration,
    wal_moved: Arc<Notify>,
    /// The timeline this standby's receiver is streaming, if it is.
    streaming: Option<u32>,
    receiver: Option<JoinHandle<()>>,
    postmaster: JoinHandle<()>,
    housekeeper: JoinHandle<()>,
    /// Since when no standby has been connected, while none is.
    alone_since: Duration,
    /// When the reconciler last read `pg_stat_replication`.
    sampled: Duration,
}

#[derive(Debug, Clone, Copy)]
struct Walsender {
    node: NodeId,
    named_on: Option<u32>,
    flushed: u64,
    /// Its WAL is another history's from some point on. `PostgreSQL` cannot
    /// tell; the oracle can.
    diverged: bool,
    /// When its standby last reported.
    heard: Duration,
}

impl Walsender {
    /// Whether the sync list of a primary that writes on `timeline` can have its
    /// name.
    fn counts_on(&self, timeline: u32) -> bool {
        self.named_on == Some(timeline)
    }
}

struct Commit {
    write: u64,
    end: u64,
    /// Dropped unanswered when the session is severed: outcome unknown.
    committed: oneshot::Sender<()>,
}

impl Server {
    /// End all it runs. Its sessions go with the postmaster's task.
    pub(super) fn abort(self) {
        let receiver = self.receiver.into_iter();
        for task in receiver.chain([self.postmaster, self.housekeeper]) {
            task.abort();
        }
    }
}

impl Postgres {
    fn is_primary(&self) -> bool {
        self.server.is_some() && !self.standby
    }

    fn knows_of_damage(&self) -> bool {
        let met = |server: &Server| server.met_damage;
        self.marked_damaged || self.server.as_ref().is_some_and(met)
    }

    /// Whether its next start is that of a primary that crashed.
    const fn crashed_as_primary(&self) -> bool {
        self.crashed || (!self.standby && !self.shut_down)
    }

    /// Where the WAL ends that counts.
    fn wal_end(&self) -> WalEnd {
        self.recovered_from.unwrap_or_else(|| self.wal.end())
    }

    pub(super) fn client_writable(&self) -> bool {
        let open = |server: &Server| !server.is_closed_to_clients();
        self.is_primary() && !self.readonly && self.server.as_ref().is_some_and(open)
    }

    /// End the client sessions, answering none. The commits they waited on are
    /// there to read from now on. Returns how many there were.
    fn end_sessions(&mut self) -> usize {
        let ended = self.server.as_mut().map_or(0, Server::evict_clients);
        self.releases += u32::from(ended > 0);
        ended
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
            .filter_map(|name| name.strip_prefix("pgbattery_node_"))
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
        let written = self.wal.end().timeline;
        let connections = |name: NodeId| {
            let on = server.standbys.iter();
            on.filter(move |(_, standby)| standby.counts_on(written) && standby.node == name)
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
    /// them. None while the list is empty and commits wait all the same.
    fn acknowledged_to(&self, sabotage: Option<Sabotage>) -> Option<(u64, bool)> {
        let server = self.server.as_ref()?;
        if !server.commits_wait || sabotage == Some(Sabotage::CommitWaitsForNobody) {
            return Some((u64::MAX, false));
        }
        let (required, _) = self.sync_list()?;
        let sync = self.sync_standbys();
        if sync.len() < required {
            return None;
        }
        let counted = || sync.iter().filter_map(|on| server.standbys.get(on));
        let lsn = counted().map(|standby| standby.flushed).min()?;
        Some((lsn, counted().any(|standby| !standby.diverged)))
    }
}

/// The disk one node's `PostgreSQL` lives on; outlives every incarnation.
#[derive(Clone)]
pub(super) struct DataDirectory(pub(super) Arc<Mutex<Postgres>>);

impl DataDirectory {
    /// The founding cluster: node 1 is the primary the others were cloned from.
    pub(super) fn founding(node: NodeId) -> Self {
        let primary = 1;
        Self(Arc::new(Mutex::new(Postgres {
            wal: Wal::founding(),
            newest_history: 1,
            standby: node != primary,
            upstream: (node != primary).then(|| pg_addr(primary)),
            named_on: None,
            readonly: true,
            sync_names: if node == primary { "" } else { NO_STANDBY }.to_string(),
            slots: HashSet::new(),
            redo: 0,
            bad_pages: BTreeSet::new(),
            marked_damaged: false,
            queried: false,
            server: None,
            shut_down: true,
            exited: false,
            releases: 0,
            promotions: 0,
            said: None,
            no_longer_has: None,
            given_up: None,
            crashed: false,
            recovered_from: None,
        })))
    }

    /// Put a backup in place of a stopped directory: one from before the last
    /// write that is in `elsewhere`. What this one held is on record.
    pub(super) fn restore_without_the_last(&self, elsewhere: &BTreeSet<u64>) -> bool {
        let mut pg = self.0.lock();
        let held = pg.wal_end();
        if pg.server.is_some() || pg.given_up.is_some() {
            return false;
        }
        pg.wal.lose_from_the_last(elsewhere);
        pg.given_up = Some(held);
        pg.crashed = false;
        pg.recovered_from = None;
        pg.standby = true;
        pg.upstream = None;
        pg.shut_down = true;
        pg.said = None;
        pg.bad_pages.clear();
        pg.marked_damaged = false;
        pg.wal_end() < held
    }

    pub(super) fn gave_up(&self) -> bool {
        self.0.lock().given_up.is_some()
    }

    pub(super) fn take_promotion(&self) -> bool {
        std::mem::take(&mut self.0.lock().promotions) > 0
    }

    pub(super) fn client_writable(&self) -> bool {
        self.0.lock().client_writable()
    }

    pub(super) fn has_server(&self) -> bool {
        self.0.lock().server.is_some()
    }

    pub(super) fn knows_damage(&self) -> bool {
        self.0.lock().knows_of_damage()
    }

    /// Whether it has no `standby.signal`.
    pub(super) fn is_a_primarys(&self) -> bool {
        !self.0.lock().standby
    }

    /// Where the WAL ends that counts, as `(timeline, lsn)`.
    pub(super) fn wal_end(&self) -> (u32, u64) {
        let end = self.0.lock().wal_end();
        (end.timeline, end.lsn)
    }

    pub(super) fn writes(&self) -> Vec<u64> {
        self.0.lock().wal.writes()
    }

    /// What a reader of `node`'s server sees, if it runs: a commit that waits
    /// for its standbys is not there yet.
    pub(super) fn shows(&self, node: NodeId) -> Option<Shown> {
        let pg = self.0.lock();
        let waiting = pg.server.as_ref()?.waiting.iter();
        let waiting: HashSet<u64> = waiting.map(|commit| commit.write).collect();
        let mut writes = pg.wal.writes();
        writes.retain(|write| !waiting.contains(write));
        Some(Shown {
            node,
            writes,
            required: pg.sync_list().map_or(0, |(required, _)| required),
        })
    }

    /// Whether it has come to show commits it never acknowledged since this was
    /// last asked: their sessions ended, or it started over them.
    pub(super) fn has_released(&self) -> bool {
        std::mem::take(&mut self.0.lock().releases) > 0
    }

    /// How many standbys stream from this server under their sync names.
    pub(super) fn standbys(&self) -> usize {
        let pg = self.0.lock();
        let Some(server) = &pg.server else {
            return 0;
        };
        let written = pg.wal.end().timeline;
        let standbys = server.standbys.values();
        let counted = standbys.filter(|standby| standby.counts_on(written));
        let nodes: HashSet<NodeId> = counted.map(|standby| standby.node).collect();
        nodes.len()
    }

    /// What it says that it holds, as `Holdings` does: a server that crashed says
    /// so only once it runs again. No WAL is recycled here.
    pub(super) fn holds(&self) -> Option<Holds> {
        let pg = self.0.lock();
        let says = pg.given_up.is_none() && (pg.server.is_some() || pg.shut_down);
        says.then(|| Holds {
            lineage: MODEL_LINEAGE,
            history: pg.wal.history(),
            crashed: pg.crashed,
            recovered_from: pg.recovered_from,
            since: 0,
            damaged: pg.knows_of_damage(),
        })
    }

    /// Have queries in the way of replay on this standby from now on. False if it
    /// is none that runs, or has them.
    pub(super) fn begin_queries(&self) -> bool {
        let mut pg = self.0.lock();
        let begins = pg.standby && pg.server.is_some() && !pg.queried;
        pg.queried |= begins;
        begins
    }

    /// A query sets hint bits on 32 pages, whose images are WAL.
    pub(super) fn write_hint_bits(&self) {
        let mut pg = self.0.lock();
        if pg.is_primary() {
            pg.wal.housekeeping(32 * 8 * 1_024);
            if let Some(server) = &pg.server {
                server.wal_moved.notify_waiters();
            }
        }
    }

    /// What this primary's part of `boundary` counts from, while it does.
    pub(super) fn counts_from(&self, boundary: Boundary) -> Option<Duration> {
        let pg = self.0.lock();
        let server = pg.server.as_ref().filter(|_| pg.is_primary())?;
        let (alone, sync) = (server.standbys.is_empty(), !pg.sync_names.is_empty());
        match boundary {
            Boundary::PeerTimeout => server.standbys.values().map(|s| s.heard).min(),
            Boundary::AsyncFallback => (alone && sync).then_some(server.alone_since),
            Boundary::ReturnToSync => (!alone && !sync).then_some(server.sampled),
            _ => None,
        }
    }

    /// The host died: its server went with it.
    pub(super) fn lost_server(&self) {
        let mut pg = self.0.lock();
        pg.server = None;
        pg.exited = false;
    }
}

/// Where a node stands by timeline numbers and positions alone, which nothing
/// goes by ([`Sabotage::FollowsUnshown`]).
fn standing_by_numbers(ours: &WalHistory, theirs: &WalHistory, following: bool) -> WalStanding {
    let same_timeline = ours.end.timeline == theirs.end.timeline;
    let behind = ours.end.lsn <= theirs.end.lsn;
    if same_timeline && behind || !following && (same_timeline || behind) {
        return WalStanding::On(theirs.end.timeline);
    }
    match ours.fork_with(theirs) {
        Some(fork) if fork < ours.end => WalStanding::Past(Divergence {
            held: ours.end,
            fork,
        }),
        _ => WalStanding::Short,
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
    pub transcript: Transcript,
    pub rng: Arc<Mutex<SmallRng>>,
    pub disk: DiskHealth,
    /// The longest that copying a directory takes.
    pub copy_ms: u64,
    /// This process starts no server any more.
    pub over: Arc<AtomicBool>,
    pub archiving: bool,
    pub shares_blocks: bool,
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
    pub(super) fn log(&self, what: impl std::fmt::Display) {
        self.history.event(self.clock.elapsed(), self.node, what);
    }

    pub(super) async fn takes(&self, millis: Range<u64>) {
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

    /// Whether this node's log promises a write to no standby. Two voters
    /// promise none, whatever it says of the mode yet.
    fn by_async(&self) -> bool {
        self.log_state.get().is_some_and(|log| {
            let log = log.read();
            log.sync_replication_active == Some(false) || log.voter_ids.len() == 2
        })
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
        let by_async = self.by_async();
        for commit in done {
            let at = self.clock.elapsed();
            if pg.said.is_some() {
                let what = format!(
                    "node{} confirmed write {} after it settled",
                    self.node, commit.write
                );
                self.history.violate(at, "L3", what);
            }
            self.history
                .acked(at, self.node, commit.write, held, by_async);
            self.history.gave_word(self.node, [commit.write]);
            // The client may have died with its host.
            commit.committed.send(()).unwrap_or_default();
        }
    }

    /// Write the sync list. Commits go by it once the checkpointer has read it:
    /// at once, or after what is left of a checkpoint.
    fn write_sync_list(&self, pg: &mut Postgres, names: &str) {
        pg.sync_names = names.to_string();
        let checkpointer = self.clone();
        tokio::spawn(async move {
            let busy = checkpointer.rng.lock().random_bool(0.2);
            checkpointer.takes(1..if busy { 2_000 } else { 20 }).await;
            let mut pg = checkpointer.data.0.lock();
            let waits = !pg.sync_names.is_empty();
            if let Some(server) = pg.server.as_mut() {
                server.commits_wait = waits;
            }
            checkpointer.acknowledge(&mut pg);
        });
    }

    /// Bring a server up on the directory as it stands.
    pub(super) fn launch(&self, pg: &mut Postgres) {
        if !pg.standby && !pg.shut_down {
            pg.crashed = true;
            pg.standby = true;
            pg.upstream = None;
            // Under a transaction with many subtransactions no standby would
            // serve, so it recovers in place first, and that writes.
            if self.rng.lock().random_bool(0.3) {
                let end = pg.wal.end();
                pg.wal
                    .housekeeping(RECORD << self.rng.lock().random_range(0..6));
                pg.wal.shutdown_checkpoint(self.archiving);
                let unsaid = self.sabotage == Some(Sabotage::RecoversUnsaid);
                pg.recovered_from = (!unsaid).then_some(end);
                self.history.reached(Situation::RecoveredInPlace);
                self.log(format_args!(
                    "recovered in place from {}/{:X}",
                    end.timeline, end.lsn
                ));
            }
        }
        pg.shut_down = false;
        pg.redo = pg.wal.end().lsn;
        pg.releases += 1;
        let upstream = pg.upstream.filter(|_| pg.standby);
        pg.server = Some(Server {
            standbys: BTreeMap::new(),
            clients: Clients::new(self.sabotage),
            waiting: Vec::new(),
            commits_wait: !pg.sync_names.is_empty(),
            met_damage: false,
            started: self.clock.elapsed(),
            wal_moved: Arc::new(Notify::new()),
            streaming: None,
            receiver: upstream.map(|upstream| tokio::spawn(self.clone().receive(upstream))),
            postmaster: tokio::spawn(self.clone().accept()),
            housekeeper: tokio::spawn(self.clone().keep_house()),
            alone_since: self.clock.elapsed(),
            sampled: self.clock.elapsed(),
        });
        self.recover(pg);
    }

    /// The WAL a primary writes unasked, fenced or not. One `SELECT count(*)`
    /// on a fenced `PostgreSQL` 18 wrote 11 MB of it, for hint bits.
    async fn keep_house(self) {
        let mut switched = self.clock.elapsed();
        loop {
            self.takes(500..8_000).await;
            let size = RECORD << self.rng.lock().random_range(0..13);
            let mut pg = self.data.0.lock();
            if pg.is_primary() {
                pg.wal.housekeeping(size);
                let now = self.clock.elapsed();
                if self.archiving && now >= switched + ARCHIVE_TIMEOUT {
                    pg.wal.switch_segment();
                    switched = now;
                }
                if let Some(server) = &pg.server {
                    server.wal_moved.notify_waiters();
                }
            }
        }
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
        if let Ask::Follow {
            node,
            from,
            named_on,
        } = ask
        {
            let written = self.data.0.lock().wal.end().timeline;
            let standby = Walsender {
                node,
                named_on: named_on.map(|on| if self.names_timelines() { on } else { written }),
                flushed: from.lsn,
                diverged: false,
                heard: self.clock.elapsed(),
            };
            return self.send_wal(connection, stream, standby, from).await;
        }
        if matches!(ask, Ask::Session) {
            return self.serve_client(connection, stream).await;
        }
        let answer = {
            let mut pg = self.data.0.lock();
            match ask {
                Ask::Damage => Answer::Damaged(pg.knows_of_damage()),
                _ if !pg.is_primary() => Answer::Refused,
                Ask::Directory { checked: true } if !pg.bad_pages.is_empty() => {
                    pg.server.as_mut().unwrap().met_damage = true;
                    Answer::Damaged(true)
                }
                Ask::Directory { .. } => Answer::Directory {
                    wal: pg.wal.clone(),
                    newest_history: pg.newest_history,
                },
                Ask::History | Ask::Follow { .. } | Ask::Session => {
                    let WalHistory { left, end } = pg.wal.history();
                    Answer::History { left, end }
                }
            }
        };
        stream.send(&answer);
        // The asker closes.
        drop(stream.recv::<Flushed>().await);
        Ok(())
    }

    /// A walsender: stream to a standby until it goes or falls silent.
    async fn send_wal(
        &self,
        connection: u64,
        mut stream: Stream,
        standby: Walsender,
        from: WalEnd,
    ) -> io::Result<()> {
        let node = standby.node;
        let (place, timeline, wal_moved) = {
            let mut pg = self.data.0.lock();
            let place = pg.wal.place(from);
            if !pg.is_primary() || place == Place::Off {
                stream.send(&Answer::Refused);
                return Ok(());
            }
            let timeline = pg.newest_history;
            let server = pg.server.as_mut().unwrap();
            if server.standbys.values().any(|standby| standby.node == node) {
                self.history.reached(Situation::StandbyListedTwice);
            }
            let diverged = place == Place::Past;
            let standby = Walsender {
                diverged,
                ..standby
            };
            server.standbys.insert(connection, standby);
            (place, timeline, Arc::clone(&server.wal_moved))
        };
        if place == Place::Past {
            // It has said how far it is before it hears where its timeline
            // ended, and every commit up to there is acknowledged.
            self.acknowledge(&mut self.data.0.lock());
            self.takes(5..30).await;
            self.lose_standby(connection);
            stream.send(&Answer::Refused);
            return Ok(());
        }
        stream.send(&Answer::Following { timeline });
        let mut sent = from.lsn;
        let mut heard = tokio::time::Instant::now();
        let patience = match self.sabotage {
            Some(Sabotage::SilentStandbyIsKept) => Duration::from_hours(1),
            _ => PEER_TIMEOUT,
        };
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
                flushed = timeout_at(heard + patience, stream.recv::<Flushed>()) => {
                    let Ok(Ok(Flushed(lsn))) = flushed else {
                        break flushed.map(drop);
                    };
                    heard = tokio::time::Instant::now();
                    let mut pg = self.data.0.lock();
                    // The server may have stopped since; its sessions end next.
                    let server = pg.server.as_mut();
                    if let Some(standby) = server.and_then(|s| s.standbys.get_mut(&connection)) {
                        standby.flushed = lsn;
                        standby.heard = self.clock.elapsed();
                    }
                    self.acknowledge(&mut pg);
                }
                () = moved => {}
                () = sleep(KEEPALIVE) => stream.send(&Answer::Alive),
            }
        };
        self.lose_standby(connection);
        self.log(format_args!("lost standby node{node}"));
        ended.map_err(io::Error::from)
    }

    /// A walsender is gone, and the next standby listed counts in its place.
    fn lose_standby(&self, connection: u64) {
        let mut pg = self.data.0.lock();
        if let Some(server) = pg.server.as_mut() {
            server.standbys.remove(&connection);
            if server.standbys.is_empty() {
                server.alone_since = self.clock.elapsed();
            }
            self.acknowledge(&mut pg);
        }
    }

    /// The walreceiver, which retries for as long as its server runs.
    async fn receive(self, upstream: SocketAddr) {
        loop {
            self.replays_the_rest().await;
            drop(self.stream_from(upstream).await);
            if let Some(server) = self.data.0.lock().server.as_mut() {
                server.streaming = None;
            }
            sleep(RECEIVER_RETRY).await;
        }
    }

    async fn stream_from(&self, upstream: SocketAddr) -> io::Result<()> {
        let connect = self.net.connect(self.clock, self.node, upstream);
        let mut stream = timeout(PEER_TIMEOUT, connect).await??;
        let (from, named_on) = {
            let pg = self.data.0.lock();
            (pg.wal.end(), pg.named_on)
        };
        let node = self.node;
        stream.send(&Ask::Follow {
            node,
            from,
            named_on,
        });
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
            server.streaming = Some(timeline);
        }
        self.log(format_args!(
            "streams from node{} at {}/{:X}",
            node_at(upstream),
            from.timeline,
            from.lsn
        ));
        // The request itself said how far it is.
        let mut told = 0;
        self.confirm(&mut told, from.lsn);
        loop {
            match timeout(RECEIVER_TIMEOUT, stream.recv()).await?? {
                Answer::Wal(records) => {
                    self.takes(1..3).await;
                    self.disk.writes().await;
                    let mut pg = self.data.0.lock();
                    let appended = self.has_room(&mut pg) && pg.wal.append(&records);
                    let end = pg.wal.end().lsn;
                    if let Some(server) = pg.server.as_mut() {
                        self.replay_later(server, end);
                    }
                    let told = pg.said.map(|(leader, _)| leader);
                    drop(pg);
                    if let Some(leader) = told.filter(|leader| *leader != upstream) {
                        let (at, from) = (self.clock.elapsed(), node_at(upstream));
                        let what = format!(
                            "node{node} took WAL from node{from} after it settled under node{}",
                            node_at(leader)
                        );
                        self.history.violate(at, "L3", what);
                    }
                    if !appended {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                }
                Answer::Alive => {}
                _ => return Err(io::ErrorKind::InvalidData.into()),
            }
            let flushed = self.data.0.lock().wal.end().lsn;
            stream.send(&self.confirm(&mut told, flushed));
        }
    }

    /// The report that this standby has flushed up to `lsn`: its word for every
    /// write up to there, of which it has `told` this stream before.
    fn confirm(&self, told: &mut u64, lsn: u64) -> Flushed {
        let pg = self.data.0.lock();
        let news = pg.wal.writes_between(*told, lsn);
        self.history.gave_word(self.node, news);
        *told = lsn;
        Flushed(lsn)
    }

    /// Point a running standby at `upstream`, or at nothing.
    fn follow(&self, pg: &mut Postgres, upstream: Option<SocketAddr>) {
        pg.upstream = upstream;
        pg.said = pg.said.filter(|_| upstream.is_none());
        if let Some(server) = pg.server.as_mut() {
            server.streaming = None;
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

    /// Whether the server at `peer` knows of a damaged page; `None` if it did not
    /// say.
    async fn is_peer_damaged(&self, peer: SocketAddr) -> Option<bool> {
        match self.ask(peer, Ask::Damage, LEADER_PROBE).await? {
            Answer::Damaged(damaged) => Some(damaged),
            _ => None,
        }
    }

    /// Fast shutdown: sever the clients, then let every standby take the last
    /// record before the server goes.
    async fn shut_down(&self) {
        let last = {
            let mut pg = self.data.0.lock();
            let primary = pg.is_primary();
            let last = primary.then(|| pg.wal.shutdown_checkpoint(self.archiving));
            pg.end_sessions();
            if let Some(server) = pg.server.as_mut() {
                server.close_to_clients();
                server.housekeeper.abort();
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
        let server = {
            let mut pg = self.data.0.lock();
            let server = pg.server.take();
            pg.shut_down |= server.is_some();
            server
        };
        self.end(server).await;
    }

    /// Immediate shutdown: nothing is logged, and the next start recovers.
    async fn stop_where_it_stands(&self) {
        self.takes(30..150).await;
        let server = self.data.0.lock().server.take();
        self.end(server).await;
    }

    async fn end(&self, server: Option<Server>) {
        if let Some(server) = server {
            server.housekeeper.abort();
            for task in server.receiver.into_iter().chain([server.postmaster]) {
                // Awaited, or its port would outlive it into the next start.
                task.abort();
                drop(task.await);
            }
            let WalEnd { timeline, lsn } = self.data.0.lock().wal.end();
            self.log(format_args!("PostgreSQL stopped at {timeline}/{lsn:X}"));
        }
    }

    /// Start fenced, following nobody, or `on` with its upstream by a name that
    /// counts: a copy just rewound onto it, and any with a planted bug.
    async fn start_up(&self, on: bool) -> Result<()> {
        self.takes(200..600).await;
        self.disk.takes_writes().await?;
        if self.over.load(Ordering::Relaxed) {
            return Err(Error::Postgres("model: shutting down".to_string()));
        }
        let mut pg = self.data.0.lock();
        pg.readonly = true;
        // A copy has the histories of its source.
        pg.named_on = on.then_some(pg.newest_history);
        pg.upstream = pg.upstream.filter(|_| on);
        self.launch(&mut pg);
        let role = if pg.standby { "standby" } else { "primary" };
        drop(pg);
        self.log(format_args!("PostgreSQL started, a fenced {role}"));
        Ok(())
    }

    /// Whether a standby gets its sync name only once its WAL is shown to be
    /// on its leader's history.
    fn shows_history(&self) -> bool {
        self.sabotage != Some(Sabotage::FollowsUnshown)
    }

    /// Whether that name says for which timeline.
    fn names_timelines(&self) -> bool {
        self.shows_history() && self.sabotage != Some(Sabotage::OneNameForAllTimelines)
    }

    /// Copy what differs. It ends with the server it is copied from.
    async fn copy_from(&self, leader: SocketAddr, takes_ms: Range<u64>) -> Result<()> {
        const LOOK: Duration = Duration::from_secs(1);
        let mut left = Duration::from_millis(self.rng.lock().random_range(takes_ms));
        while left > LOOK {
            sleep(LOOK).await;
            left -= LOOK;
            if self.ask(leader, Ask::History, PEER_TIMEOUT).await.is_none() {
                return Err(Error::Postgres(
                    "model: the copy lost its source".to_string(),
                ));
            }
        }
        sleep(left).await;
        Ok(())
    }

    /// Clone the leader's directory beside this one, and follow it on that once
    /// it is whole. Deferred if that one was `deposed` before.
    ///
    /// A node that has only `diverged` rewinds a copy of its own instead, with
    /// its server down. What it has then is the same, and it takes as long,
    /// unless its file system shares blocks.
    async fn clone_beside(
        &self,
        leader: SocketAddr,
        diverged: bool,
        mut deposed: Deposal,
    ) -> Result<Followed> {
        let (diverged, streams) = {
            let mut pg = self.data.0.lock();
            // A copy of its own would keep the damaged page.
            let diverged = diverged && !pg.marked_damaged;
            let server = pg.server.as_ref();
            let streams = pg.standby
                && pg.upstream == Some(leader)
                && server.is_some_and(|server| server.streaming.is_some());
            if pg.standby && !streams {
                // What it confirms from here on the clone might not have.
                self.follow(&mut pg, None);
            }
            (diverged, streams)
        };
        let takes_ms = if diverged && self.shares_blocks {
            self.copy_ms / 100..self.copy_ms / 10
        } else {
            self.copy_ms / 5..self.copy_ms
        };
        if diverged {
            self.shut_down().await;
        }
        if self.sabotage == Some(Sabotage::ClonesADeposedLeader) {
            deposed = Deposal::never();
        }
        self.history.begins(self.node, Situation::CloneCutShort);
        if !streams {
            self.history.clones(self.node, Some(node_at(leader)));
        }
        let copied = tokio::select! {
            biased;
            copied = self.copy_whole(leader, diverged, takes_ms) => Some(copied),
            () = deposed.comes() => None,
        };
        self.history.clones(self.node, None);
        self.history.ends(self.node, Situation::CloneCutShort);
        let Some(copied) = copied else {
            self.log(format_args!("gave up a clone of node{}", node_at(leader)));
            self.history.reached(Situation::CloneGivenUp);
            return Ok(Followed::Deferred);
        };
        let (wal, newest_history) = copied?;
        self.shut_down().await;
        {
            let mut pg = self.data.0.lock();
            let theirs: BTreeSet<u64> = wal.writes().into_iter().collect();
            if pg.wal.writes().iter().any(|write| !theirs.contains(write)) {
                self.history.reached(Situation::WriteDiscarded);
            }
            let at = self.clock.elapsed();
            self.history
                .replaced(at, self.node, node_at(leader), &theirs);
            pg.wal = wal;
            pg.newest_history = newest_history;
            pg.redo = pg.wal.end().lsn;
            if !diverged {
                pg.bad_pages.clear();
                pg.marked_damaged = false;
            }
            pg.given_up = None;
            pg.crashed = false;
            pg.recovered_from = None;
            pg.standby = true;
            pg.upstream = Some(leader);
            pg.said = None;
            pg.sync_names = NO_STANDBY.to_string();
        }
        self.history.reached(Situation::Clone);
        self.log(format_args!("cloned node{}", node_at(leader)));
        self.start_up(!self.shows_history()).await?;
        Ok(Followed::Settled)
    }

    /// The leader's directory once it is copied, with all the WAL that came
    /// meanwhile. Refused if it is short of where that ended before, and if a
    /// page of it is damaged: `pg_basebackup` checks each and fails as it ends.
    /// A node that `diverged` takes only what differs, unchecked.
    ///
    /// A node that streams confirms commits until the copy is made. What came
    /// meanwhile is fetched after that.
    async fn copy_whole(
        &self,
        leader: SocketAddr,
        diverged: bool,
        takes_ms: Range<u64>,
    ) -> Result<(Wal, u32)> {
        let gone = || Error::Postgres("model: clone source gone".to_string());
        let had = self.ask(leader, Ask::History, LEADER_PROBE).await;
        let Some(Answer::History { end: had, .. }) = had else {
            return Err(gone());
        };
        self.copy_from(leader, takes_ms).await?;
        self.disk.takes_writes().await?;
        {
            let mut pg = self.data.0.lock();
            if pg.standby && !diverged {
                self.follow(&mut pg, None);
            }
        }
        let checked = !diverged;
        let directory = Ask::Directory { checked };
        match self.ask(leader, directory, PEER_TIMEOUT).await {
            Some(Answer::Damaged(_)) => {
                self.log(format_args!(
                    "cannot clone node{}: a page of it is damaged",
                    node_at(leader)
                ));
                Err(Error::Postgres(
                    "model: checksum error occurred".to_string(),
                ))
            }
            Some(Answer::Directory {
                wal,
                newest_history,
            }) if wal.end() >= had => Ok((wal, newest_history)),
            _ => Err(gone()),
        }
    }

    /// Go over to the history of `leader`, unless what that discards is refused:
    /// then follow nobody, for an operator.
    async fn leave_own_history(
        &self,
        leader: SocketAddr,
        Divergence { held, fork }: Divergence,
        terms: FollowTerms,
        deposed: Deposal,
    ) -> Result<Followed> {
        let end = if self.sabotage == Some(Sabotage::PaddingTakenForWal) {
            held.lsn
        } else {
            fork.lsn + self.data.0.lock().wal.bytes_past(fork.lsn)
        };
        let decided = rewind_divergence_decision(end, fork, terms.async_through);
        if let RewindDecision::Refuse { divergence_bytes } = decided {
            self.log(format_args!(
                "does not rewind: {divergence_bytes} bytes past {}/{:X} are more than the RPO",
                fork.timeline, fork.lsn
            ));
            if self.query(|pg| pg.standby).await? {
                self.query(|pg| self.follow(pg, None)).await?;
            } else {
                self.come_back_as_standby().await?;
            }
            return Err(Error::Postgres("model: rewind past the RPO".to_string()));
        }
        if self.sabotage == Some(Sabotage::RewindsInPlace) {
            self.rewind_onto(leader).await?;
            return Ok(Followed::Settled);
        }
        self.clone_beside(leader, true, deposed).await
    }

    /// Shut down, and start as a standby of nobody.
    async fn come_back_as_standby(&self) -> Result<()> {
        self.shut_down().await;
        {
            let mut pg = self.data.0.lock();
            pg.standby = true;
            pg.upstream = None;
        }
        self.start_up(false).await
    }

    /// What nothing allows ([`Sabotage::RewindsInPlace`]): stop, discard what the
    /// leader does not have, and come back following it.
    async fn rewind_onto(&self, leader: SocketAddr) -> Result<()> {
        let end = self.data.0.lock().wal.end().lsn;
        self.shut_down().await;
        let Some(Answer::Directory {
            wal,
            newest_history,
        }) = self
            .ask(leader, Ask::Directory { checked: false }, PEER_TIMEOUT)
            .await
        else {
            {
                let mut pg = self.data.0.lock();
                // A former primary comes back as it was.
                pg.upstream = pg.standby.then_some(leader);
            }
            self.start_up(!self.shows_history()).await?;
            return Err(Error::Postgres("model: rewind source gone".to_string()));
        };
        let fork = {
            let pg = self.data.0.lock();
            // What it wrote as it recovered goes. If the leader has more than it
            // recovered, that comes with the copy or the stream after it.
            let fork = pg.wal.fork_from(&wal);
            fork.map(|fork| fork.min(pg.wal_end()))
        };
        // Until the copy is whole, the directory holds less than the node did.
        let rewound = fork.map(|fork| {
            let mut pg = self.data.0.lock();
            let mut wal = std::mem::replace(&mut pg.wal, Wal::founding());
            if wal.writes_past(fork.lsn) {
                self.history.reached(Situation::WriteDiscarded);
            }
            wal.truncate(fork.lsn);
            pg.standby = true;
            pg.upstream = None;
            pg.said = None;
            pg.given_up = Some(fork);
            pg.crashed = false;
            pg.recovered_from = None;
            let (at, leader) = (self.clock.elapsed(), node_at(leader));
            let nothing = BTreeSet::new();
            self.history.replaced(at, self.node, leader, &nothing);
            wal
        });
        self.history.begins(self.node, Situation::CloneCutShort);
        let takes_ms = self.copy_ms / 5..self.copy_ms;
        let copied = match self.copy_from(leader, takes_ms).await {
            Ok(()) => self.disk.takes_writes().await,
            Err(gone) => Err(gone),
        };
        self.history.ends(self.node, Situation::CloneCutShort);
        copied?;
        {
            let mut pg = self.data.0.lock();
            if let Some(rewound) = rewound {
                pg.wal = rewound;
                pg.newest_history = newest_history;
                pg.given_up = None;
            }
            pg.standby = true;
            pg.upstream = Some(leader);
            pg.said = None;
            pg.sync_names = NO_STANDBY.to_string();
        }
        if let Some(fork) = fork {
            let discarded = end.saturating_sub(fork.lsn);
            self.log(format_args!(
                "rewound {discarded} bytes to {}/{:X}",
                fork.timeline, fork.lsn
            ));
        }
        self.start_up(fork.is_some() || !self.shows_history()).await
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
        } else if self.data.0.lock().exited {
            PostmasterState::Exited { code: Some(1) }
        } else {
            PostmasterState::NotRunning
        })
    }

    async fn start(&mut self) -> Result<()> {
        if self.has_postmaster() {
            return Ok(());
        }
        self.start_up(!self.shows_history()).await
    }

    /// Its standbys have replayed what they hold as they start, and no disk here
    /// loses WAL that their pages need.
    async fn has_yet_to_be_consistent(&self) -> bool {
        false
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
                    self.write_sync_list(pg, sync_standby_names);
                    pg.readonly |= !sync_standby_names.is_empty();
                    self.follow(pg, None);
                    pg.said = None;
                }
                pg.standby
            })
            .await?;
        if !standby {
            return Ok(());
        }
        self.history.begins(self.node, Situation::PromotionCutShort);
        self.takes(50..300).await;
        // Recovery ends once all of the WAL is replayed, and with a checkpoint.
        let replayed = timeout(PROMOTE_TIMEOUT, self.replays_the_rest()).await;
        self.disk.writes().await;
        self.history.ends(self.node, Situation::PromotionCutShort);
        let mut pg = self.data.0.lock();
        if pg.server.is_none() {
            return Err(not_running());
        }
        if replayed.is_err() {
            return Err(Error::Promotion("pg_ctl promote timed out".to_string()));
        }
        pg.redo = pg.wal.end().lsn;
        pg.newest_history += 1;
        let timeline = pg.newest_history;
        pg.wal.begin_timeline(timeline);
        pg.crashed = false;
        pg.recovered_from = None;
        pg.standby = false;
        pg.promotions += 1;
        drop(pg);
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

    async fn restart_in_recovery(&mut self) -> Result<()> {
        self.come_back_as_standby().await
    }

    /// What the supervisor's own functions decide, done to the model.
    async fn demote(
        &mut self,
        leader: SocketAddr,
        terms: FollowTerms,
        mut deposed: Deposal,
    ) -> Result<Followed> {
        if !self.has_postmaster() {
            {
                let mut pg = self.data.0.lock();
                // One that crashed as a primary follows nobody before it has
                // shown that it lost nothing.
                if !pg.crashed_as_primary() {
                    pg.standby = true;
                    pg.upstream = Some(leader);
                    pg.said = None;
                }
            }
            self.start_up(!self.shows_history()).await?;
            return Ok(Followed::Settled);
        }
        let short = self.given_up().await?.is_some();
        // One that is short follows without the name, and one name for all
        // timelines is the right one for any.
        let by_timeline = !short && self.names_timelines();
        let (standby, following, streaming, (crashed, recovered_from), ours) = self
            .query(|pg| {
                if self.shows_history() && pg.standby && pg.upstream != Some(leader) {
                    // Before the comparison, which holds only while nobody
                    // else adds to this standby's WAL.
                    self.follow(pg, None);
                }
                let streaming = pg.server.as_ref().and_then(|server| server.streaming);
                let named_on = pg.named_on.or_else(|| short.then_some(0));
                let following = named_on.filter(|_| pg.upstream == Some(leader));
                let crash = (pg.crashed, pg.recovered_from);
                (pg.standby, following, streaming, crash, pg.wal.history())
            })
            .await?;
        let streams = |on| streaming.is_some_and(|streaming| !by_timeline || streaming == on);
        if standby && following.is_some_and(streams) {
            if self.is_damaged().await?
                && deposed.or(self.is_peer_damaged(leader)).await == Some(Some(false))
            {
                return self.clone_beside(leader, false, deposed).await;
            }
            return Ok(Followed::Settled);
        }
        let history = deposed.or(self.ask(leader, Ask::History, LEADER_PROBE));
        let Some(Answer::History { left, end }) = history.await.flatten() else {
            return Ok(Followed::Deferred);
        };
        let theirs = WalHistory { left, end };
        let standing = if self.shows_history() {
            WalStanding::of_node(&ours, crashed, recovered_from, &theirs)
        } else {
            standing_by_numbers(&ours, &theirs, following.is_some())
        };
        if !standby {
            return match action_to_step_down(standing) {
                FormerPrimaryAction::Defer => Ok(Followed::Deferred),
                FormerPrimaryAction::Rewind(divergence) => {
                    self.leave_own_history(leader, divergence, terms, deposed)
                        .await
                }
                FormerPrimaryAction::Stop => {
                    self.stop_where_it_stands().await;
                    self.start_up(!self.shows_history()).await?;
                    Ok(Followed::Settled)
                }
            };
        }
        let action = match following {
            Some(on) if by_timeline => action_to_go_on(standing, on),
            Some(_) => action_to_go_on(standing, theirs.end.timeline),
            None => action_to_follow(standing),
        };
        match action {
            StandbyAction::NoOp => Ok(Followed::Settled),
            StandbyAction::Defer => Ok(Followed::Deferred),
            StandbyAction::Repoint(timeline) => {
                self.log(format_args!("re-points to node{}", node_at(leader)));
                self.query(|pg| {
                    pg.named_on = (!short).then_some(timeline);
                    pg.crashed &= short;
                    self.follow(pg, Some(leader));
                })
                .await?;
                Ok(Followed::Settled)
            }
            StandbyAction::Rewind(divergence) => {
                self.leave_own_history(leader, divergence, terms, deposed)
                    .await
            }
            StandbyAction::Reprovision => self.clone_beside(leader, false, deposed).await,
            StandbyAction::TurnBack => {
                let never = "model: no standby is headed for a timeline of its own";
                Err(Error::Postgres(never.to_string()))
            }
        }
    }

    async fn take_wal_only_from(&mut self, leader: SocketAddr) -> Result<()> {
        if self.sabotage == Some(Sabotage::SettlesWhileStreaming) {
            return Ok(());
        }
        let mut pg = self.data.0.lock();
        if pg.standby && pg.upstream.is_some_and(|upstream| upstream != leader) {
            self.follow(&mut pg, None);
        }
        drop(pg);
        Ok(())
    }

    async fn given_up(&self) -> Result<Option<WalEnd>> {
        let mut pg = self.data.0.lock();
        let end = pg.wal.end();
        let runs = pg.server.is_some();
        let recalls = self.sabotage != Some(Sabotage::ForgetsWhatItGaveUp);
        let short = |given_up: &WalEnd| recalls && (!runs || end < *given_up);
        pg.given_up = pg.given_up.filter(short);
        Ok(pg.given_up)
    }

    async fn settled_wal(&self, leader: SocketAddr) -> Result<SettledWal> {
        if let Some(end) = self.given_up().await? {
            let pg = self.data.0.lock();
            if pg.server.is_none() {
                // The directory is between two databases.
                return Ok(SettledWal::Gone(Some(end)));
            }
            let says = pg.upstream.is_none_or(|upstream| upstream == leader)
                && self.sabotage != Some(Sabotage::ShortServerUnheard);
            let holds = says.then(|| pg.wal_end());
            return Ok(SettledWal::having_given_up(end, holds));
        }
        if self.sabotage == Some(Sabotage::LiveNodeTakenForLost) {
            return self.query(|pg| SettledWal::Gone(Some(pg.wal.end()))).await;
        }
        if self.sabotage == Some(Sabotage::SettlesWhileStreaming) {
            return self
                .query(|pg| {
                    let end = pg.wal.end();
                    let said = pg.said.get_or_insert((leader, end));
                    if said.0 != leader {
                        *said = (leader, end);
                    }
                    SettledWal::Ends(said.1)
                })
                .await;
        }
        self.query(|pg| {
            let orphan = pg.standby && pg.server.as_ref().is_some_and(|s| s.streaming.is_none());
            if orphan && self.sabotage == Some(Sabotage::OrphansDoNotSettle) {
                return SettledWal::Attached;
            }
            let settled = if pg.standby {
                pg.upstream.is_none_or(|upstream| upstream == leader)
            } else {
                pg.sync_names == NO_STANDBY
            };
            if settled {
                let end = pg.wal_end();
                pg.said = Some((leader, end));
                SettledWal::Ends(end)
            } else {
                SettledWal::Attached
            }
        })
        .await
    }

    async fn wal_end(&self) -> Result<Option<WalEnd>> {
        if self.given_up().await?.is_some() {
            return Ok(None);
        }
        // A leader that believes it holds everything asks nobody for more.
        let everything = self.sabotage == Some(Sabotage::OpensWithoutAsking);
        self.query(|pg| {
            let end = pg.wal_end();
            Some(if everything && pg.standby {
                WalEnd {
                    timeline: u32::MAX,
                    ..end
                }
            } else {
                end
            })
        })
        .await
    }

    async fn set_readonly(&self, readonly: bool) -> Result<()> {
        // It is a file before it is in force, and so is the sync list.
        self.disk.writes().await;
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
            let committing = pg.server.as_ref().is_some_and(Server::is_committing);
            (!committing).then(|| pg.wal.end().lsn)
        })
        .await
    }

    async fn holds(&self) -> Option<Holds> {
        self.data.holds()
    }

    async fn is_damaged(&self) -> Result<bool> {
        if self.sabotage == Some(Sabotage::DamageIsKept) {
            return Ok(false);
        }
        self.query(|pg| {
            pg.marked_damaged = pg.knows_of_damage();
            pg.marked_damaged
        })
        .await
    }

    async fn sync_standbys_holding(&self, end: u64) -> Result<usize> {
        let level = self.sabotage == Some(Sabotage::StandbysTakenAsLevel);
        self.query(|pg| pg.sync_standbys_holding(if level { 0 } else { end }))
            .await
    }

    async fn get_replication_stats(&self) -> Result<Vec<ReplicationStat>> {
        self.query(|pg| {
            let sync = pg.sync_standbys();
            let listed = pg.sync_list().map_or_default(|(_, names)| names);
            let WalEnd { timeline, lsn: end } = pg.wal.end();
            let Some(server) = &mut pg.server else {
                return Vec::new();
            };
            server.sampled = self.clock.elapsed();
            server
                .standbys
                .iter()
                .filter(|(_, standby)| standby.counts_on(timeline))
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
        let everybody = names.replacen("FIRST 1 ", "FIRST 2 ", 1);
        let names = match self.sabotage {
            Some(Sabotage::CommitWaitsForEverybody) => everybody.as_str(),
            _ => names,
        };
        self.disk.writes().await;
        self.query(|pg| {
            if lands && pg.sync_names != names {
                self.log(format_args!("sync list becomes \"{names}\""));
                self.write_sync_list(pg, names);
                pg.said = pg.said.filter(|_| names == NO_STANDBY);
                self.acknowledge(pg);
            }
        })
        .await
    }

    async fn commits_wait_for(
        &self,
        names: &str,
        shown: Option<CommitsWait>,
    ) -> Result<Option<CommitsWait>> {
        let ask = || self.query(|pg| pg.server.as_ref().is_some_and(|s| s.commits_wait));
        let emptied = self.query(|pg| pg.sync_names.is_empty()).await?;
        if emptied && ask().await? {
            return Ok(None);
        }
        self.set_sync_standby_names(names).await?;
        let waits = ask().await? || self.sabotage == Some(Sabotage::ListTakenForItsEffect);
        self.query(|pg| {
            let started = pg.server.as_ref().map(|server| server.started);
            let server = format!("{started:?}");
            let shown = shown.filter(|shown| !emptied && shown.server == server);
            let alone_until = pg.wal.end().lsn;
            shown.or_else(|| {
                waits.then_some(CommitsWait {
                    server,
                    alone_until,
                })
            })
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
pub(super) struct FenceSession {
    pub pg: Pg,
    /// Whether the process shuts down.
    pub ending: watch::Receiver<bool>,
}

impl FenceSession {
    fn has_ended(&self) -> bool {
        self.pg.sabotage == Some(Sabotage::FenceEndsFirst) && *self.ending.borrow()
    }
}

impl PgFence for FenceSession {
    async fn probe(&self) -> Result<PgWriteState> {
        if self.has_ended() {
            return Err(not_running());
        }
        self.pg.probe_role_and_readonly().await
    }

    async fn close(&self) -> Result<()> {
        if self.pg.sabotage == Some(Sabotage::FenceClosesNothing) {
            return Ok(());
        }
        self.pg.history.reached(Situation::LapsedLeaseFenced);
        self.pg.set_readonly(true).await
    }

    async fn terminate_client_backends(&self) -> Result<String> {
        let ended = self.pg.query(Postgres::end_sessions).await?;
        if ended > 0 {
            self.pg.history.reached(Situation::OutcomeUnknown);
        }
        Ok(ended.to_string())
    }

    fn end_server_for_good(&self) -> bool {
        if self.has_ended() {
            return false;
        }
        self.pg.over.store(true, Ordering::Relaxed);
        let mut pg = self.pg.data.0.lock();
        let Some(server) = pg.server.take() else {
            return false;
        };
        server.abort();
        pg.exited = true;
        self.pg.history.reached(Situation::ServerKilled);
        self.pg.log("PostgreSQL killed by the fence");
        true
    }
}

impl DrainSession for Pg {
    fn write_state(&self) -> BoxFuture<'_, Result<PgWriteState>> {
        Box::pin(self.probe_role_and_readonly())
    }

    fn standby_trails(&self, node: NodeId) -> BoxFuture<'_, Result<Option<u64>>> {
        Box::pin(self.query(move |pg| {
            let WalEnd { timeline, lsn } = pg.wal.end();
            let standbys = pg.server.iter().flat_map(|s| s.standbys.values());
            let of_node = standbys.filter(|it| it.counts_on(timeline) && it.node == node);
            of_node.map(|it| lsn.saturating_sub(it.flushed)).min()
        }))
    }
}
