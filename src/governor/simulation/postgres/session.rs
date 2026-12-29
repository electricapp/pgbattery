//! Client backends: one per connection, each running its client's
//! transactions a statement at a time against the server's [`Mvcc`].

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::Arc;
use std::time::Duration;

use rand::RngExt as _;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, oneshot};
use tokio::time::sleep;

use super::transactions::{Change, Key, Mvcc, Refusal, Row, Updated};
use super::{Commit, DataDirectory, Pg, Postgres, Server};
use crate::governor::simulation::Sabotage;
use crate::governor::simulation::coverage::Situation;
use crate::governor::simulation::net::Stream;
use crate::governor::simulation::transcript::Snapshot;
use crate::governor::simulation::wal::{RECORD, Wal};

/// How often whoever waits for a standby's replay looks.
const REPLAY_LOOK: Duration = Duration::from_millis(5);

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum Statement {
    /// Open the transaction the clients call `id`.
    Begin {
        id: u64,
        /// REPEATABLE READ otherwise.
        serializable: bool,
        read_only: bool,
    },
    Read(Key),
    Append(Key, u64),
    Set(Key, u64),
    Commit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Reply {
    Began {
        in_recovery: bool,
    },
    Row(Row),
    Updated,
    Committed,
    /// The transaction is rolled back.
    Refused(Refusal),
}

/// What a running server keeps for its clients.
pub(crate) struct Clients {
    pub database: Mvcc,
    /// How often every client backend was terminated.
    evictions: u64,
    evicted: Arc<Notify>,
    /// A transaction ended, and freed its rows.
    ended: Arc<Notify>,
    /// Whether the server is shutting down.
    closed: bool,
    /// On a standby, how far it has replayed, and when it replays the rest.
    replayed: u64,
    unreplayed: VecDeque<(Duration, u64)>,
}

/// A backend's place in the server it runs on.
struct Backend {
    session: u64,
    transaction: u64,
    evictions: u64,
    evicted: Arc<Notify>,
    ended: Arc<Notify>,
}

impl Clients {
    pub(super) fn new(sabotage: Option<Sabotage>) -> Self {
        Self {
            database: Mvcc::new(sabotage),
            evictions: 0,
            evicted: Arc::default(),
            ended: Arc::default(),
            closed: false,
            replayed: 0,
            unreplayed: VecDeque::new(),
        }
    }
}

impl Server {
    /// `pg_terminate_backend` for every client: open transactions roll back,
    /// and commits waiting for a standby stop waiting, unanswered (A7).
    /// Returns how many commits that cut short.
    pub(super) fn evict_clients(&mut self) -> usize {
        self.clients.evictions += 1;
        self.clients.evicted.notify_waiters();
        self.waiting.drain(..).count()
    }

    /// Let nobody in from now on: the server shuts down.
    pub(super) const fn close_to_clients(&mut self) {
        self.clients.closed = true;
    }

    pub(super) const fn is_closed_to_clients(&self) -> bool {
        self.clients.closed
    }

    /// Whether a commit has its WAL record and has yet to show.
    pub(super) fn is_committing(&self) -> bool {
        self.clients.database.is_committing()
    }
}

impl DataDirectory {
    pub(in crate::governor::simulation) fn wal(&self) -> Wal {
        self.0.lock().wal.clone()
    }

    /// What a new transaction on the running server would read.
    pub(in crate::governor::simulation) fn rows(&self) -> BTreeMap<Key, Row> {
        let pg = self.0.lock();
        let server = pg.server.as_ref();
        server.map_or_default(|server| server.clients.database.latest())
    }
}

impl Pg {
    /// Show what a server that starts shows: all of its WAL on a primary (A8),
    /// and on a standby only up to where it is consistent (A13).
    pub(super) fn recover(&self, pg: &mut Postgres) {
        if !pg.standby {
            return self.replay_all(pg);
        }
        let end = pg.wal.end().lsn;
        let behind = self.rng.lock().random_range(0..2_000);
        self.replay_to(pg, end.saturating_sub(behind));
        if let Some(server) = pg.server.as_mut() {
            self.replay_later(server, end);
        }
    }

    /// Show every commit in the WAL, as the end of recovery does.
    pub(super) fn replay_all(&self, pg: &mut Postgres) {
        self.replay_to(pg, pg.wal.end().lsn);
        if let Some(server) = pg.server.as_mut() {
            server.clients.unreplayed.clear();
        }
    }

    /// Replay WAL up to `lsn` some time from now (A10).
    pub(super) fn replay_later(&self, server: &mut Server, lsn: u64) {
        let slow = self.rng.lock().random_bool(0.05);
        let longest = if slow { 1_000 } else { 30 };
        let lag = self.rng.lock().random_range(0..longest);
        let due = self.clock.elapsed() + Duration::from_millis(lag);
        server.clients.unreplayed.push_back((due, lsn));
    }

    /// Show what a standby has replayed by now.
    fn replay_due(&self, pg: &mut Postgres) {
        if pg.queried && self.sabotage == Some(Sabotage::QueriesHoldReplay) {
            return;
        }
        let now = self.clock.elapsed();
        while let Some(server) = pg.server.as_mut()
            && let Some((_, lsn)) = server
                .clients
                .unreplayed
                .pop_front_if(|(due, _)| *due <= now)
        {
            if pg.queried {
                self.history.reached(Situation::QueryCancelled);
            }
            self.replay_to(pg, lsn);
        }
    }

    /// Returns once this standby has replayed all it holds, or its server is
    /// gone. A promotion ends then, and a new walreceiver starts (A12, A14).
    pub(super) async fn replays_the_rest(&self) {
        loop {
            {
                let mut pg = self.data.0.lock();
                self.replay_due(&mut pg);
                let server = pg.server.as_ref();
                if server.is_none_or(|server| server.clients.unreplayed.is_empty()) {
                    return;
                }
            }
            sleep(REPLAY_LOOK).await;
        }
    }

    fn replay_to(&self, pg: &mut Postgres, lsn: u64) {
        let Some(server) = pg.server.as_mut() else {
            return;
        };
        let clients = &mut server.clients;
        let rest = pg.wal.after(clients.replayed).unwrap_or_default();
        for record in rest.iter().take_while(|record| record.end <= lsn) {
            clients.replayed = record.end;
            if let Some(write) = record.write {
                let writes = self.transcript.contents(write);
                let torn = self.sabotage == Some(Sabotage::ReplayTearsTransactions);
                let shown = if torn { 1 } else { writes.len() };
                clients.database.replay(writes.iter().take(shown));
            }
        }
    }

    /// Run a client's statements until it goes, or its server ends it.
    pub(super) async fn serve_client(&self, session: u64, mut stream: Stream) -> io::Result<()> {
        let mut backend = {
            let pg = self.data.0.lock();
            let clients = pg.server.as_ref().map(|server| &server.clients);
            let Some(clients) = clients.filter(|clients| !clients.closed) else {
                return Ok(());
            };
            Backend {
                session,
                transaction: 0,
                evictions: clients.evictions,
                evicted: Arc::clone(&clients.evicted),
                ended: Arc::clone(&clients.ended),
            }
        };
        let served = self.run_statements(&mut backend, &mut stream).await;
        if let Some(server) = self.data.0.lock().server.as_mut() {
            server.clients.database.abort(session);
            server.clients.ended.notify_waiters();
        }
        served
    }

    async fn run_statements(&self, backend: &mut Backend, stream: &mut Stream) -> io::Result<()> {
        loop {
            let statement = tokio::select! {
                biased;
                () = self.eviction(backend) => return Ok(()),
                statement = stream.recv() => statement?,
            };
            self.takes(1..4).await;
            let Some(reply) = self.execute(backend, statement).await else {
                return Ok(());
            };
            stream.send(&reply);
        }
    }

    /// Resolves once `backend` has been terminated.
    async fn eviction(&self, backend: &Backend) {
        loop {
            let evicted = backend.evicted.notified();
            if self.on_server(backend, |_| ()).is_none() {
                return;
            }
            evicted.await;
        }
    }

    /// Run `act` on the server unless `backend` has been terminated.
    fn on_server<T>(&self, backend: &Backend, act: impl FnOnce(&mut Postgres) -> T) -> Option<T> {
        let mut pg = self.data.0.lock();
        let clients = &pg.server.as_ref()?.clients;
        (clients.evictions == backend.evictions).then(|| act(&mut pg))
    }

    /// `None` when the backend was terminated and has nobody to answer.
    async fn execute(&self, backend: &mut Backend, statement: Statement) -> Option<Reply> {
        let from_a_bad_page = self.on_server(backend, |pg| {
            let reply = self.on_a_bad_page(pg, statement)?;
            if matches!(reply, Reply::Refused(_)) {
                let server = pg.server.as_mut().unwrap();
                server.met_damage = true;
                server.clients.database.abort(backend.session);
                server.clients.ended.notify_waiters();
            }
            Some(reply)
        })?;
        if from_a_bad_page.is_some() {
            return from_a_bad_page;
        }
        match statement {
            Statement::Begin {
                id,
                serializable,
                read_only,
            } => {
                backend.transaction = id;
                self.on_server(backend, |pg| {
                    Self::begin(pg, backend.session, serializable, read_only)
                })
            }
            Statement::Read(key) => self.on_server(backend, |pg| {
                self.replay_due(pg);
                self.take_snapshot(pg, backend);
                let clients = &mut pg.server.as_mut().unwrap().clients;
                Reply::Row(clients.database.read(backend.session, key))
            }),
            Statement::Append(key, element) => {
                self.update(backend, key, Change::Append(element)).await
            }
            Statement::Set(key, element) => self.update(backend, key, Change::Set(element)).await,
            Statement::Commit => self.commit(backend).await,
        }
    }

    /// A9 and A11.
    fn begin(pg: &mut Postgres, session: u64, serializable: bool, read_only: bool) -> Reply {
        let in_recovery = pg.standby;
        if serializable && in_recovery {
            return Reply::Refused(Refusal::SerializableOnStandby);
        }
        let read_only = read_only || in_recovery || pg.readonly;
        let clients = &mut pg.server.as_mut().unwrap().clients;
        clients.database.begin(session, serializable, read_only);
        Reply::Began { in_recovery }
    }

    /// Note when `backend`'s transaction takes its snapshot, if it is now.
    fn take_snapshot(&self, pg: &Postgres, backend: &Backend) {
        let database = &pg.server.as_ref().unwrap().clients.database;
        if !database.has_snapshot(backend.session) {
            let snapshot = Snapshot {
                wal_end: pg.wal.end(),
                by_async: self.by_async(),
            };
            self.transcript.took_snapshot(backend.transaction, snapshot);
        }
    }

    async fn update(&self, backend: &Backend, key: Key, change: Change) -> Option<Reply> {
        loop {
            let freed = backend.ended.notified();
            let updated = self.on_server(backend, |pg| {
                self.take_snapshot(pg, backend);
                let clients = &mut pg.server.as_mut().unwrap().clients;
                let updated = clients.database.update(backend.session, key, change);
                if updated.is_err() {
                    clients.database.abort(backend.session);
                    clients.ended.notify_waiters();
                }
                updated
            })?;
            match updated {
                Ok(Updated::Done) => return Some(Reply::Updated),
                Err(refusal) => return Some(Reply::Refused(refusal)),
                Ok(Updated::Waits) => tokio::select! {
                    biased;
                    () = self.eviction(backend) => return None,
                    () = freed => {}
                },
            }
        }
    }

    /// A5, whose wait is the only part a termination can cut short.
    async fn commit(&self, backend: &Backend) -> Option<Reply> {
        let session = backend.session;
        self.disk.writes().await;
        if !self.on_server(backend, |pg| self.has_room(pg))? {
            return None;
        }
        let acknowledged = self.on_server(backend, |pg| {
            let clients = &mut pg.server.as_mut().unwrap().clients;
            let writes = clients.database.prepare(session)?;
            if writes.is_empty() {
                clients.database.finish(session);
                return Ok(None);
            }
            self.transcript.wrote(backend.transaction, writes);
            Ok(Some(self.commit_record(pg, backend.transaction)))
        })?;
        let answered = match acknowledged {
            Err(refusal) => {
                backend.ended.notify_waiters();
                return Some(Reply::Refused(refusal));
            }
            Ok(None) => return Some(Reply::Committed),
            Ok(Some(acknowledged)) => acknowledged.await.is_ok(),
        };
        // Each backend released wakes in its own time (A6).
        self.takes(0..3).await;
        if let Some(server) = self.data.0.lock().server.as_mut() {
            server.clients.database.finish(session);
        }
        backend.ended.notify_waiters();
        answered.then_some(Reply::Committed)
    }

    /// Flush the commit record of `write`. The receiver hears once the standbys
    /// that have to hold it do, and errs when the wait is cut short.
    fn commit_record(&self, pg: &mut Postgres, write: u64) -> oneshot::Receiver<()> {
        // Of any size, so two histories do not line up by accident.
        let size = RECORD << self.rng.lock().random_range(0..6);
        let end = pg.wal.commit(write, size);
        let (committed, acknowledged) = oneshot::channel();
        let server = pg.server.as_mut().unwrap();
        server.waiting.push(Commit {
            write,
            end,
            committed,
        });
        server.wal_moved.notify_waiters();
        self.acknowledge(pg);
        acknowledged
    }
}
