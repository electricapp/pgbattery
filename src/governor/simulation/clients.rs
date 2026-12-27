//! The clients: each runs one small transaction after another over a session
//! with a server, and writes down what it did and saw.
//!
//! Each session draws how it reaches a server ([`Via`]). Half go where the
//! gateway on their node would send them. The others go straight to their own
//! node's server, to write if it is a primary, or to read while it is a standby.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rand::RngExt as _;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};

use super::net::{Stream, pg_addr};
use super::postgres::{Ask, Key, Pg, Refusal, Reply, Statement};
use super::serializability::Op;
use super::transcript::{Via, element};
use super::{STEP, Sabotage};
use crate::gateway::handlers::{backend_stale, route};
use crate::governor::raft::FenceState;
use crate::governor::{LEASE_CHECK_INTERVAL, SharedLeaseState};

/// Rows in use at once: few, so that transactions meet on them.
const LIVE_ROWS: u64 = 8;
/// Transactions after which the oldest gives way to a new one, which bounds
/// how long a list grows.
const TRANSACTIONS_PER_ROW: u64 = 12;

/// What the gateway on a node decides from, held as it holds them.
#[derive(Clone)]
pub(super) struct Routing {
    pub leader: watch::Receiver<Option<SocketAddr>>,
    pub fence: watch::Receiver<FenceState>,
    pub lease: SharedLeaseState,
    /// Whether the process shuts down, and its gateway with it.
    pub ending: watch::Receiver<bool>,
}

impl Routing {
    /// Where a new session goes, `None` while the gateway holds it.
    fn target(&self) -> Option<SocketAddr> {
        let fence = *self.fence.borrow();
        let holds = fence.fenced || *self.ending.borrow();
        route(&fence, *self.leader.borrow()).filter(|_| !holds)
    }

    /// Whether the gateway refuses to forward another message to `backend`:
    /// `ConnectionHandler::process_client_data`.
    fn refuses(&self, backend: SocketAddr) -> bool {
        *self.ending.borrow()
            || backend_stale(&self.fence.borrow(), *self.leader.borrow(), Some(backend))
    }

    /// Whether the leader's lease is shown to hold. The gateway keeps back a
    /// message until it is, and withholds an answer that comes when it is not:
    /// `lease_gate`.
    fn relays(&self) -> bool {
        !*self.ending.borrow() && self.lease.read().relays()
    }

    /// Whether it ends a transaction still waiting for `backend`'s answer:
    /// `wait_for_fence_if_needed` and `follow_route`.
    fn severs(&self, backend: SocketAddr) -> bool {
        self.fence.borrow().fenced
            || *self.ending.borrow()
            || self.target().is_some_and(|target| target != backend)
    }
}

pub(super) struct Client {
    /// The node it runs on.
    pub host: Pg,
    pub routing: Routing,
    /// The next transaction, unique across the cluster.
    pub transactions: Arc<AtomicU64>,
    /// The longest it waits between two of them.
    pub pause_ms: u64,
}

struct Session {
    stream: Stream,
    via: Via,
    backend: SocketAddr,
    /// Its first transaction names it.
    name: Option<u64>,
    /// How long its client waits for an answer.
    patience: Duration,
}

/// How a transaction ended, short of being committed.
enum End {
    /// Rolled back: the session goes on.
    Refused(Refusal),
    /// The session is over.
    Lost,
    /// The server is a standby and a primary was wanted, or the reverse.
    WrongRole,
}

impl Client {
    pub(super) async fn run(self) {
        let mut session = None;
        loop {
            self.host.takes(self.pause_ms / 8..self.pause_ms).await;
            let refused = |open: &Session| {
                let gateway = self.gateway(open);
                gateway.is_some_and(|it| it.refuses(open.backend))
            };
            if session.as_ref().is_none_or(refused) {
                session = self.connect().await;
            }
            let Some(open) = &mut session else { continue };
            match self.transact(open).await {
                Ok(()) | Err(End::Refused(_)) => {}
                Err(End::Lost) => session = None,
                Err(End::WrongRole) => {
                    session = None;
                    self.host.takes(100..400).await;
                }
            }
        }
    }

    /// The gateway `session` goes through, if one does and it checks.
    fn gateway(&self, session: &Session) -> Option<&Routing> {
        let checks = self.host.sabotage != Some(Sabotage::RouteIsNeverChecked);
        (session.via == Via::Gateway && checks).then_some(&self.routing)
    }

    async fn connect(&self) -> Option<Session> {
        let (via, patience) = {
            let mut rng = self.host.rng.lock();
            let ways = [Via::Gateway, Via::Gateway, Via::Internal, Via::Standby];
            // The impatient give up on commits that would have been answered.
            let patience = [200, 2_000, 10_000];
            (
                ways[rng.random_range(0..ways.len())],
                Duration::from_millis(patience[rng.random_range(0..patience.len())]),
            )
        };
        let backend = match via {
            Via::Gateway => self.target()?,
            Via::Internal | Via::Standby => pg_addr(self.host.node),
        };
        let connect = self
            .host
            .net
            .connect(self.host.clock, self.host.node, backend);
        let stream = timeout(patience, connect).await.ok()?.ok()?;
        stream.send(&Ask::Session);
        Some(Session {
            stream,
            via,
            backend,
            name: None,
            patience,
        })
    }

    fn target(&self) -> Option<SocketAddr> {
        if self.host.sabotage == Some(Sabotage::RouteIsNeverChecked) {
            return *self.routing.leader.borrow();
        }
        self.routing.target()
    }

    /// Run one transaction and record how it ended.
    async fn transact(&self, session: &mut Session) -> Result<(), End> {
        let id = self.transactions.fetch_add(1, Ordering::Relaxed);
        let plan = self.plan(id, session.via);
        let name = *session.name.get_or_insert(id);
        let Pg {
            node,
            clock,
            transcript,
            ..
        } = &self.host;
        transcript.invoke(id, *node, session.via, name, clock.elapsed());
        let ended = self.attempt(session, id, &plan).await;
        match ended {
            Ok(()) => transcript.committed(id, clock.elapsed()),
            Err(End::Refused(refusal)) => transcript.refused(id, refusal),
            Err(End::Lost | End::WrongRole) => {}
        }
        ended
    }

    async fn attempt(&self, session: &mut Session, id: u64, plan: &[Statement]) -> Result<(), End> {
        let wants_standby = session.via == Via::Standby;
        let begin = Statement::Begin {
            id,
            serializable: !wants_standby,
            read_only: plan.iter().all(|step| matches!(step, Statement::Read(_))),
        };
        // A standby where a primary is wanted refuses `begin`; the other way
        // round it is the client's to check, as `target_session_attrs` does.
        let is_standby = match self.ask(session, id, begin).await {
            Ok(reply) => matches!(reply, Reply::Began { in_recovery: true }),
            Err(End::Refused(Refusal::SerializableOnStandby)) => true,
            Err(other) => return Err(other),
        };
        if is_standby != wants_standby {
            return Err(End::WrongRole);
        }
        for statement in plan {
            let write = match *statement {
                Statement::Append(key, element) => Some(Op::Append(key, element)),
                Statement::Set(key, element) => Some(Op::Set(key, element)),
                _ => None,
            };
            if let Some(write) = write {
                self.host.transcript.did(id, write);
            }
            let reply = self.ask(session, id, *statement).await?;
            if let (Statement::Read(key), Reply::Row(row)) = (statement, reply) {
                self.host.transcript.did(id, Op::Read(*key, row));
            }
        }
        self.ask(session, id, Statement::Commit).await.map(drop)
    }

    /// Send one statement and wait for its answer.
    async fn ask(
        &self,
        session: &mut Session,
        id: u64,
        statement: Statement,
    ) -> Result<Reply, End> {
        let gateway = self.gateway(session);
        let backend = session.backend;
        let relays = || gateway.is_none_or(Routing::relays);
        let severs = || gateway.is_some_and(|it| it.severs(backend));
        while !relays() {
            if severs() {
                return Err(End::Lost);
            }
            sleep(LEASE_CHECK_INTERVAL).await;
        }
        if gateway.is_some_and(|it| it.refuses(backend)) {
            return Err(End::Lost);
        }
        if matches!(statement, Statement::Commit) {
            self.host.transcript.committing(id);
        }
        session.stream.send(&statement);
        let answer = async {
            loop {
                tokio::select! {
                    biased;
                    reply = session.stream.recv::<Reply>() => {
                        return reply.ok().filter(|_| relays());
                    }
                    () = sleep(STEP), if gateway.is_some() => {
                        if severs() {
                            return None;
                        }
                    }
                }
            }
        };
        match timeout(session.patience, answer).await {
            Ok(Some(Reply::Refused(refusal))) => Err(End::Refused(refusal)),
            Ok(Some(reply)) => Ok(reply),
            Ok(None) | Err(_) => Err(End::Lost),
        }
    }

    /// One to four steps over the rows in use, and some reads of older ones:
    /// lists read and appended to, registers read and then overwritten.
    fn plan(&self, id: u64, via: Via) -> Vec<Statement> {
        let mut rng = self.host.rng.lock();
        let reads_only = match via {
            Via::Gateway => rng.random_bool(0.3),
            Via::Internal => false,
            Via::Standby => true,
        };
        let oldest = id / TRANSACTIONS_PER_ROW;
        let mut plan = Vec::new();
        for nth in 0..rng.random_range(1..=4) {
            let write = !reads_only && rng.random_bool(0.5);
            let row = if !write && rng.random_bool(0.25) {
                // Written before a failover, perhaps: it should all be there.
                oldest.saturating_sub(rng.random_range(1..=4 * LIVE_ROWS))
            } else {
                oldest + rng.random_range(0..LIVE_ROWS)
            };
            if row.is_multiple_of(4) {
                let key = Key::Register(row);
                let is_this = |step: &Statement| matches!(step, Statement::Read(k) if *k == key);
                let fresh = !plan.iter().any(is_this);
                plan.push(Statement::Read(key));
                if write && fresh {
                    plan.push(Statement::Set(key, element(id, nth)));
                }
            } else if write {
                plan.push(Statement::Append(Key::List(row), element(id, nth)));
            } else {
                plan.push(Statement::Read(Key::List(row)));
            }
        }
        let only_reads = plan.iter().all(|step| matches!(step, Statement::Read(_)));
        if via == Via::Internal && only_reads {
            let list = Key::List(oldest / 4 * 4 + 5);
            plan.push(Statement::Append(list, element(id, 7)));
        }
        plan
    }
}
