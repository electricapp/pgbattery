//! Every transaction of a run: what its client did and saw, and what its
//! server did with it. `judgement` holds them to their contracts.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use pgbattery_core::WalEnd;

use super::postgres::{Key, Refusal, Row};
use super::serializability::{Fate, Op};
use crate::governor::state_machine::NodeId;

/// The way a session reached its server, which decides what it is promised.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Via {
    /// Routed to the leader as the gateway routes: T1.
    Gateway,
    /// The internal port of the client's own node, to write: T1, if accepted.
    /// A gateway would hide a second primary.
    Internal,
    /// The internal port of a node in recovery, to read: T2.
    Standby,
}

pub(super) struct Attempt {
    pub node: NodeId,
    pub via: Via,
    pub session: u64,
    pub invoked: Duration,
    pub answered: Option<Duration>,
    pub fate: Fate,
    pub refusal: Option<Refusal>,
    pub ops: Vec<Op>,
    pub snapshot: Option<Snapshot>,
}

impl Attempt {
    /// The transactions whose writes it read.
    pub(super) fn read_from(&self) -> impl Iterator<Item = u64> {
        let rows = self.ops.iter().filter_map(Op::row);
        rows.flatten().map(|element| author(*element))
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Snapshot {
    /// Where its server's WAL ended.
    pub wal_end: WalEnd,
    /// Whether its server's log said async.
    pub by_async: bool,
}

/// The rows a commit record holds, as the transaction left them.
pub(super) type Contents = Arc<BTreeMap<Key, Row>>;

#[derive(Default)]
pub(super) struct Book {
    pub attempts: BTreeMap<u64, Attempt>,
    /// By transaction, for every one a server committed.
    pub contents: BTreeMap<u64, Contents>,
}

/// The `nth` element transaction `id` writes. No two writes share one.
pub(super) const fn element(id: u64, nth: u64) -> u64 {
    id * 8 + nth
}

const fn author(element: u64) -> u64 {
    element / 8
}

#[derive(Clone, Default)]
pub(super) struct Transcript(Arc<Mutex<Book>>);

impl Transcript {
    pub(super) fn read<T>(&self, read: impl FnOnce(&Book) -> T) -> T {
        read(&self.0.lock())
    }

    /// A client is about to begin transaction `id`.
    pub(super) fn invoke(&self, id: u64, node: NodeId, via: Via, session: u64, at: Duration) {
        let attempt = Attempt {
            node,
            via,
            session,
            invoked: at,
            answered: None,
            fate: Fate::Aborted,
            refusal: None,
            ops: Vec::new(),
            snapshot: None,
        };
        self.0.lock().attempts.insert(id, attempt);
    }

    fn update(&self, id: u64, change: impl FnOnce(&mut Attempt)) {
        self.0.lock().attempts.entry(id).and_modify(change);
    }

    pub(super) fn did(&self, id: u64, op: Op) {
        self.update(id, |attempt| attempt.ops.push(op));
    }

    /// Its `COMMIT` is on the way: from here on only an answer settles it.
    pub(super) fn committing(&self, id: u64) {
        self.update(id, |attempt| attempt.fate = Fate::Unknown);
    }

    /// The server rolled it back.
    pub(super) fn refused(&self, id: u64, refusal: Refusal) {
        self.update(id, |attempt| {
            attempt.fate = Fate::Aborted;
            attempt.refusal = Some(refusal);
        });
    }

    /// Its client was told that it committed.
    pub(super) fn committed(&self, id: u64, at: Duration) {
        self.update(id, |attempt| {
            attempt.fate = Fate::Committed;
            attempt.answered = Some(at);
        });
    }

    /// The server gave `id` its snapshot.
    pub(super) fn took_snapshot(&self, id: u64, snapshot: Snapshot) {
        self.update(id, |attempt| attempt.snapshot = Some(snapshot));
    }

    /// A server flushed the commit record of `id`.
    pub(super) fn wrote(&self, id: u64, rows: BTreeMap<Key, Row>) {
        self.0.lock().contents.insert(id, Arc::new(rows));
    }

    pub(super) fn contents(&self, id: u64) -> Contents {
        Arc::clone(&self.0.lock().contents[&id])
    }
}
