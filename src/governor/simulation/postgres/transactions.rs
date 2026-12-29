//! What the model's transactions see, and which of them may commit.
//!
//! Everything about transactions the serializability checks rest on is assumed
//! here and nowhere else. "Docs" is the `PostgreSQL` 18 manual; files are in
//! its source tree.
//!
//! - **A1** The first statement takes the snapshot, not `BEGIN`; under
//!   REPEATABLE READ and SERIALIZABLE it serves the whole transaction, which
//!   also sees its own writes. Docs 13.2.2.
//! - **A2** The second writer of a row waits for the first. It fails with 40001
//!   if the first commits, or had since the second's snapshot, and with 40P01 if
//!   the wait closes a cycle. Docs 13.2.2, 13.3.4.
//! - **A3** SERIALIZABLE is that plus an abort (40001) wherever three concurrent
//!   transactions form T1 -rw-> T2 -rw-> T3 with T3 first to commit; when T1
//!   wrote nothing, only if T3 did before T1's snapshot.
//!   `predicate.c`, `OnConflict_CheckForSerializationFailure`.
//!   The model aborts the last of the three to commit. `PostgreSQL` may abort
//!   sooner, and more: its read locks grow to pages and tables. So the model
//!   commits every history `PostgreSQL` can.
//! - **A4** SERIALIZABLE promises *some* serial order, not that of real time.
//!   Docs 13.2.3. Real time holds on one server because of A5, which no manual
//!   page promises.
//! - **A5** `COMMIT` runs A3's check, flushes its WAL record, waits for the
//!   standbys, shows its writes to new snapshots, releases its row locks, and
//!   answers, in that order. `xact.c`, `CommitTransaction`.
//! - **A6** Commits one standby reply releases become visible in any order, so a
//!   primary may show them in another order than its WAL, and a standby replays
//!   its WAL. `syncrep.c`, `SyncRepWakeQueue`: each backend goes on by itself.
//! - **A7** A backend terminated while it waits for a standby shows its writes
//!   and answers nothing. `syncrep.c`, `SyncRepWaitForLSN`.
//! - **A8** A server that starts shows every commit in its WAL, whether or not a
//!   standby has it. Docs 26.2.8.4.
//! - **A9** A hot standby refuses SERIALIZABLE and every write, and shows whole
//!   transactions up to its replay position. Docs 26.4.1, 26.4.5.
//! - **A10** A standby replays after it reports the flush, so an acknowledged
//!   commit may not show there yet (`synchronous_commit = on`), and one that
//!   waits for another standby may show there already. Docs 19.5.1.
//! - **A11** `default_transaction_read_only` is read at `BEGIN`: a transaction
//!   open when it is set may still write. Docs 19.11.1.
//! - **A12** Sessions open on a standby live through its promotion, which
//!   replays the rest of its WAL first. Docs 26.4.
//! - **A13** A standby that starts lets sessions in once it is consistent, which
//!   may be before the end of the WAL it holds. Docs 26.4.1, 26.4.3.
//! - **A14** A standby starts a walreceiver only once it has replayed all it
//!   holds. A query in the way of that is cancelled at once, as the managed
//!   `max_standby_streaming_delay` and `max_standby_archive_delay` say.
//!   `xlogrecovery.c`, `WaitForWALToBecomeAvailable`; docs 26.4.2.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::governor::simulation::Sabotage;

/// One row of the clients' tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub(crate) enum Key {
    /// Overwritten, by clients that read it first.
    Register(u64),
    /// Appended to, so each value holds every one before it.
    List(u64),
}

/// A row's value: the elements of a list, or the one of a register. Empty for
/// a row nobody has written.
pub(crate) type Row = Vec<u64>;

/// The error a statement failed with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Refusal {
    /// 40001.
    Serialization,
    /// 40P01.
    Deadlock,
    /// 25006.
    ReadOnly,
    /// 0A000.
    SerializableOnStandby,
    /// XX001: the row's page fails its checksum.
    DataCorrupted,
}

/// What `UPDATE` does to a row.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Change {
    Append(u64),
    Set(u64),
}

pub(crate) enum Updated {
    Done,
    /// Another transaction holds the row: ask again once one has ended.
    Waits,
}

/// Moments are counted, not timed: one server's events are in one order.
type Moment = u64;

#[derive(Default)]
struct Transaction {
    serializable: bool,
    read_only: bool,
    snapshot: Option<Moment>,
    reads: BTreeSet<Key>,
    writes: BTreeMap<Key, Row>,
    waits_for: Option<u64>,
    /// When it passed A3's check: from here on it will commit.
    prepared: Option<Moment>,
    /// When its writes became visible.
    committed: Option<Moment>,
    /// The first moment a transaction it has an rw-conflict out to prepared.
    first_out: Option<Moment>,
}

impl Transaction {
    /// `self -rw-> writer`: concurrent, and `self` read what `writer` replaced.
    fn misses(&self, writer: &Self) -> bool {
        let (Some(seen), Some(began)) = (self.snapshot, writer.snapshot) else {
            return false;
        };
        !std::ptr::eq(self, writer)
            && writer.committed.is_none_or(|at| at > seen)
            && self.committed.is_none_or(|at| at > began)
            && self.reads.iter().any(|key| writer.writes.contains_key(key))
    }

    fn may_commit_after(&self, moment: Moment) -> bool {
        self.committed.is_none_or(|at| at > moment)
    }

    /// A3, for `self -rw-> pivot -rw-> ` one that prepared at `out`.
    fn endangers(&self, pivot: &Self, out: Option<Moment>) -> bool {
        out.is_some_and(|out| {
            self.misses(pivot)
                && pivot.may_commit_after(out)
                && self.may_commit_after(out)
                && (!self.writes.is_empty() || self.snapshot > Some(out))
        })
    }
}

struct Version {
    row: Row,
    since: Moment,
}

/// The committed rows of one running server, and its open transactions.
#[derive(Default)]
pub(crate) struct Mvcc {
    now: Moment,
    /// Every version of each row, oldest first.
    rows: BTreeMap<Key, Vec<Version>>,
    /// By session.
    open: BTreeMap<u64, Transaction>,
    /// Committed, and concurrent with one still open.
    ended: Vec<Transaction>,
    sabotage: Option<Sabotage>,
}

impl Mvcc {
    pub(super) fn new(sabotage: Option<Sabotage>) -> Self {
        Self {
            sabotage,
            ..Self::default()
        }
    }

    fn tick(&mut self) -> Moment {
        self.now += 1;
        self.now
    }

    pub(super) fn begin(&mut self, session: u64, serializable: bool, read_only: bool) {
        let transaction = Transaction {
            serializable,
            read_only,
            ..Transaction::default()
        };
        self.open.insert(session, transaction);
    }

    /// Whether `session` has taken its snapshot.
    pub(super) fn has_snapshot(&self, session: u64) -> bool {
        self.open[&session].snapshot.is_some()
    }

    fn open(&mut self, session: u64) -> &mut Transaction {
        self.open.get_mut(&session).unwrap()
    }

    fn snapshot(&mut self, session: u64) -> Moment {
        let now = self.tick();
        *self.open(session).snapshot.get_or_insert(now)
    }

    pub(super) fn read(&mut self, session: u64, key: Key) -> Row {
        let seen = self.snapshot(session);
        let me = self.open(session);
        if me.serializable {
            me.reads.insert(key);
        }
        let own = me.writes.get(&key).cloned();
        own.unwrap_or_else(|| self.visible(key, seen))
    }

    fn visible(&self, key: Key, seen: Moment) -> Row {
        let versions = self.rows.get(&key).map_or_default(Vec::as_slice);
        let visible = versions.partition_point(|version| version.since <= seen);
        let newest = visible.checked_sub(1).map(|index| &versions[index]);
        newest.map_or_default(|version| version.row.clone())
    }

    pub(super) fn update(
        &mut self,
        session: u64,
        key: Key,
        change: Change,
    ) -> Result<Updated, Refusal> {
        if self.open[&session].read_only {
            return Err(Refusal::ReadOnly);
        }
        let seen = self.snapshot(session);
        let mine = self.open[&session].writes.contains_key(&key);
        if !mine && self.sabotage != Some(Sabotage::LastUpdaterWins) {
            if let Some(holder) = self.holder(session, key) {
                if self.waits_on(holder, session) {
                    return Err(Refusal::Deadlock);
                }
                self.open(session).waits_for = Some(holder);
                return Ok(Updated::Waits);
            }
            let newest = self.rows.get(&key).and_then(|versions| versions.last());
            if newest.is_some_and(|version| version.since > seen) {
                return Err(Refusal::Serialization);
            }
        }
        let committed = self.visible(key, seen);
        let me = self.open(session);
        me.waits_for = None;
        let row = me.writes.entry(key).or_insert(committed);
        match change {
            Change::Append(element) => row.push(element),
            Change::Set(element) => *row = vec![element],
        }
        Ok(Updated::Done)
    }

    fn holder(&self, session: u64, key: Key) -> Option<u64> {
        let mut others = self.open.iter().filter(|(id, _)| **id != session);
        let holder = others.find(|(_, other)| other.writes.contains_key(&key));
        holder.map(|(id, _)| *id)
    }

    /// Whether `waiter` waits for `session`, through however many others.
    fn waits_on(&self, waiter: u64, session: u64) -> bool {
        let next = |id: &u64| self.open.get(id).and_then(|waiting| waiting.waits_for);
        std::iter::successors(Some(waiter), next).any(|id| id == session)
    }

    /// The part of `COMMIT` before the WAL record: A3's check. Returns what
    /// the record holds. A transaction refused is over.
    pub(super) fn prepare(&mut self, session: u64) -> Result<BTreeMap<Key, Row>, Refusal> {
        let now = self.tick();
        let mut me = self.open.remove(&session).unwrap();
        me.prepared = Some(now);
        if me.serializable && self.sabotage != Some(Sabotage::ReadsTakeNoLocks) {
            self.check_conflicts(&mut me, now)?;
        }
        let writes = me.writes.clone();
        self.open.insert(session, me);
        Ok(writes)
    }

    /// A3, for each part `me`, the last of the three to prepare, may have.
    fn check_conflicts(&mut self, me: &mut Transaction, now: Moment) -> Result<(), Refusal> {
        let will_commit = |other: &&Transaction| other.prepared.is_some() && other.serializable;
        let others: Vec<&Transaction> = self
            .open
            .values()
            .chain(&self.ended)
            .filter(will_commit)
            .collect();
        let missed = others.iter().filter(|other| me.misses(other));
        me.first_out = missed.filter_map(|other| other.prepared).min();
        // A conflict out to `me` counts from now, unless there was one before.
        let out = |other: &Transaction| {
            let to_me = other.misses(me).then_some(now);
            other.first_out.or(to_me)
        };
        let as_first_of_three = |pivot: &&Transaction| me.endangers(pivot, out(pivot));
        let as_pivot = |first: &&Transaction| first.endangers(me, me.first_out);
        let as_last = |pivot: &&Transaction| {
            let endangers = |first: &&Transaction| first.endangers(pivot, out(pivot));
            pivot.misses(me) && others.iter().any(endangers)
        };
        if others
            .iter()
            .any(|other| as_first_of_three(other) || as_pivot(other) || as_last(other))
        {
            return Err(Refusal::Serialization);
        }
        for other in self.open.values_mut().chain(&mut self.ended) {
            if other.prepared.is_some() && other.misses(me) {
                other.first_out.get_or_insert(now);
            }
        }
        Ok(())
    }

    /// The part of `COMMIT` after the wait: show the writes, free the rows.
    pub(super) fn finish(&mut self, session: u64) {
        let now = self.tick();
        let mut me = self.open.remove(&session).unwrap();
        me.committed = Some(now);
        for (key, row) in &me.writes {
            let version = Version {
                row: row.clone(),
                since: now,
            };
            self.rows.entry(*key).or_default().push(version);
        }
        self.ended.push(me);
        self.forget();
    }

    /// Whether a commit has its WAL record and has yet to show.
    pub(super) fn is_committing(&self) -> bool {
        self.open.values().any(|open| open.prepared.is_some())
    }

    /// Roll `session`'s transaction back, if it has one.
    pub(super) fn abort(&mut self, session: u64) {
        self.open.remove(&session);
        self.forget();
    }

    /// Drop the ended transactions nothing open ran beside.
    fn forget(&mut self) {
        let snapshots = self.open.values().filter_map(|open| open.snapshot);
        let oldest = snapshots.min();
        self.ended
            .retain(|ended| oldest.is_some_and(|oldest| ended.committed > Some(oldest)));
    }

    /// Show a transaction out of the WAL, as recovery and replay do.
    pub(super) fn replay<'a>(&mut self, writes: impl Iterator<Item = (&'a Key, &'a Row)>) {
        let now = self.tick();
        for (key, row) in writes {
            let version = Version {
                row: row.clone(),
                since: now,
            };
            self.rows.entry(*key).or_default().push(version);
        }
    }

    /// What a new snapshot would show.
    pub(super) fn latest(&self) -> BTreeMap<Key, Row> {
        let newest = |versions: &Vec<Version>| versions.last().unwrap().row.clone();
        let rows = self.rows.iter();
        rows.map(|(key, versions)| (*key, newest(versions)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const X: Key = Key::List(1);
    const Y: Key = Key::List(2);

    fn serializable(sessions: u64) -> Mvcc {
        let mut database = Mvcc::default();
        for session in 1..=sessions {
            database.begin(session, true, false);
        }
        database
    }

    fn append(database: &mut Mvcc, session: u64, key: Key) -> Result<Updated, Refusal> {
        database.update(session, key, Change::Append(session))
    }

    fn commit(database: &mut Mvcc, session: u64) -> Result<(), Refusal> {
        database.prepare(session)?;
        database.finish(session);
        Ok(())
    }

    /// A1 and A5: what commits after the snapshot is not in it.
    #[test]
    fn a_snapshot_is_taken_by_the_first_statement_and_kept() {
        let mut database = serializable(3);
        assert!(matches!(append(&mut database, 1, X), Ok(Updated::Done)));
        assert_eq!(database.read(2, X), Row::new());
        commit(&mut database, 1).unwrap();
        assert_eq!(database.read(2, X), Row::new());
        assert_eq!(database.read(3, X), vec![1]);
    }

    /// A2.
    #[test]
    fn the_second_writer_waits_and_then_fails() {
        let mut database = serializable(2);
        assert!(matches!(append(&mut database, 1, X), Ok(Updated::Done)));
        assert!(matches!(append(&mut database, 2, X), Ok(Updated::Waits)));
        commit(&mut database, 1).unwrap();
        let second = append(&mut database, 2, X);
        assert!(matches!(second, Err(Refusal::Serialization)));
    }

    #[test]
    fn the_second_writer_goes_on_when_the_first_rolls_back() {
        let mut database = serializable(2);
        assert!(matches!(append(&mut database, 1, X), Ok(Updated::Done)));
        assert!(matches!(append(&mut database, 2, X), Ok(Updated::Waits)));
        database.abort(1);
        assert!(matches!(append(&mut database, 2, X), Ok(Updated::Done)));
        commit(&mut database, 2).unwrap();
        assert_eq!(database.latest(), BTreeMap::from([(X, vec![2])]));
    }

    #[test]
    fn a_wait_that_closes_a_cycle_is_a_deadlock() {
        let mut database = serializable(2);
        assert!(matches!(append(&mut database, 1, X), Ok(Updated::Done)));
        assert!(matches!(append(&mut database, 2, Y), Ok(Updated::Done)));
        assert!(matches!(append(&mut database, 1, Y), Ok(Updated::Waits)));
        let closes = append(&mut database, 2, X);
        assert!(matches!(closes, Err(Refusal::Deadlock)));
    }

    /// Two transactions that each read what the other writes.
    fn write_skew(database: &mut Mvcc) -> Result<(), Refusal> {
        database.read(1, X);
        database.read(2, Y);
        append(database, 1, Y)?;
        append(database, 2, X)?;
        commit(database, 1)?;
        commit(database, 2)
    }

    /// A3.
    #[test]
    fn write_skew_is_refused_under_serializable_only() {
        let refused = write_skew(&mut serializable(2));
        assert_eq!(refused, Err(Refusal::Serialization));

        let mut repeatable_read = Mvcc::default();
        repeatable_read.begin(1, false, false);
        repeatable_read.begin(2, false, false);
        assert_eq!(write_skew(&mut repeatable_read), Ok(()));
    }

    /// A3's exception and its limit: a reader that wrote nothing is in danger
    /// only once the third transaction is in its snapshot.
    #[test]
    fn a_read_only_transaction_fails_only_after_the_last_writer() {
        for (reads_late, outcome) in [(false, Ok(())), (true, Err(Refusal::Serialization))] {
            // 2 is the pivot: it misses 3's write, and 1 misses 2's.
            let mut database = serializable(3);
            database.read(2, X);
            append(&mut database, 2, Y).unwrap();
            append(&mut database, 3, X).unwrap();
            if !reads_late {
                database.read(1, Y);
            }
            commit(&mut database, 3).unwrap();
            database.read(1, Y);
            commit(&mut database, 2).unwrap();
            assert_eq!(commit(&mut database, 1), outcome, "late: {reads_late}");
        }
    }

    /// The same three, with the first gone from memory when the last asks.
    #[test]
    fn a_conflict_out_outlives_the_transaction_it_leads_to() {
        let mut database = serializable(2);
        database.read(1, X);
        append(&mut database, 1, Y).unwrap();
        append(&mut database, 2, X).unwrap();
        commit(&mut database, 2).unwrap();
        database.prepare(1).unwrap();
        database.begin(3, true, true);
        assert_eq!(database.read(3, Y), Row::new());
        database.finish(1);
        assert_eq!(database.ended.len(), 1, "2 is not concurrent with 3");
        assert_eq!(commit(&mut database, 3), Err(Refusal::Serialization));
    }
}
