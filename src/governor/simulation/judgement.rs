//! The end of a run, when everything its clients read is held to T1 and T2.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::coverage::Situation;
use super::history::digest;
use super::postgres::{Key, Refusal, Row};
use super::serializability::{Fate, Observed, Op, check};
use super::transcript::{Attempt, Book, Via};
use super::truth::Log;
use super::wal::{Place, Wal};

/// What a run left behind, once its faults are over.
pub(super) struct Ending<'a> {
    pub at: Duration,
    /// The final primary's, and what it shows.
    pub wal: &'a Wal,
    pub rows: &'a BTreeMap<Key, Row>,
    /// The writes no failover may have lost.
    pub durable: &'a BTreeSet<u64>,
    /// When an operator last accepted to lose what only a lost node had.
    pub let_go: Duration,
}

pub(super) struct Judgement {
    /// The contract broken, and how.
    pub violation: Option<(&'static str, String)>,
    /// How many answered transactions were held to T1 or T2.
    pub transactions: usize,
    /// What the transactions went through.
    pub reached: BTreeSet<Situation>,
    /// Of what every transaction read and how it ended.
    pub digest: u64,
}

pub(super) fn judge(book: &Book, ending: &Ending<'_>) -> Judgement {
    let log = Log::new(&ending.wal.writes(), &book.contents);
    let mut judge = Judge {
        book,
        ending,
        lost: BTreeSet::new(),
        broken_promises: BTreeSet::new(),
        log,
        held: 0,
        reached: BTreeSet::new(),
    };
    judge.find_lost();
    let digest = judge.count_outcomes();
    let mut broken = [
        ("T1", judge.check_serializable()),
        ("W1", judge.check_promises()),
        ("T2", judge.check_standby_reads()),
    ]
    .into_iter();
    Judgement {
        violation: broken.find_map(|(contract, how)| Some((contract, how.err()?))),
        transactions: judge.held,
        reached: judge.reached,
        digest,
    }
}

struct Judge<'a> {
    book: &'a Book,
    ending: &'a Ending<'a>,
    log: Log,
    /// Those that committed on a server and are not on the final log.
    lost: BTreeSet<u64>,
    /// Of those, the ones that had to outlive every failover.
    broken_promises: BTreeSet<u64>,
    held: usize,
    reached: BTreeSet<Situation>,
}

impl Judge<'_> {
    fn find_lost(&mut self) {
        let committed = self.book.contents.keys().copied();
        self.lost = committed.filter(|id| !self.log.holds(*id)).collect();
        if self.lost.is_empty() {
            return;
        }
        // A standby holds what the gateway shows under sync (L4), except to the
        // transaction that wrote it.
        let vouched = self
            .book
            .attempts
            .iter()
            .filter(|(_, it)| self.survives(it));
        let read = vouched.flat_map(|(id, it)| it.read_from().filter(move |by| by != id));
        let promised: BTreeSet<u64> = read.collect();
        let promised = &promised | self.ending.durable;
        self.broken_promises = &self.lost & &promised;
    }

    /// Whether what `attempt` read has to outlive every failover.
    fn survives(&self, attempt: &Attempt) -> bool {
        attempt.via == Via::Gateway
            && attempt.answered.is_some_and(|at| at > self.ending.let_go)
            && attempt.snapshot.is_some_and(|snapshot| !snapshot.by_async)
    }

    fn count_outcomes(&mut self) -> u64 {
        let mut digested = 0;
        for (id, attempt) in &self.book.attempts {
            let came_to = match (attempt.fate, attempt.refusal) {
                (Fate::Unknown, _) if self.log.holds(*id) => Some(Situation::UnansweredAndKept),
                (Fate::Unknown, _) if self.lost.contains(id) => Some(Situation::UnansweredAndLost),
                (Fate::Committed, _) if self.lost.contains(id) => Some(Situation::AsyncWriteLost),
                (_, Some(Refusal::Serialization)) => Some(Situation::RefusedToSerialize),
                (_, Some(Refusal::Deadlock)) => Some(Situation::Deadlock),
                (_, Some(Refusal::DataCorrupted)) => Some(Situation::PageRefused),
                _ => None,
            };
            self.reached.extend(came_to);
            let rows = attempt.ops.iter().filter_map(Op::row);
            let ended = [*id, u64::from(attempt.fate == Fate::Committed)];
            digested = digest(digested, ended.into_iter().chain(rows.flatten().copied()));
        }
        digested
    }

    /// Whether `id` went with a branch that a failover may drop.
    ///
    /// Under async one may drop the end of a log, and the next bring it back
    /// in place of what was committed since. A transaction that wrote nothing
    /// was on the branch its server was on.
    fn forgiven(&self, id: u64, attempt: &Attempt) -> bool {
        if self.book.contents.contains_key(&id) {
            return self.lost.contains(&id) && !self.broken_promises.contains(&id);
        }
        let on_final_log = |end| self.ending.wal.place(end) == Place::On;
        !self.survives(attempt) && attempt.snapshot.is_some_and(|it| !on_final_log(it.wal_end))
    }

    /// W1, also for a write whose client never heard that it was acknowledged,
    /// and for one that a client only read.
    fn check_promises(&self) -> Result<(), String> {
        self.broken_promises.first().map_or(Ok(()), |id| {
            Err(format!(
                "T{id} was acknowledged with a standby holding it, or read under sync, and is \
                 not on the final log"
            ))
        })
    }

    /// T1: with a read of every row after all the others.
    fn check_serializable(&mut self) -> Result<(), String> {
        let mut history: Vec<Observed> = Vec::with_capacity(self.book.attempts.len() + 1);
        for (id, attempt) in &self.book.attempts {
            if attempt.via != Via::Standby && !self.forgiven(*id, attempt) {
                self.held += usize::from(attempt.fate == Fate::Committed);
                history.push(observed(*id, attempt));
            }
        }
        history.push(self.final_read());
        check(&history).map_err(|anomaly| format!("{}: {}", anomaly.kind, anomaly.proof))
    }

    /// One more transaction, which reads every row there ever was.
    fn final_read(&self) -> Observed {
        let Ending { at, rows, .. } = self.ending;
        let written = self.book.contents.values().flat_map(|writes| writes.keys());
        let keys: BTreeSet<Key> = written.copied().collect();
        let read = |key| Op::Read(key, rows.get(&key).cloned().unwrap_or_default());
        Observed {
            name: "the final read".to_string(),
            fate: Fate::Committed,
            invoked: *at,
            answered: Some(*at),
            ops: keys.into_iter().map(read).collect(),
        }
    }

    /// T2.
    fn check_standby_reads(&mut self) -> Result<(), String> {
        let mut reads = Vec::new();
        for (id, attempt) in &self.book.attempts {
            if attempt.via != Via::Standby || attempt.fate != Fate::Committed {
                continue;
            }
            // It may show what waits for more standbys than have it. What had
            // to survive is not among that.
            let gone = |id| self.lost.contains(&id) && !self.broken_promises.contains(&id);
            if attempt.read_from().any(gone) {
                self.reached.insert(Situation::StandbyAhead);
                continue;
            }
            reads.push((attempt.session, observed(*id, attempt)));
        }
        self.held += reads.len();
        let reads = reads.iter().map(|(session, read)| (*session, read));
        self.log.check_standby_reads(reads)
    }
}

fn observed(id: u64, attempt: &Attempt) -> Observed {
    Observed {
        name: format!("T{id} (node{}, {:?})", attempt.node, attempt.via),
        fate: attempt.fate,
        invoked: attempt.invoked,
        answered: attempt.answered,
        ops: attempt.ops.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::super::transcript::{Contents, Snapshot, element};
    use super::super::wal::RECORD;
    use super::*;

    const ROW: Key = Key::List(1);

    /// Transaction `id` through the gateway under sync, answered at `id`.
    fn answered(id: u64, ops: Vec<Op>) -> (u64, Attempt) {
        let at = Duration::from_millis(id);
        let attempt = Attempt {
            node: 1,
            via: Via::Gateway,
            session: id,
            invoked: at,
            answered: Some(at),
            fate: Fate::Committed,
            refusal: None,
            ops,
            snapshot: Some(Snapshot {
                wal_end: Wal::founding().end(),
                by_async: false,
            }),
        };
        (id, attempt)
    }

    /// What breaks when transaction 1, which wrote `ROW`, is on no log at the
    /// end of a run that had `attempts`.
    fn broken_without_the_first<const N: usize>(
        attempts: [(u64, Attempt); N],
        durable: &[u64],
        let_go: Duration,
    ) -> Option<&'static str> {
        let written = BTreeMap::from([(ROW, vec![element(1, 0)])]);
        let book = Book {
            attempts: BTreeMap::from(attempts),
            contents: BTreeMap::from([(1, Contents::new(written))]),
        };
        let ending = Ending {
            at: Duration::from_millis(100),
            wal: &Wal::founding(),
            rows: &BTreeMap::new(),
            durable: &durable.iter().copied().collect(),
            let_go,
        };
        judge(&book, &ending)
            .violation
            .map(|(contract, _)| contract)
    }

    fn writes() -> Vec<Op> {
        let own = Op::Read(ROW, vec![element(1, 0)]);
        vec![Op::Append(ROW, element(1, 0)), own]
    }

    fn reads() -> Vec<Op> {
        vec![Op::Read(ROW, vec![element(1, 0)])]
    }

    /// It saw its own write, which no standby had to hold for that.
    #[test]
    fn a_write_acknowledged_alone_may_be_lost() {
        let lost = broken_without_the_first([answered(1, writes())], &[], Duration::ZERO);
        assert_eq!(lost, None);
    }

    #[test]
    fn a_write_that_a_standby_held_may_not() {
        let lost = broken_without_the_first([answered(1, writes())], &[1], Duration::ZERO);
        assert_eq!(lost, Some("T1"));
        // Nor if its client never heard of it.
        let (id, mut unanswered) = answered(1, writes());
        (unanswered.fate, unanswered.answered) = (Fate::Unknown, None);
        let lost = broken_without_the_first([(id, unanswered)], &[1], Duration::ZERO);
        assert_eq!(lost, Some("W1"));
    }

    #[test]
    fn a_write_that_another_read_under_sync_may_not() {
        let both = || [answered(1, writes()), answered(2, reads())];
        let lost = broken_without_the_first(both(), &[], Duration::ZERO);
        assert_eq!(lost, Some("T1"));
        // Unless an operator let go of it since.
        let let_go = Duration::from_millis(3);
        let past_the_end = |(id, mut attempt): (u64, Attempt)| {
            let mut ahead = Wal::founding();
            ahead.commit(1, RECORD);
            let wal_end = ahead.end();
            attempt.snapshot = attempt.snapshot.map(|it| Snapshot { wal_end, ..it });
            (id, attempt)
        };
        let lost = broken_without_the_first(both().map(past_the_end), &[], let_go);
        assert_eq!(lost, None);
    }
}
