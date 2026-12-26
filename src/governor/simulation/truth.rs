//! The commit order the final log records, which clients cannot see and the
//! simulation can. T2 is held to it: a standby shows the state after some
//! number of commits, and never fewer than before.

use std::collections::BTreeMap;

use super::postgres::{Key, Row};
use super::serializability::{Observed, Op};
use super::transcript::Contents;

#[derive(Default)]
struct Versions {
    /// The transaction that left each version, and the version, oldest first.
    left: Vec<(u64, Row)>,
    /// Where each is, by its last element.
    by_last: BTreeMap<u64, usize>,
}

pub(super) struct Log {
    /// By transaction, how many commits precede it.
    before: BTreeMap<u64, usize>,
    rows: BTreeMap<Key, Versions>,
}

/// The transactions that left a version and replaced it.
struct Around {
    left_by: Option<u64>,
    replaced_by: Option<u64>,
}

impl Log {
    pub(super) fn new(commits: &[u64], contents: &BTreeMap<u64, Contents>) -> Self {
        let mut rows: BTreeMap<Key, Versions> = BTreeMap::new();
        for commit in commits {
            for (key, row) in contents[commit].iter() {
                let versions = rows.entry(*key).or_default();
                versions
                    .by_last
                    .insert(*row.last().unwrap(), versions.left.len());
                versions.left.push((*commit, row.clone()));
            }
        }
        Self {
            before: commits.iter().copied().zip(0..).collect(),
            rows,
        }
    }

    pub(super) fn holds(&self, transaction: u64) -> bool {
        self.before.contains_key(&transaction)
    }

    /// `None` when `row` never was a version of `key`.
    fn around(&self, key: Key, row: &Row) -> Option<Around> {
        let versions = self.rows.get(&key);
        let left = versions.map_or_default(|versions| versions.left.as_slice());
        let at = match (row.last(), versions) {
            (None, _) => None,
            (Some(last), versions) => Some(*versions?.by_last.get(last)?),
        };
        let next = at.map_or(0, |at| at + 1);
        let around = Around {
            left_by: at.map(|at| left[at].0),
            replaced_by: left.get(next).map(|(by, _)| *by),
        };
        at.is_none_or(|at| left[at].1 == *row).then_some(around)
    }

    /// T2 for `reads`, the standby transactions of each session in turn.
    pub(super) fn check_standby_reads<'a>(
        &self,
        reads: impl Iterator<Item = (u64, &'a Observed)>,
    ) -> Result<(), String> {
        let mut shown: BTreeMap<u64, usize> = BTreeMap::new();
        for (session, read) in reads {
            // How many commits its state may hold.
            let (mut least, mut most) = (0, usize::MAX);
            for op in &read.ops {
                let Op::Read(key, row) = op else { continue };
                let Some(around) = self.around(*key, row) else {
                    return Err(format!(
                        "{} read {row:?}, which {key:?} never held",
                        read.name
                    ));
                };
                if let Some(by) = around.left_by {
                    least = least.max(self.before[&by] + 1);
                }
                if let Some(by) = around.replaced_by {
                    most = most.min(self.before[&by]);
                }
            }
            if least > most {
                return Err(format!(
                    "{} read a state that holds commit {least} and not commit {}: {:?}",
                    read.name,
                    most + 1,
                    read.ops
                ));
            }
            let before = shown.entry(session).or_default();
            if *before > most {
                return Err(format!(
                    "{} read a state of at most {most} commits after its session saw {before}: {:?}",
                    read.name, read.ops
                ));
            }
            *before = least.max(*before);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::governor::simulation::serializability::Fate;

    const X: Key = Key::List(1);
    const Y: Key = Key::List(2);

    /// 1 appends to both rows, then 2 to the first and 3 to the second.
    fn log() -> Log {
        let writes = |rows: &[(Key, &[u64])]| {
            let rows = rows.iter().map(|(key, row)| (*key, row.to_vec()));
            Contents::new(rows.collect())
        };
        let contents = BTreeMap::from([
            (1, writes(&[(X, &[10]), (Y, &[11])])),
            (2, writes(&[(X, &[10, 20])])),
            (3, writes(&[(Y, &[11, 30])])),
        ]);
        Log::new(&[1, 2, 3], &contents)
    }

    fn read(x: &[u64], y: &[u64]) -> Observed {
        Observed {
            name: "a read".to_string(),
            fate: Fate::Committed,
            invoked: Duration::ZERO,
            answered: None,
            ops: vec![Op::Read(X, x.to_vec()), Op::Read(Y, y.to_vec())],
        }
    }

    fn check(reads: &[Observed]) -> Result<(), String> {
        log().check_standby_reads(reads.iter().map(|read| (7, read)))
    }

    #[test]
    fn a_standby_may_lag_and_not_go_back() {
        let (none, one, all) = (
            read(&[], &[]),
            read(&[10], &[11]),
            read(&[10, 20], &[11, 30]),
        );
        assert_eq!(check(&[none, one.clone(), all.clone()]), Ok(()));
        let back = check(&[all, one]).unwrap_err();
        assert!(back.contains("after its session saw"), "{back}");
    }

    #[test]
    fn a_standby_shows_whole_transactions_in_commit_order() {
        for torn in [
            read(&[10], &[]),
            // The third commit without the second.
            read(&[10], &[11, 30]),
        ] {
            let why = check(&[torn]).unwrap_err();
            assert!(why.contains("holds commit"), "{why}");
        }
        let unknown = check(&[read(&[99], &[])]).unwrap_err();
        assert!(unknown.contains("never held"), "{unknown}");
    }
}
