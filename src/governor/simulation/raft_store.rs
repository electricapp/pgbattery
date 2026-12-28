//! What a Raft store promises across a restart (R3): it opens with exactly
//! what it acknowledged, plus at most the one write a power loss caught in
//! progress, or it does not open.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

use super::runtime::SimulationThread;
use crate::error::{Error, Result};
use crate::governor::storage::{PurgedLogId, RedbLogStorage, Vote};

/// Everything a store answers with, encoded so that two can be compared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Contents {
    vote: Vec<u8>,
    log: BTreeMap<u64, Vec<u8>>,
    purged: Option<PurgedLogId>,
    applied: Vec<u8>,
    snapshot: Option<(Vec<u8>, Vec<u8>)>,
}

impl Contents {
    /// What `store` answers now. redb panics on some damage; that is no answer.
    pub(super) fn of(store: &RedbLogStorage) -> Result<Self> {
        catch_unwind(AssertUnwindSafe(|| Self::read(store))).unwrap_or_else(|_| {
            drop(SimulationThread::panic());
            Err(Error::Storage("redb panicked".to_string()))
        })
    }

    fn read(store: &RedbLogStorage) -> Result<Self> {
        let log = store.get_entries(0, u64::MAX)?;
        let snapshot = match (store.load_snapshot_meta()?, store.load_snapshot_verified()?) {
            (Some(meta), Some(data)) => Some((postcard::to_allocvec(&meta)?, data)),
            _ => None,
        };
        Ok(Self {
            vote: postcard::to_allocvec(&store.load_vote()?)?,
            log: log
                .iter()
                .map(|entry| Ok((entry.index, postcard::to_allocvec(entry)?)))
                .collect::<Result<_>>()?,
            purged: store.load_last_purged()?,
            applied: postcard::to_allocvec(&store.load_applied_position()?)?,
            snapshot,
        })
    }

    fn voted(&self) -> (u64, Option<u64>, bool) {
        let vote: Vote = postcard::from_bytes(&self.vote).unwrap();
        (vote.term, vote.voted_for, vote.committed)
    }

    /// Whether at most one write, and never a vote taken back, parts the two.
    fn is_one_write_from(&self, held: &Self) -> bool {
        let writes = [
            self.vote != held.vote,
            (&self.log, &self.purged) != (&held.log, &held.purged),
            (&self.applied, &self.snapshot) != (&held.applied, &held.snapshot),
        ];
        self.keeps_the_vote_of(held) && writes.iter().filter(|changed| **changed).count() <= 1
    }

    /// In one term a voter goes from its own choice to whoever won, and nowhere
    /// from there.
    fn keeps_the_vote_of(&self, held: &Self) -> bool {
        let ((term, _, won), (held_term, _, had_won)) = (self.voted(), held.voted());
        term > held_term || self.vote == held.vote || (term == held_term && won && !had_won)
    }

    /// How `read` is not what this is.
    fn told_from(&self, read: &Self) -> String {
        if self.vote != read.vote {
            return format!("the vote {:?} reads as {:?}", self.voted(), read.voted());
        }
        if self.log != read.log {
            let ends = |log: &BTreeMap<u64, Vec<u8>>| {
                let indexes = log.keys().copied();
                (indexes.clone().min(), indexes.max())
            };
            return format!(
                "the log {:?} reads as {:?}",
                ends(&self.log),
                ends(&read.log)
            );
        }
        "what was purged, applied or snapshot reads as something else".to_string()
    }
}

/// What a store may answer with when it next opens.
pub(super) enum Owed {
    /// It could not be read as it ended.
    Unknown,
    /// The last of these, or an earlier one.
    OneOf(Vec<Contents>),
    /// This, or what a write that failed made of it.
    About(Contents),
}

impl Owed {
    /// How `read` breaks what was promised.
    pub(super) fn broken_by(&self, read: &Contents) -> Option<String> {
        match self {
            Self::Unknown => None,
            Self::OneOf(allowed) => {
                (!allowed.contains(read)).then(|| allowed.last().unwrap().told_from(read))
            }
            Self::About(held) => (!read.is_one_write_from(held)).then(|| held.told_from(read)),
        }
    }
}
