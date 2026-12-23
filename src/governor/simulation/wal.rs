//! The model's WAL: what one data directory holds, and what `pg_rewind` and
//! streaming replication make of two that differ.

use pgbattery_core::WalEnd;
use serde::{Deserialize, Serialize};

/// Where every founding data directory ends.
const FOUNDING_LSN: u64 = 0x0100_0000;
const SEGMENT: u64 = 16 * 1024 * 1024;
const RECORD: u64 = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Record {
    pub timeline: u32,
    pub start: u64,
    pub end: u64,
    /// The client write this commits; `None` for the server's own records.
    pub write: Option<u64>,
}

/// The records of one data directory, oldest first and never empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Wal(Vec<Record>);

/// One timeline of a history: it ends where the next begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Span {
    timeline: u32,
    start: u64,
    /// `None` on the timeline still being written.
    end: Option<u64>,
}

impl Wal {
    pub(super) fn founding() -> Self {
        Self(vec![Record {
            timeline: 1,
            start: 0,
            end: FOUNDING_LSN,
            write: None,
        }])
    }

    pub(super) fn end(&self) -> WalEnd {
        let last = self.0.last().unwrap();
        WalEnd {
            timeline: last.timeline,
            lsn: last.end,
        }
    }

    pub(super) fn writes(&self) -> Vec<u64> {
        self.0.iter().filter_map(|record| record.write).collect()
    }

    /// Commit `write` locally; returns where its record ends.
    pub(super) fn commit(&mut self, write: u64) -> u64 {
        let WalEnd { timeline, lsn } = self.end();
        self.push(timeline, lsn + RECORD, Some(write))
    }

    /// The record a promotion opens its timeline with.
    pub(super) fn begin_timeline(&mut self, timeline: u32) {
        let start = self.end().lsn;
        self.push(timeline, start + RECORD, None);
    }

    /// A shutdown checkpoint. With archiving on it lands in a fresh segment,
    /// so that the last one can be archived.
    pub(super) fn shutdown_checkpoint(&mut self, archiving: bool) -> u64 {
        let WalEnd { timeline, lsn } = self.end();
        let start = if archiving {
            (lsn / SEGMENT + 1) * SEGMENT
        } else {
            lsn
        };
        self.push(timeline, start + RECORD, None)
    }

    fn push(&mut self, timeline: u32, end: u64, write: Option<u64>) -> u64 {
        let start = self.end().lsn;
        self.0.push(Record {
            timeline,
            start,
            end,
            write,
        });
        end
    }

    /// Take streamed records. False when they do not continue this WAL.
    pub(super) fn append(&mut self, records: &[Record]) -> bool {
        for record in records {
            if record.start != self.end().lsn {
                return false;
            }
            self.0.push(*record);
        }
        true
    }

    /// The records past `lsn`, or `None` when it falls inside one: a standby
    /// that diverged on a shared timeline.
    pub(super) fn after(&self, lsn: u64) -> Option<&[Record]> {
        if lsn == self.end().lsn {
            return Some(&[]);
        }
        let next = self.0.iter().position(|record| record.start == lsn)?;
        self.0.get(next..)
    }

    /// Whether a standby at `from` is on this history, as a walsender checks
    /// it: by timeline and position, never by content.
    pub(super) fn serves(&self, from: WalEnd) -> bool {
        self.spans()
            .iter()
            .find(|span| span.timeline == from.timeline)
            .is_some_and(|span| from.lsn <= span.end.unwrap_or_else(|| self.end().lsn))
    }

    /// Where this WAL and `source` part, as `pg_rewind` finds it; `None` when
    /// both still write the same timeline and it refuses.
    pub(super) fn fork_from(&self, source: &Self) -> Option<WalEnd> {
        let (mine, theirs) = (self.spans(), source.spans());
        let (ours, source) = mine
            .iter()
            .zip(&theirs)
            .take_while(|(a, b)| (a.timeline, a.start) == (b.timeline, b.start))
            .last()?;
        let lsn = match (ours.end, source.end) {
            (Some(a), Some(b)) => a.min(b),
            (Some(end), None) | (None, Some(end)) => end,
            (None, None) => return None,
        };
        Some(WalEnd {
            timeline: ours.timeline,
            lsn,
        })
    }

    /// Discard what lies past `lsn`.
    pub(super) fn truncate(&mut self, lsn: u64) {
        self.0.retain(|record| record.end <= lsn);
    }

    fn spans(&self) -> Vec<Span> {
        let mut spans: Vec<Span> = Vec::new();
        for record in &self.0 {
            if spans.last().map(|span| span.timeline) == Some(record.timeline) {
                continue;
            }
            if let Some(ended) = spans.last_mut() {
                ended.end = Some(record.start);
            }
            spans.push(Span {
                timeline: record.timeline,
                start: record.start,
                end: None,
            });
        }
        spans
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A primary with writes 1 and 2, and a standby that got only the first.
    fn primary_and_standby() -> (Wal, Wal) {
        let mut primary = Wal::founding();
        primary.commit(1);
        let standby = primary.clone();
        primary.commit(2);
        (primary, standby)
    }

    #[test]
    fn a_deposed_primary_forks_where_its_successor_was_promoted() {
        let (mut deposed, mut successor) = primary_and_standby();
        let fork = successor.end();
        successor.begin_timeline(2);
        successor.commit(3);

        assert!(!successor.serves(deposed.end()));
        assert_eq!(deposed.fork_from(&successor), Some(fork));
        deposed.truncate(fork.lsn);
        assert!(successor.serves(deposed.end()));
        let missing = successor.after(deposed.end().lsn).unwrap().to_vec();
        assert!(deposed.append(&missing));
        assert_eq!(deposed, successor);
    }

    #[test]
    fn a_standby_behind_the_fork_streams_across_it() {
        let (primary, standby) = primary_and_standby();
        let mut successor = primary;
        successor.begin_timeline(2);
        assert!(successor.serves(standby.end()));
        assert_eq!(successor.after(standby.end().lsn).unwrap().len(), 2);
    }

    /// Two writers on one timeline: a walsender goes by position, so only the
    /// contents show it.
    #[test]
    fn divergence_on_one_timeline_is_served_and_not_refused() {
        let (mut one, mut other) = primary_and_standby();
        one.commit(4);
        other.commit(5);
        assert!(one.serves(other.end()));
        assert_eq!(other.fork_from(&one), None);
    }
}
