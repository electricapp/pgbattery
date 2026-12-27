//! The model's WAL: what one data directory holds, and what `pg_rewind` and
//! streaming replication make of two that differ.

use std::collections::BTreeSet;

use pgbattery_core::WalEnd;
use serde::{Deserialize, Serialize};

use crate::supervisor::WalHistory;

/// Where every founding data directory ends, as anywhere inside a segment.
const FOUNDING_LSN: u64 = 0x0101_0000;
const SEGMENT: u64 = 16 * 1024 * 1024;
/// The size of a short record.
pub(super) const RECORD: u64 = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Record {
    pub timeline: u32,
    pub start: u64,
    pub end: u64,
    /// How much of it is the rest of a segment the server switched from.
    pub padding: u64,
    /// The client write this commits; `None` for the server's own records.
    pub write: Option<u64>,
}

/// Where a standby's WAL ends, as its primary's walsender takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Place {
    /// On its history: what comes next can be sent.
    On,
    /// Past the point the two part, in a segment that begins before it.
    Past,
    /// Not on its history.
    Off,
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
            padding: 0,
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

    /// Commit `write` locally, in `size` bytes; returns where its record ends.
    pub(super) fn commit(&mut self, write: u64, size: u64) -> u64 {
        let WalEnd { timeline, lsn } = self.end();
        self.push(timeline, lsn + size, Some(write))
    }

    /// `size` bytes the server writes unasked: a vacuum, or a query that sets
    /// hint bits.
    pub(super) fn housekeeping(&mut self, size: u64) {
        let WalEnd { timeline, lsn } = self.end();
        self.push(timeline, lsn + size, None);
    }

    /// The writes committed past `from` and up to `to`, newest first.
    pub(super) fn writes_between(&self, from: u64, to: u64) -> impl Iterator<Item = u64> {
        let past = self.0.iter().rev().take_while(move |last| last.end > from);
        past.filter(move |record| record.end <= to)
            .filter_map(|record| record.write)
    }

    /// The record a promotion opens its timeline with.
    pub(super) fn begin_timeline(&mut self, timeline: u32) {
        let start = self.end().lsn;
        self.push(timeline, start + RECORD, None);
    }

    /// A shutdown checkpoint. With archiving on it lands in a fresh segment,
    /// so that the last one can be archived.
    pub(super) fn shutdown_checkpoint(&mut self, archiving: bool) -> u64 {
        if archiving {
            self.switch_segment();
        }
        let WalEnd { timeline, lsn } = self.end();
        self.push(timeline, lsn + RECORD, None)
    }

    /// Leave the segment being written, whatever room it has left.
    pub(super) fn switch_segment(&mut self) {
        let WalEnd { timeline, lsn } = self.end();
        let next = self.push(timeline, (lsn / SEGMENT + 1) * SEGMENT, None);
        self.0.last_mut().unwrap().padding = next - lsn;
    }

    fn push(&mut self, timeline: u32, end: u64, write: Option<u64>) -> u64 {
        let start = self.end().lsn;
        self.0.push(Record {
            timeline,
            start,
            end,
            padding: 0,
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

    /// How much WAL lies past `lsn`, without what a segment switch left empty.
    pub(super) fn bytes_past(&self, lsn: u64) -> u64 {
        let past = self.0.iter().filter(|record| record.end > lsn);
        // The padding is a record's end, and `lsn` may lie within it.
        past.map(|record| (record.end - record.padding).saturating_sub(record.start.max(lsn)))
            .sum()
    }

    /// The records past `lsn`, or `None` when it falls inside one: a standby
    /// that diverged on a shared timeline.
    pub(super) fn after(&self, lsn: u64) -> Option<&[Record]> {
        if lsn == self.end().lsn {
            return Some(&[]);
        }
        // From the end, where a standby that streams always is.
        let next = self.0.iter().rposition(|record| record.start == lsn)?;
        self.0.get(next..)
    }

    /// What this WAL's history files say of it.
    pub(super) fn history(&self) -> WalHistory {
        let left = self.spans().into_iter().filter_map(|span| {
            Some(WalEnd {
                timeline: span.timeline,
                lsn: span.end?,
            })
        });
        WalHistory {
            left: left.collect(),
            end: self.end(),
        }
    }

    /// How a walsender takes a standby at `from`. It goes by timeline and
    /// position, never by content, and by the start of the segment `from` is
    /// in, which is where a walreceiver asks to begin.
    pub(super) fn place(&self, from: WalEnd) -> Place {
        let spans = self.spans();
        let Some(span) = spans.iter().find(|span| span.timeline == from.timeline) else {
            return Place::Off;
        };
        let left = span.end.unwrap_or_else(|| self.end().lsn);
        if from.lsn <= left && self.after(from.lsn).is_some() {
            Place::On
        } else if from.lsn / SEGMENT * SEGMENT < left {
            Place::Past
        } else {
            Place::Off
        }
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

    /// Whether a client's write lies past `lsn`.
    pub(super) fn writes_past(&self, lsn: u64) -> bool {
        let mut newest = self.0.iter().rev().take_while(|record| record.end > lsn);
        newest.any(|record| record.write.is_some())
    }

    /// Discard what lies past `lsn`.
    pub(super) fn truncate(&mut self, lsn: u64) {
        self.0.retain(|record| record.end <= lsn);
    }

    /// Lose the last write that is in `elsewhere`, and all that came after it.
    pub(super) fn lose_from_the_last(&mut self, elsewhere: &BTreeSet<u64>) {
        let is_there = |record: &Record| record.write.is_some_and(|id| elsewhere.contains(&id));
        if let Some(last) = self.0.iter().rposition(is_there) {
            self.0.truncate(last);
        }
    }

    /// The commits past `lsn`, oldest first: where the record of each starts, and
    /// its write.
    pub(super) fn commits_past(&self, lsn: u64) -> Vec<(u64, u64)> {
        let past = self.0.iter().filter(|record| record.start >= lsn);
        past.filter_map(|record| Some((record.start, record.write?)))
            .collect()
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
        primary.commit(1, RECORD);
        let standby = primary.clone();
        primary.commit(2, RECORD);
        (primary, standby)
    }

    #[test]
    fn a_deposed_primary_forks_where_its_successor_was_promoted() {
        let (mut deposed, mut successor) = primary_and_standby();
        let fork = successor.end();
        successor.begin_timeline(2);
        successor.commit(3, RECORD);

        assert_eq!(successor.place(deposed.end()), Place::Past);
        assert_eq!(deposed.fork_from(&successor), Some(fork));
        let (ours, theirs) = (deposed.history(), successor.history());
        assert_eq!(ours.fork_with(&theirs), Some(fork));
        deposed.truncate(fork.lsn);
        assert_eq!(successor.place(deposed.end()), Place::On);
        let missing = successor.after(deposed.end().lsn).unwrap().to_vec();
        assert!(deposed.append(&missing));
        assert_eq!(deposed, successor);
    }

    #[test]
    fn a_standby_behind_the_fork_streams_across_it() {
        let (primary, standby) = primary_and_standby();
        let mut successor = primary;
        successor.begin_timeline(2);
        assert_eq!(successor.place(standby.end()), Place::On);
        assert_eq!(successor.after(standby.end().lsn).unwrap().len(), 2);
    }

    #[test]
    fn a_segment_left_early_is_not_wal_to_lose() {
        let (mut deposed, _) = primary_and_standby();
        let fork = deposed.end().lsn;
        deposed.commit(3, RECORD);
        deposed.shutdown_checkpoint(true);
        deposed.shutdown_checkpoint(true);
        assert!(deposed.end().lsn - fork > SEGMENT);
        assert_eq!(deposed.bytes_past(fork), 3 * RECORD);
        assert_eq!(deposed.bytes_past(deposed.end().lsn), 0);
        // The leader left the timeline inside what this node padded.
        assert_eq!(deposed.bytes_past(deposed.end().lsn - 2 * RECORD), RECORD);
    }

    /// Two writers on one timeline: a walsender goes by position, so only the
    /// contents show it.
    #[test]
    fn divergence_on_one_timeline_is_served_and_not_refused() {
        let (mut one, mut other) = primary_and_standby();
        one.commit(4, RECORD);
        other.commit(5, RECORD);
        assert_eq!(one.place(other.end()), Place::On);
        assert_eq!(other.fork_from(&one), None);
    }

    /// A segment on, the start of the segment it asks from is past the fork
    /// too, and only then is it told so.
    #[test]
    fn a_standby_a_segment_past_the_fork_is_off_the_history() {
        let (mut deposed, mut successor) = primary_and_standby();
        successor.begin_timeline(2);
        deposed.commit(4, SEGMENT);
        assert_eq!(successor.place(deposed.end()), Place::Off);
    }
}
