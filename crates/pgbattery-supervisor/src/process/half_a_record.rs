//! The beginning of a record whose primary died in the middle of it.
//!
//! A standby that received it never gets the rest: the next leader goes on from
//! the record before. `PostgreSQL` reads into it at every start. Where it ends
//! within a segment, the next page is not one, and startup asks again from where
//! the record begins. Where it ends with a segment, startup asks for the next one
//! and for nothing else. The leader may have yet to write that far, and wait for
//! this standby's word to do so.

use std::io::{ErrorKind, SeekFrom};
use std::net::SocketAddr;
use std::ops::Range;
use std::path::PathBuf;

use pgbattery_core::{Error, Result};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _, AsyncWriteExt as _};

use super::Supervisor;
use super::cut_short::{PAGE, reaches};
use super::padding::Layout;

/// How long a page's header is, the first of a segment's and any other.
const FIRST_HEADER: u64 = 40;
const HEADER: u64 = 24;

/// One in this node's WAL, from its first byte to the end of its first page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HalfARecord {
    segment: PathBuf,
    first_page: Range<u64>,
}

impl HalfARecord {
    /// The one that begins at `lsn` in `segment`, if it goes on past its page. A
    /// segment used before can have old bytes there: they do not go on, but for
    /// those on its last page, of which nothing says so.
    async fn at(segment: PathBuf, layout: Layout, lsn: u64) -> Result<Option<Self>> {
        let at = lsn % layout.segment;
        let page_ends = at - at % PAGE + PAGE;
        let begins = match at {
            0 => FIRST_HEADER,
            at if at.is_multiple_of(PAGE) => at + HEADER,
            at => at,
        };
        // A record begins with its length.
        let mut length = [0; 4];
        let mut file = match File::open(&segment).await {
            // The WAL ends with the segment before.
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            file => file?,
        };
        file.seek(SeekFrom::Start(begins)).await?;
        file.read_exact(&mut length).await?;
        let goes_on =
            page_ends == layout.segment || reaches(&segment, lsn - at + page_ends).await?;
        Ok((length != [0; 4] && goes_on).then_some(Self {
            segment,
            first_page: begins..page_ends,
        }))
    }

    /// Have no record begin there. No server may run on this directory.
    ///
    /// # Errors
    /// The segment could not be written.
    pub(super) async fn remove(self) -> Result<()> {
        let Range { start, end } = self.first_page;
        let nothing = vec![0; usize::try_from(end - start).map_err(std::io::Error::other)?];
        let mut segment = OpenOptions::new().write(true).open(&self.segment).await?;
        segment.seek(SeekFrom::Start(start)).await?;
        segment.write_all(&nothing).await?;
        segment.sync_all().await?;
        Ok(())
    }
}

impl Supervisor {
    /// The one that stands where this node's WAL ends, if that is where the
    /// history of `leader` left its timeline: nobody has the rest of it. A node
    /// knows its end once it has replayed every whole record it holds. One that
    /// streams from `leader` gets what there is.
    ///
    /// # Errors
    /// A question was not answered, and a node that followed `leader` with one
    /// could wait for ever.
    pub(super) async fn half_a_record(&self, leader: SocketAddr) -> Result<Option<HalfARecord>> {
        if self.timeline_received_from(leader).await.is_some() {
            return Ok(None);
        }
        let unread = |what: &str| Error::Postgres(format!("cannot read {what}"));
        let ours = self.own_history().await;
        let end = ours
            .ok_or_else(|| unread("where this node's WAL ends"))?
            .end;
        let leaders = self.history_of(leader).await;
        let leaders = leaders.ok_or_else(|| unread("the leader's history"))?;
        if leaders.end.timeline == end.timeline || leaders.until(end.timeline) != Some(end) {
            return Ok(None);
        }
        let layout = Layout::parse(&self.controldata().await?);
        let layout = layout.ok_or_else(|| unread("how this node lays out its WAL"))?;
        let name = layout.file_name(end.timeline, end.lsn / layout.segment);
        let segment = self.config.pg_data_dir.join("pg_wal").join(name);
        HalfARecord::at(segment, layout, end.lsn).await
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    const LAYOUT: Layout = Layout {
        segment: 1 << 20,
        page: PAGE,
    };

    /// A segment whose pages before `written` have a header and bytes that are
    /// not zero.
    fn segment(number: u64, written: u64) -> Vec<u8> {
        let mut bytes = vec![0; 1 << 20];
        for page in (0..written).step_by(8_192) {
            let at = usize::try_from(page).unwrap();
            bytes[at..at + 8_192].fill(7);
            let address = number * LAYOUT.segment + page;
            bytes[at + 8..at + 16].copy_from_slice(&address.to_ne_bytes());
        }
        bytes
    }

    /// Once removed it is there no more, or a standby would be restarted for
    /// ever. What comes before it stays as it was.
    #[tokio::test]
    async fn half_a_record_is_removed_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("segment");
        let last_page = LAYOUT.segment - PAGE;
        for (at, begins) in [
            (PAGE + 800, PAGE + 800),
            (PAGE, PAGE + 24),
            (0, 40),
            (last_page + 800, last_page + 800),
        ] {
            let before = segment(5, LAYOUT.segment);
            std::fs::write(&path, &before).unwrap();
            let look = || HalfARecord::at(path.clone(), LAYOUT, 5 * LAYOUT.segment + at);
            let half = look().await.unwrap();
            half.unwrap().remove().await.unwrap();

            let after = std::fs::read(&path).unwrap();
            let begins = usize::try_from(begins).unwrap();
            let page_ends = usize::try_from(at - at % PAGE + PAGE).unwrap();
            assert_eq!(after[..begins], before[..begins]);
            assert!(after[begins..page_ends].iter().all(|byte| *byte == 0));
            assert_eq!(after[page_ends..], before[page_ends..]);
            assert_eq!(look().await.unwrap(), None);
        }
    }

    /// Nor does what a segment held in its last use, or the end of all WAL.
    #[tokio::test]
    async fn what_does_not_go_on_is_no_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("segment");
        let at = PAGE + 800;
        for (bytes, number) in [
            (segment(3, LAYOUT.segment), 5),
            (segment(5, 2 * PAGE), 5),
            (segment(5, PAGE), 5),
        ] {
            std::fs::write(&path, bytes).unwrap();
            let half = HalfARecord::at(path.clone(), LAYOUT, number * LAYOUT.segment + at);
            assert_eq!(half.await.unwrap(), None);
        }
        let missing = HalfARecord::at(dir.path().join("none"), LAYOUT, at);
        assert_eq!(missing.await.unwrap(), None);
    }
}
