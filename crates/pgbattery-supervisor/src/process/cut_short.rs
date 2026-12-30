//! A timeline this standby began to receive and never reached.
//!
//! A walreceiver writes a new timeline from the start of the segment it forks
//! in. Cut off before the fork, it leaves a file that recovery prefers to the
//! parent timeline's, which holds all of that WAL. Recovery never turns back to
//! the parent. It refuses the directory where the file stops, and if it begins
//! behind that, it waits for a primary and takes no session.

use std::collections::BTreeMap;
use std::io::{self, SeekFrom};
use std::path::Path;

use pgbattery_core::{Error, Result, WalEnd, parse_hex32};
use tokio::fs::{self, File};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

use super::Supervisor;
use super::standing::WalHistory;
use super::timelines::history_file_name;

/// `XLOG_BLCKSZ` as every package builds it.
pub(super) const PAGE: u64 = 8_192;

fn unread(path: &Path) -> impl FnOnce(io::Error) -> Error {
    let path = path.display().to_string();
    move |e| Error::Postgres(format!("cannot read {path}: {e}"))
}

/// Whether a WAL segment was written as far as `lsn`: a page names its own
/// address, eight bytes in. One that is not there or ends before was not.
pub(super) async fn reaches(segment: &Path, lsn: u64) -> Result<bool> {
    let page = lsn - lsn % PAGE;
    let header = async {
        let mut segment = File::open(segment).await?;
        let size = segment.metadata().await?.len().max(PAGE);
        segment.seek(SeekFrom::Start(page % size)).await?;
        let mut header = [0; 16];
        segment.read_exact(&mut header).await?;
        io::Result::Ok(header)
    };
    match header.await {
        Ok(header) => Ok(header[8..] == page.to_ne_bytes()),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof
            ) =>
        {
            Ok(false)
        }
        Err(e) => Err(unread(segment)(e)),
    }
}

/// The oldest WAL segment in `pg_wal` of each timeline: its name after the
/// timeline's.
async fn first_segments(pg_wal: &Path) -> io::Result<BTreeMap<u32, String>> {
    let mut first: BTreeMap<u32, String> = BTreeMap::new();
    let mut entries = fs::read_dir(pg_wal).await?;
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let parts = name.to_str().and_then(|name| name.split_at_checked(8));
        let Some((timeline, segment)) = parts.filter(|(_, segment)| segment.len() == 16) else {
            continue;
        };
        if let Some(timeline) = parse_hex32(timeline) {
            let oldest = first.entry(timeline).or_insert_with(|| segment.to_owned());
            if segment < oldest.as_str() {
                segment.clone_into(oldest);
            }
        }
    }
    Ok(first)
}

impl Supervisor {
    /// Remove the start of a timeline that is shown to stop short of its fork,
    /// where the parent's file reaches that: all it holds is a copy then.
    ///
    /// A clone would throw the parent's away too, and with it writes that a
    /// leader elected without this node may lack.
    ///
    /// # Errors
    /// `pg_wal` could not be read, or a file not removed.
    pub(super) async fn remove_timelines_cut_short(&self) -> Result<()> {
        let pg_wal = self.config.pg_data_dir.join("pg_wal");
        if !fs::try_exists(&pg_wal).await? {
            // `PostgreSQL` refuses the directory, which has it rebuilt.
            return Ok(());
        }
        let first = first_segments(&pg_wal).await;
        for (timeline, segment) in first.map_err(unread(&pg_wal))? {
            let history = pg_wal.join(history_file_name(timeline));
            let history = match fs::read_to_string(&history).await {
                // Timeline 1 has none.
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                read => read.map_err(unread(&history))?,
            };
            let begun = WalEnd { timeline, lsn: 0 };
            let left = WalHistory::ending_at(begun, &history).and_then(|mut way| way.left.pop());
            let Some(fork) = left else {
                continue;
            };
            let file = |timeline: u32| pg_wal.join(format!("{timeline:08X}{segment}"));
            let cut_short = !reaches(&file(timeline), fork.lsn).await?
                && reaches(&file(fork.timeline), fork.lsn - 1).await?;
            if cut_short {
                fs::remove_file(file(timeline)).await?;
                metrics::counter!("pgbattery_timelines_cut_short").increment(1);
                tracing::warn!(
                    timeline,
                    ?fork,
                    "Removed the start of a timeline this standby never reached"
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    const REFUSAL: &str = "FATAL:  could not locate a valid checkpoint record";
    const SEGMENT: u64 = 1 << 20;
    const FORK: u64 = 0x0838_E5F8;

    /// A segment of 1 MB with every page before `end` written.
    fn segment(end: u64) -> Vec<u8> {
        let start = FORK - FORK % SEGMENT;
        let mut bytes = Vec::new();
        for page in (start..start + SEGMENT).step_by(8_192) {
            let mut written = vec![0; 8_192];
            if page < end {
                written[8..16].copy_from_slice(&page.to_ne_bytes());
            }
            bytes.extend(written);
        }
        bytes
    }

    /// Timeline 7 in `data`, forked from 6 at `FORK`, with its own first
    /// segment written up to `ours` and the parent's, if any, up to `parents`.
    /// Returns the path of the former.
    fn forked(data: &Path, ours: u64, parents: Option<u64>) -> std::path::PathBuf {
        let pg_wal = data.join("pg_wal");
        std::fs::create_dir(&pg_wal).unwrap();
        std::fs::write(
            pg_wal.join("00000007.history"),
            "5\t0/7000000\tno recovery target specified\n\n\
             6\t0/838E5F8\tno recovery target specified\n",
        )
        .unwrap();
        if let Some(end) = parents {
            std::fs::write(pg_wal.join("000000060000000000000083"), segment(end)).unwrap();
        }
        let file = pg_wal.join("000000070000000000000083");
        std::fs::write(&file, segment(ours)).unwrap();
        file
    }

    /// Only a file that ends before the fork goes, and only when the parent's
    /// has everything up to there.
    #[tokio::test]
    async fn only_a_copy_of_the_parent_timeline_is_removed() {
        for (ours, parents, removed) in [
            (FORK - 100_000, Some(FORK), true),
            (FORK - 100_000, Some(FORK - 100_000), false),
            (FORK - 100_000, None, false),
            (FORK, Some(FORK), false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let supervisor = super::super::fakes::supervisor_running(dir.path(), &[]);
            let file = forked(&dir.path().join("data"), ours, parents);
            // It was sent on, and holds the later segments too.
            let later = file.with_file_name("000000070000000000000084");
            std::fs::write(&later, segment(0)).unwrap();

            supervisor.remove_timelines_cut_short().await.unwrap();
            assert_eq!(file.exists(), !removed, "{ours:X} {parents:X?}");
            assert!(later.exists());
        }
    }

    /// The start is tried again: a refusal would have the directory cloned
    /// unjudged. Its error names the file.
    #[tokio::test]
    async fn a_file_that_cannot_be_read_is_no_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let programs = [("pg_controldata", "exit 1")];
        let mut supervisor = super::super::fakes::supervisor_running(dir.path(), &programs);
        let data = dir.path().join("data");
        let file = forked(&data, FORK, None);
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).unwrap();
        for file in ["PG_VERSION", "postgresql.conf", "pg_hba.conf"] {
            std::fs::write(data.join(file), "").unwrap();
        }

        let started = supervisor.start().await;
        let Err(Error::Postgres(told)) = started else {
            panic!("not an error to try again over: {started:?}");
        };
        assert!(told.contains("000000070000000000000083"), "{told}");
    }

    /// Opened as a primary even once, the directory would have records of its
    /// own past the WAL it held.
    #[tokio::test]
    async fn a_crashed_primary_is_a_standby_when_its_timeline_is_repaired() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let file = data.join("pg_wal/000000070000000000000083");
        let (signal, starts) = (data.join("standby.signal"), dir.path().join("starts"));
        // It says what it is started as, and is refused.
        let postgres = format!(
            "case \"$*\" in *' -C '*) exit 0 ;; esac\n\
             cat '{signal}' >> '{starts}' 2> /dev/null || echo 'a primary' >> '{starts}'\n\
             echo '{REFUSAL}' >&2; exit 1",
            signal = signal.display(),
            starts = starts.display(),
        );
        let mut supervisor = super::super::fakes::supervisor_running(
            dir.path(),
            &[
                ("postgres", &postgres),
                ("pg_isready", "exit 2"),
                ("pg_ctl", "exit 0"),
                (
                    "pg_controldata",
                    "printf 'Database cluster state:               in production\\n\
                     Latest checkpoint'\\''s REDO location:    0/8300028\\n\
                     Latest checkpoint'\\''s TimeLineID:       6\\n\
                     WAL block size:                       8192\\n\
                     Bytes per WAL segment:                16777216\\n'",
                ),
            ],
        );
        assert_eq!(forked(&data, FORK - 100_000, Some(FORK)), file);
        for name in ["PG_VERSION", "postgresql.conf", "pg_hba.conf"] {
            std::fs::write(data.join(name), "").unwrap();
        }

        let started = supervisor.start().await;
        assert!(
            matches!(&started, Err(Error::PostgresRefusedToOpen(over)) if over.contains(REFUSAL)),
            "{started:?}"
        );
        assert!(!file.exists());
        assert_eq!(
            std::fs::read_to_string(&starts).unwrap(),
            "crashed as a primary\n"
        );
    }
}
