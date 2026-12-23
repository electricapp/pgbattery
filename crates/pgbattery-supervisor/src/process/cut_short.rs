//! A timeline this standby began to receive and never reached.
//!
//! A walreceiver writes a new timeline from the start of the segment it forks
//! in. Cut off before the fork, it leaves a file that recovery prefers to the
//! parent timeline's, which holds all of that WAL. Recovery stops where the
//! file does and never turns back to the parent, so every start fails alike.

use std::io::{self, SeekFrom};
use std::path::Path;

use pgbattery_core::{Error, Result, WalEnd};
use tokio::fs::{self, File};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

use super::Supervisor;
use super::standing::WalHistory;
use super::timelines::history_file_name;

/// `XLOG_BLCKSZ` as every package builds it.
const PAGE: u64 = 8_192;

/// The timeline of that file, from recovery's refusal to turn back.
fn timeline_refused_over(refusal: &str) -> Option<u32> {
    let (_, timeline) = refusal.split_once("previous recovered WAL file came from timeline ")?;
    let digits = timeline.split(|c: char| !c.is_ascii_digit()).next()?;
    digits.parse().ok()
}

fn unread(path: &Path) -> impl FnOnce(io::Error) -> Error {
    let path = path.display().to_string();
    move |e| Error::Postgres(format!("cannot read {path}: {e}"))
}

/// Whether a WAL segment was written as far as `lsn`: a page names its own
/// address, eight bytes in.
async fn reaches(segment: &Path, lsn: u64) -> io::Result<bool> {
    let page = lsn - lsn % PAGE;
    let mut segment = File::open(segment).await?;
    let size = segment.metadata().await?.len().max(PAGE);
    segment.seek(SeekFrom::Start(page % size)).await?;
    let mut header = [0; 16];
    segment.read_exact(&mut header).await?;
    Ok(header[8..] == page.to_ne_bytes())
}

/// The name of the oldest WAL segment of `timeline` in `pg_wal`.
async fn first_segment_of(pg_wal: &Path, timeline: u32) -> io::Result<Option<String>> {
    let prefix = format!("{timeline:08X}");
    let mut first: Option<String> = None;
    let mut entries = fs::read_dir(pg_wal).await?;
    while let Some(entry) = entries.next_entry().await? {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let is_segment = name.len() == 24 && name.starts_with(&prefix);
        if is_segment && first.as_ref().is_none_or(|first| name < *first) {
            first = Some(name);
        }
    }
    Ok(first)
}

impl Supervisor {
    /// Remove the file `refusal` is about, once it is shown to stop short of
    /// the fork and the parent timeline's to reach it: then all it holds is a
    /// copy. Returns whether it did.
    ///
    /// A clone would throw the parent's away too, and with it writes that a
    /// leader elected without this node may lack.
    ///
    /// # Errors
    /// `pg_wal` could not be read, or the file not removed.
    pub(super) async fn remove_timeline_cut_short(&self, refusal: &str) -> Result<bool> {
        let Some(timeline) = timeline_refused_over(refusal) else {
            return Ok(false);
        };
        let pg_wal = self.config.pg_data_dir.join("pg_wal");
        let history = pg_wal.join(history_file_name(timeline));
        let history = fs::read_to_string(&history)
            .await
            .map_err(unread(&history))?;
        let begun = WalEnd { timeline, lsn: 0 };
        let left =
            WalHistory::ending_at(begun, &history).and_then(|mut history| history.left.pop());
        let first = first_segment_of(&pg_wal, timeline).await;
        let (Some(fork), Some(name)) = (left, first.map_err(unread(&pg_wal))?) else {
            return Ok(false);
        };
        let segment = pg_wal.join(&name);
        let reached = reaches(&segment, fork.lsn).await;
        if reached.map_err(unread(&segment))? {
            return Ok(false);
        }
        let parent = pg_wal.join(format!("{:08X}{}", fork.timeline, &name[8..]));
        match reaches(&parent, fork.lsn - 1).await {
            Ok(true) => {}
            Ok(false) => return Ok(false),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(unread(&parent)(e)),
        }
        fs::remove_file(&segment).await?;
        metrics::counter!("pgbattery_timelines_cut_short").increment(1);
        tracing::warn!(
            %name,
            ?fork,
            "Removed the start of a timeline this standby never reached"
        );
        Ok(true)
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

    const REFUSAL: &str = "2026-12-24 03:44:37.852 UTC [7270] FATAL:  according to history file, \
        WAL location 0/835FEE8 belongs to timeline 6, but previous recovered WAL file came from \
        timeline 7";
    const FOR_GOOD: &str = "FATAL:  could not locate a valid checkpoint record";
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

    #[test]
    fn a_refusal_names_the_timeline_that_was_cut_short() {
        assert_eq!(timeline_refused_over(REFUSAL), Some(7));
        assert_eq!(
            timeline_refused_over(&format!("not opened: {REFUSAL} (code 1)")),
            Some(7)
        );
        assert_eq!(
            timeline_refused_over("requested timeline 7 is not a child of this server's history"),
            None
        );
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

            let done = supervisor.remove_timeline_cut_short(REFUSAL).await.unwrap();
            assert_eq!(done, removed, "{ours:X} {parents:X?}");
            assert_eq!(file.exists(), !removed);
        }
    }

    /// It is tried again and not cloned, and the error says both what recovery
    /// refused and why nothing was done about it.
    #[tokio::test]
    async fn a_file_that_cannot_be_judged_is_told_with_the_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let mut supervisor = super::super::fakes::supervisor_running(
            dir.path(),
            &[
                ("postgres", &format!("echo '{REFUSAL}' >&2; exit 1")),
                ("pg_isready", "exit 2"),
                ("pg_ctl", "exit 0"),
            ],
        );
        let data = dir.path().join("data");
        std::fs::create_dir(data.join("pg_wal")).unwrap();
        for file in ["PG_VERSION", "postgresql.conf", "pg_hba.conf"] {
            std::fs::write(data.join(file), "").unwrap();
        }

        let started = supervisor.start().await;
        let Err(Error::Postgres(told)) = started else {
            panic!("not an error to try again over: {started:?}");
        };
        assert!(told.contains("came from timeline 7"), "{told}");
        assert!(told.contains("00000007.history"), "{told}");
    }

    /// Opened as a primary even once, the directory would have records of its
    /// own past the WAL it held.
    #[tokio::test]
    async fn a_crashed_primary_is_a_standby_before_its_timeline_is_repaired_and_after() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let file = data.join("pg_wal/000000070000000000000083");
        let (signal, starts) = (data.join("standby.signal"), dir.path().join("starts"));
        // Each start says what it is started as, and is refused: for the file
        // while that is there, and then for good.
        let postgres = format!(
            "case \"$*\" in *' -C '*) exit 0 ;; esac\n\
             cat '{signal}' >> '{starts}' 2> /dev/null || echo 'a primary' >> '{starts}'\n\
             if [ -e '{file}' ]; then echo '{REFUSAL}' >&2; else echo '{FOR_GOOD}' >&2; fi\n\
             exit 1",
            signal = signal.display(),
            starts = starts.display(),
            file = file.display(),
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
                     Latest checkpoint'\\''s TimeLineID:       6\\n'",
                ),
            ],
        );
        assert_eq!(forked(&data, FORK - 100_000, Some(FORK)), file);
        for name in ["PG_VERSION", "postgresql.conf", "pg_hba.conf"] {
            std::fs::write(data.join(name), "").unwrap();
        }

        let started = supervisor.start().await;
        assert!(
            matches!(&started, Err(Error::PostgresRefusedToOpen(over)) if over.contains(FOR_GOOD)),
            "{started:?}"
        );
        assert!(!file.exists());
        assert_eq!(
            std::fs::read_to_string(&starts).unwrap(),
            "crashed as a primary\n".repeat(2)
        );
    }
}
