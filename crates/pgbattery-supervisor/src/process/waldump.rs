//! Where the WAL of a stopped server ends, as `pg_waldump` finds it.
//!
//! Recovery ends at the first record it cannot read and says nothing, whether
//! that is the end or a disk lost the rest. `pg_waldump` reads the same files and
//! says how far it got, from `PostgreSQL` 15 on.

use std::io;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::Duration;

use pgbattery_core::{WalEnd, format_lsn, parse_lsn};
use tokio::process::Command;

use super::Supervisor;
use super::controldata::Checkpoint;
use super::padding::Layout;
use super::standing::WalHistory;
use crate::program;

/// How long recovery may take, and whatever else reads the same WAL.
pub(super) const RECOVERY_BUDGET: Duration = Duration::from_mins(10);

/// What a file name gets in addition as a promotion with archiving on leaves
/// that file unfinished.
const RENAMED: &str = ".partial";

/// The WAL files of one timeline, by the names they were written under.
pub(super) struct WalFiles {
    timeline: u32,
    dir: PathBuf,
    /// `dir` has links to them, for as long as this lives.
    linked: bool,
}

impl WalFiles {
    pub(super) fn of(timeline: u32, data: &Path) -> io::Result<Self> {
        let pg_wal = data.join("pg_wal");
        let named = format!("{timeline:08X}");
        let mut files = Vec::new();
        for file in std::fs::read_dir(&pg_wal)? {
            let file = file?;
            if let Some(name) = file.file_name().to_str()
                && name.starts_with(&named)
            {
                files.push((name.to_owned(), file.path()));
            }
        }
        if !files.iter().any(|(name, _)| name.ends_with(RENAMED)) {
            return Ok(Self {
                timeline,
                dir: pg_wal,
                linked: false,
            });
        }
        // One left by a process that died here.
        let dir = data.join("pgbattery.waldump");
        match std::fs::remove_dir_all(&dir) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            Ok(()) | Err(_) => {}
        }
        std::fs::create_dir(&dir)?;
        let linked = Self {
            timeline,
            dir,
            linked: true,
        };
        // A whole one goes before one left unfinished.
        files.sort();
        for (name, path) in files {
            let link = linked.dir.join(name.trim_end_matches(RENAMED));
            match std::os::unix::fs::symlink(path, link) {
                Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e),
                Ok(()) | Err(_) => {}
            }
        }
        Ok(linked)
    }

    /// How far they go on from `start` with no page missing, which is as far as
    /// recovery looks.
    fn until(&self, layout: Layout, start: u64) -> io::Result<u64> {
        let mut number = start / layout.segment;
        loop {
            let file = self.dir.join(layout.file_name(self.timeline, number));
            let there = match std::fs::metadata(file) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
                file => file?.len() / layout.page * layout.page,
            };
            if there < layout.segment {
                return Ok(start.max(number * layout.segment + there));
            }
            number += 1;
        }
    }

    /// What `pg_waldump` says of them from `start` on.
    pub(super) async fn dump(
        &self,
        bin: &Path,
        start: u64,
        options: &[&str],
    ) -> io::Result<Output> {
        let mut waldump = Command::new(bin.join("pg_waldump"));
        waldump
            .env("LC_ALL", "C")
            .args(["-t", &self.timeline.to_string(), "-s", &format_lsn(start)])
            .args(options)
            .arg("-p")
            .arg(&self.dir);
        program::output(&mut waldump).await
    }

    /// Where the WAL in them ends, read from `start` on: there, if nothing is.
    async fn end(&self, bin: &Path, layout: Layout, start: u64) -> io::Result<u64> {
        // It gives up without a word on what it read where a file is missing,
        // unless told to stop before.
        let until = self.until(layout, start)?;
        if until == start {
            return Ok(start);
        }
        let options = ["--stats", "-e", &format_lsn(until)];
        let dumped = self.dump(bin, start, &options).await?;
        let read = String::from_utf8_lossy(&dumped.stdout);
        if let Some(end) = read.lines().find_map(end_of_stats) {
            return Ok(end);
        }
        let why = String::from_utf8_lossy(&dumped.stderr);
        if dumped.status.success() || why.contains("could not find a valid record after") {
            return Ok(start);
        }
        Err(io::Error::other(why.into_owned()))
    }
}

impl Drop for WalFiles {
    fn drop(&mut self) {
        if self.linked
            && let Err(e) = std::fs::remove_dir_all(&self.dir)
        {
            tracing::warn!(error = %e, dir = %self.dir.display(), "Could not remove links to WAL");
        }
    }
}

/// The end of the WAL, from the line in which `pg_waldump --stats` says what it
/// read: "WAL statistics between 0/1772778 and 0/178DFB8:".
fn end_of_stats(line: &str) -> Option<u64> {
    let range = line.strip_prefix("WAL statistics between ")?;
    let (_, end) = range.strip_suffix(':')?.split_once(" and ")?;
    parse_lsn(end)
}

impl Supervisor {
    /// Where the WAL ends that is here on `timeline`, read from `start` on:
    /// there, if nothing is. `None` if it could not be read.
    pub(super) async fn wal_ends(&self, layout: Layout, timeline: u32, start: u64) -> Option<u64> {
        let (bin, data) = (&self.config.pg_bin_dir, &self.config.pg_data_dir);
        let read = async { WalFiles::of(timeline, data)?.end(bin, layout, start).await };
        let read = tokio::time::timeout(RECOVERY_BUDGET, read).await;
        read.unwrap_or_else(|e| Err(e.into()))
            .inspect_err(|e| tracing::warn!(error = %e, timeline, "Could not read the WAL here"))
            .ok()
    }

    /// Where recovery from the `last` checkpoint will find that the WAL ends;
    /// `None` if it could not be read. Past a promotion that no checkpoint
    /// followed it goes on in another timeline's files, from where that began.
    pub(super) async fn end_of_wal(&self, last: &Checkpoint) -> Option<WalEnd> {
        let own = last.timeline;
        let newest = self.newest_timeline_history().await.ok()?.max(own);
        let nowhere = WalEnd {
            timeline: newest,
            lsn: u64::MAX,
        };
        let way = WalHistory::to(nowhere, &self.config.pg_data_dir).await?;
        let (mut start, mut end) = (last.redo, None);
        for left in way.left.iter().chain([&way.end]) {
            let timeline = left.timeline;
            if timeline < own {
                continue;
            }
            let lsn = self.wal_ends(last.layout, timeline, start).await?;
            if end.is_none() || lsn > start {
                let lsn = lsn.min(left.lsn);
                end = Some(WalEnd { timeline, lsn });
            }
            if lsn < left.lsn {
                break;
            }
            start = left.lsn;
        }
        end
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;
    use crate::process::fakes::{LAYOUT, supervisor_running, wal_file};

    #[test]
    fn a_file_that_a_promotion_renamed_is_read_by_its_old_name() {
        let dir = tempfile::tempdir().unwrap();
        let pg_wal = dir.path().join("pg_wal");
        std::fs::create_dir(&pg_wal).unwrap();
        let write = |name: &str| std::fs::write(pg_wal.join(name), name).unwrap();
        write("000000010000000000000001");
        write("000000020000000000000002");
        assert_eq!(WalFiles::of(1, dir.path()).unwrap().dir, pg_wal);

        write("000000010000000000000002.partial");
        write("000000010000000000000001.partial");
        // One that died left something.
        std::fs::create_dir(dir.path().join("pgbattery.waldump")).unwrap();
        assert_eq!(WalFiles::of(2, dir.path()).unwrap().dir, pg_wal);
        let files = WalFiles::of(1, dir.path()).unwrap();
        let there = files.dir.clone();
        let read = |name: &str| std::fs::read_to_string(there.join(name)).unwrap();
        let whole = "000000010000000000000001";
        assert_eq!(read(whole), whole, "the whole one");
        let renamed = "000000010000000000000002";
        assert_eq!(read(renamed), format!("{renamed}.partial"));
        assert_eq!(std::fs::read_dir(&there).unwrap().count(), 2);
        drop(files);
        assert!(!there.exists());
        assert!(pg_wal.join(whole).exists());
    }

    /// `pg_waldump` is asked no further than recovery looks: it says nothing at
    /// all where a file is missing.
    #[test]
    fn wal_is_read_up_to_the_first_page_that_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let pg_wal = dir.path().join("pg_wal");
        std::fs::create_dir(&pg_wal).unwrap();
        let (segment, start) = (LAYOUT.segment, 3 * LAYOUT.segment + 0x28);
        let until = || {
            let files = WalFiles::of(1, dir.path()).unwrap();
            files.until(LAYOUT, start).unwrap()
        };
        assert_eq!(until(), start, "nothing is there");
        for number in [3, 4, 6] {
            wal_file(dir.path(), 1, number);
        }
        assert_eq!(until(), 5 * segment);
        let cut = pg_wal.join(LAYOUT.file_name(1, 5));
        let cut = std::fs::File::create(cut).unwrap();
        cut.set_len(3 * LAYOUT.page + 100).unwrap();
        assert_eq!(until(), 5 * segment + 3 * LAYOUT.page);
    }

    /// The WAL goes over to timeline 2 at 0/5000000. Where nothing is there it
    /// ends at the fork, and where that cannot be read nobody can tell.
    #[tokio::test]
    async fn what_cannot_be_read_is_not_taken_for_the_end() {
        let ends = |lsn| Some(WalEnd { timeline: 1, lsn });
        for (second, found) in [
            ("could not find a valid record after 0/5000000", {
                ends(0x0500_0000)
            }),
            ("could not open file \"000000020000000000000005\"", None),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let waldump = format!(
                "case \"$*\" in\n\
                 '-t 1 -s 0/3000028 --stats -e 0/5000000 '*)\n\
                 echo 'WAL statistics between 0/3000028 and 0/5000000:' ;;\n\
                 *) echo 'pg_waldump: error: {second}' >&2; exit 1 ;;\n\
                 esac"
            );
            let supervisor = supervisor_running(dir.path(), &[("pg_waldump", &waldump)]);
            let data = &supervisor.config.pg_data_dir;
            std::fs::create_dir(data.join("pg_wal")).unwrap();
            for (timeline, number) in [(1, 3), (1, 4), (2, 5)] {
                wal_file(data, timeline, number);
            }
            let history = data.join("pg_wal/00000002.history");
            std::fs::write(history, "1\t0/5000000\treason\n").unwrap();
            let last = Checkpoint {
                shut_down: false,
                redo: 0x0300_0028,
                timeline: 1,
                layout: LAYOUT,
            };
            assert_eq!(supervisor.end_of_wal(&last).await, found, "{second}");
        }
    }
}
