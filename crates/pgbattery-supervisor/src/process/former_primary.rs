//! How a primary that did not stop cleanly comes back: as a standby of nobody.
//!
//! Crash recovery ends at the first record it cannot read, as it does at the
//! end of the log, and says nothing. A primary then writes records of its own
//! in that place, 176 bytes by the time it is up: more than the last commit
//! took. A node that lost WAL would say it holds all of it, and lead in place of
//! those that do. A standby writes nothing, so its position is what it holds.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use pgbattery_core::{Error, GaveWayTo, GivenUp, ReplicationSlot, Result, WalEnd, parse_lsn};
use tokio::fs;
use tokio::process::Command;

use super::Supervisor;
use super::config_files::without_upstream;
use super::controldata::{Checkpoint, read_last_checkpoint};
use super::postmaster::data_directory_fault;
use crate::program;

/// How long recovery may take, and whatever else reads the same WAL.
const RECOVERY_BUDGET: Duration = Duration::from_mins(10);

/// What `standby.signal` holds while this node has followed nobody since it
/// crashed as a primary. `PostgreSQL` only looks whether the file exists.
const CRASHED_AS_PRIMARY: &[u8] = b"crashed as a primary\n";

impl Supervisor {
    /// Have the next start of a primary that did not stop cleanly be a
    /// standby's, following nobody. It leads again by a promotion.
    ///
    /// One that shut down wrote its last record itself and recovers nothing, so
    /// it stays what it was: a restarted leader, a new cluster, a server that
    /// `pg_upgrade` just made. Its control file says so. One that names no
    /// checkpoint does not, and a standby is safe whatever stopped it.
    ///
    /// One that could not serve as a standby recovers in place first. The
    /// checkpoint it ends with tells the standby that nothing was running, and
    /// hides where the WAL ended, so that is on record before.
    ///
    /// # Errors
    /// Nobody said how the last server stopped, or the directory could not be
    /// made a standby's.
    pub(super) async fn hold_crashed_primary_in_recovery(&self) -> Result<()> {
        let (bin, data) = (&self.config.pg_bin_dir, &self.config.pg_data_dir);
        let signal = data.join("standby.signal");
        if signal.exists() {
            return Ok(());
        }
        let last = read_last_checkpoint(bin, data).await?;
        // On record already, it died on its way through here.
        let ended = self.recovered_from().await?;
        if last.as_ref().is_some_and(|last| last.shut_down) && ended.is_none() {
            return Ok(());
        }
        if let Some(last) = last.filter(|last| !last.shut_down)
            && (ended.is_some() || !standby_would_serve(bin, data, &last).await)
        {
            let ended = match ended {
                Some(ended) => Some(ended),
                None => self.end_of_wal(&last).await,
            };
            metrics::counter!("pgbattery_crashed_primary_recovered_in_place").increment(1);
            tracing::warn!(
                ?ended,
                "This primary did not stop cleanly, and a transaction with more than 64 \
                 subtransactions keeps it from serving as a standby: recovering it in place first"
            );
            // A node that gave up more than it has says that already.
            if let Some(end) = ended
                && self.on_record().await?.is_none()
            {
                let to = GaveWayTo::Recovery;
                self.set_record(Some(GivenUp { end, to })).await?;
            }
            self.turn_standbys_away().await?;
            self.recover_in_place().await?;
        }
        tracing::warn!("This primary did not stop cleanly: starting it as a standby");
        self.rewrite_auto_conf(without_upstream).await?;
        self.write_file_durably(&signal, CRASHED_AS_PRIMARY).await
    }

    /// Where recovery will find that the WAL ends, as `pg_waldump` finds it
    /// from 15 on; `None` if it cannot say. Past a promotion that no checkpoint
    /// followed, the WAL goes on in another timeline's files.
    async fn end_of_wal(&self, last: &Checkpoint) -> Option<WalEnd> {
        let timeline = last.timeline.parse().ok()?;
        if self.newest_timeline_history().await.ok()? > timeline {
            return None;
        }
        let lsn = self.wal_ends(&last.timeline, &last.redo).await?;
        Some(WalEnd { timeline, lsn })
    }

    /// Where the WAL ends that is here on `timeline`, read from `start` on;
    /// `None` if `pg_waldump` cannot say.
    pub(super) async fn wal_ends(&self, timeline: &str, start: &str) -> Option<u64> {
        let (bin, data) = (&self.config.pg_bin_dir, &self.config.pg_data_dir);
        let dumped = waldump_from(bin, data, (timeline, start), &["--stats"]);
        let dumped = tokio::time::timeout(RECOVERY_BUDGET, dumped).await;
        dumped.ok()??.lines().find_map(end_of_stats)
    }

    /// Drop the slots of this node's standbys. Each reconnects by itself, asks
    /// for the segment it is in, and would write what recovery put there over a
    /// commit that this node lost. Without its slot it is turned away until this
    /// node leads again, on a timeline of its own.
    async fn turn_standbys_away(&self) -> Result<()> {
        let slots = self.config.pg_data_dir.join("pg_replslot");
        if !fs::try_exists(&slots).await? {
            return Ok(());
        }
        let mut entries = fs::read_dir(&slots).await?;
        while let Some(slot) = entries.next_entry().await? {
            let name = slot.file_name();
            if name.to_string_lossy().parse::<ReplicationSlot>().is_ok() {
                fs::remove_dir_all(slot.path()).await?;
            }
        }
        fs::File::open(&slots).await?.sync_all().await?;
        Ok(())
    }

    /// Run crash recovery and shut down, on a server that takes no connection.
    async fn recover_in_place(&self) -> Result<()> {
        let mut recovery = Command::new(self.config.pg_bin_dir.join("postgres"));
        recovery
            .env("LC_ALL", "C")
            .args(["--single", "-D"])
            .arg(&self.config.pg_data_dir)
            .arg("template1")
            .stdin(Stdio::null());
        let recovery = program::output(&mut recovery);
        let recovery = tokio::time::timeout(RECOVERY_BUDGET, recovery).await;
        let recovery = recovery
            .map_err(|_| Error::Postgres("recovery in place exceeded its budget".to_string()))??;
        if recovery.status.success() {
            return Ok(());
        }
        let log = String::from_utf8_lossy(&recovery.stderr);
        if let Some(refusal) = log.lines().find(|line| data_directory_fault(line)) {
            return Err(Error::PostgresRefusedToOpen(refusal.to_string()));
        }
        Err(Error::Postgres(format!("recovery in place failed: {log}")))
    }

    /// Have the next start be a standby's. One that crashed as a primary has
    /// followed nobody since, and its file goes on saying so.
    pub(super) async fn keep_standby_signal(&self) -> Result<()> {
        if self.crashed_as_primary().await {
            return Ok(());
        }
        self.ensure_standby_signal().await
    }

    /// Whether this standby was a primary, crashed, and has followed nobody
    /// since. Ends with the promotion, rewind, clone or re-point that comes
    /// next, all of which replace or remove the file.
    pub(super) async fn crashed_as_primary(&self) -> bool {
        is_marked_crashed(&self.config.pg_data_dir).await
    }
}

/// [`Supervisor::crashed_as_primary`] of the directory `data`.
pub(super) async fn is_marked_crashed(data: &Path) -> bool {
    let signal = fs::read(data.join("standby.signal")).await;
    signal.is_ok_and(|text| text == CRASHED_AS_PRIMARY)
}

/// Whether a standby started on this directory would take sessions once it has
/// replayed all there is.
///
/// It needs to know which transactions were running. A list with more than 64
/// subtransactions in one of them is not complete, and no other comes from a
/// primary that crashed. `true` if it cannot be told.
async fn standby_would_serve(bin: &Path, data: &Path, last: &Checkpoint) -> bool {
    let search = async {
        // The first record is nearly always a complete list. Only if not is all
        // of the WAL since the checkpoint read, as recovery is about to do.
        if running_lists(bin, data, last, &["-n", "1"])
            .await?
            .contains(&true)
        {
            return Some(true);
        }
        let lists = running_lists(bin, data, last, &[]).await?;
        Some(lists.is_empty() || lists.contains(&true))
    };
    let found = tokio::time::timeout(RECOVERY_BUDGET, search).await;
    found.ok().flatten().unwrap_or_else(|| {
        tracing::warn!("Could not tell whether a standby would serve on this WAL");
        true
    })
}

/// Whether each list of running transactions since that checkpoint is complete,
/// in the records about standbys that `limit` leaves; `None` if `pg_waldump`
/// did not run.
async fn running_lists(
    bin: &Path,
    data: &Path,
    last: &Checkpoint,
    limit: &[&str],
) -> Option<Vec<bool>> {
    let options = [&["-r", "Standby"], limit].concat();
    let start = (last.timeline.as_str(), last.redo.as_str());
    let records = waldump_from(bin, data, start, &options).await?;
    Some(records.lines().filter_map(lists_all_running).collect())
}

/// What `pg_waldump` prints of a timeline's WAL from a position on; `None` if
/// it did not run. It ends with an error every time, where the WAL does.
async fn waldump_from(
    bin: &Path,
    data: &Path,
    (timeline, start): (&str, &str),
    options: &[&str],
) -> Option<String> {
    let mut waldump = Command::new(bin.join("pg_waldump"));
    waldump
        .env("LC_ALL", "C")
        .args(["-t", timeline, "-s", start])
        .args(options)
        .arg("-p")
        .arg(data.join("pg_wal"));
    let output = program::output(&mut waldump).await.ok()?;
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The end of the WAL, from the line in which `pg_waldump --stats` says what it
/// read: "WAL statistics between 0/1772778 and 0/178DFB8:".
fn end_of_stats(line: &str) -> Option<u64> {
    let range = line.strip_prefix("WAL statistics between ")?;
    let (_, end) = range.strip_suffix(':')?.split_once(" and ")?;
    parse_lsn(end)
}

/// Whether a line of `pg_waldump` lists every running transaction; `None` for
/// a record that lists none. `PostgreSQL` says "subxid ovf" up to 15 and
/// "subxid overflowed" from 16.
fn lists_all_running(record: &str) -> Option<bool> {
    record
        .contains("RUNNING_XACTS")
        .then(|| !record.contains("; subxid ov"))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;
    use crate::process::fakes::{stand_in, supervisor_running};

    const COMPLETE: &str = "rmgr: Standby     len (rec/tot):     50/    50, tx:          0, \
        lsn: 0/017B4690, prev 0/017B4618, desc: RUNNING_XACTS nextXid 794 \
        latestCompletedXid 793 oldestRunningXid 794";
    const OVERFLOWED: &str = "rmgr: Standby     len (rec/tot):     58/    58, tx:          0, \
        lsn: 0/01797168, prev 0/01797130, desc: RUNNING_XACTS nextXid 853 \
        latestCompletedXid 751 oldestRunningXid 752; 1 xacts: 752; subxid overflowed";

    /// Where the WAL ends of every directory here.
    const END: WalEnd = WalEnd {
        timeline: 1,
        lsn: 0x0179_71A8,
    };

    /// A directory whose last server left the control file in `state` and
    /// `records` in the WAL, and which last followed node 2.
    fn left_in(dir: &Path, state: &str, records: &[&str]) -> Supervisor {
        let control = "printf 'Database cluster state:               %s\\n' \
             \"$(cat \"$(dirname \"$0\")/state\")\"\n\
             echo \"Latest checkpoint's REDO location:    0/3000028\"\n\
             echo \"Latest checkpoint's TimeLineID:       1\"";
        // Asked for one record it prints the first.
        let waldump = format!(
            "case \"$*\" in\n\
             *--stats*) echo 'WAL statistics between 0/3000028 and 0/17971A8:' ;;\n\
             *'-n 1'*) printf '{records}\\n' | head -n 1 ;;\n\
             *) printf '{records}\\n' ;;\n\
             esac; exit 1",
            records = records.join("\\n")
        );
        // Told to fail it does, as if the node died in the middle of it.
        let postgres = "cd \"$(dirname \"$0\")\" && echo \"$1\" >> recoveries && [ ! -e fails ]";
        let programs = [
            ("pg_controldata", control),
            ("pg_waldump", &waldump),
            ("postgres", postgres),
        ];
        let supervisor = supervisor_running(dir, &programs);
        std::fs::write(dir.join("state"), state).unwrap();
        std::fs::create_dir(dir.join("data/pg_wal")).unwrap();
        let upstream = "primary_conninfo = 'host=10.0.0.2 port=5434 '\n";
        std::fs::write(supervisor.auto_conf_path(), upstream).unwrap();
        supervisor
    }

    fn recoveries(dir: &Path) -> usize {
        let run = std::fs::read_to_string(dir.join("recoveries"));
        run.map_or(0, |run| run.matches("--single").count())
    }

    /// The upstream it had when it last was a standby may be anyone by now.
    #[tokio::test]
    async fn a_crashed_primary_comes_back_as_a_standby_of_nobody() {
        for (state, crashed) in [
            ("in production", true),
            ("in crash recovery", true),
            ("shutting down", true),
            ("shut down", false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let supervisor = left_in(dir.path(), state, &[COMPLETE]);
            supervisor.hold_crashed_primary_in_recovery().await.unwrap();
            assert_eq!(supervisor.crashed_as_primary().await, crashed, "{state}");
            let conf = std::fs::read_to_string(supervisor.auto_conf_path()).unwrap();
            assert_eq!(conf.contains("primary_conninfo"), !crashed, "{state}");
            assert_eq!(recoveries(dir.path()), 0, "{state}");
        }
    }

    /// Opened as a primary it writes past the WAL it held. What cannot tell how
    /// its last server stopped is no word that it shut down.
    #[tokio::test]
    async fn a_primary_is_not_opened_for_want_of_an_answer() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = left_in(dir.path(), "in production", &[COMPLETE]);
        let program = dir.path().join("pg_controldata");

        std::fs::remove_file(&program).unwrap();
        let held = supervisor.hold_crashed_primary_in_recovery().await;
        assert!(held.is_err(), "nobody answered, and it is started");

        stand_in(&program, "echo 'could not read the file' >&2; exit 1");
        supervisor.hold_crashed_primary_in_recovery().await.unwrap();
        assert!(supervisor.crashed_as_primary().await);
    }

    /// Such a standby takes no session until a primary streams to it. After a
    /// power loss of the whole cluster there is none.
    #[tokio::test]
    async fn only_a_standby_that_could_never_serve_recovers_in_place() {
        for (records, in_place) in [
            (vec![OVERFLOWED], true),
            (vec![OVERFLOWED, COMPLETE], false),
            (vec![], false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let supervisor = left_in(dir.path(), "in production", &records);
            supervisor.hold_crashed_primary_in_recovery().await.unwrap();
            assert!(supervisor.crashed_as_primary().await);
            assert_eq!(recoveries(dir.path()), usize::from(in_place));
            let on_record = supervisor.recovered_from().await.unwrap();
            assert_eq!(on_record, in_place.then_some(END));
        }
    }

    /// The recovery fails, so what is gone went before it. An operator's slot
    /// is not this node's to drop.
    #[tokio::test]
    async fn no_standby_has_a_slot_once_a_recovery_writes() {
        let dir = tempfile::tempdir().unwrap();
        for (left, stays) in [("in production", false), ("shut down", true)] {
            let dir = dir.path().join(left);
            std::fs::create_dir(&dir).unwrap();
            let supervisor = left_in(&dir, left, &[OVERFLOWED]);
            std::fs::write(dir.join("fails"), "").unwrap();
            let slots = supervisor.config.pg_data_dir.join("pg_replslot");
            for slot in ["replica_2", "operator_keepme"] {
                std::fs::create_dir_all(slots.join(slot)).unwrap();
            }
            let held = supervisor.hold_crashed_primary_in_recovery().await;
            assert_eq!(held.is_ok(), stays);
            assert_eq!(slots.join("replica_2").exists(), stays);
            assert!(slots.join("operator_keepme").exists());
        }
    }

    /// The node dies as the recovery writes, and again once that has shut down.
    /// By then the control file is that of a primary with nothing to recover,
    /// and `pg_waldump` would find the end past what the recovery wrote.
    #[tokio::test]
    async fn where_the_wal_ended_is_on_record_before_a_recovery_writes() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = left_in(dir.path(), "in production", &[OVERFLOWED]);
        std::fs::write(dir.path().join("fails"), "").unwrap();
        let held = supervisor.hold_crashed_primary_in_recovery().await;
        held.unwrap_err();
        assert!(!supervisor.crashed_as_primary().await);
        assert_eq!(supervisor.recovered_from().await.unwrap(), Some(END));

        std::fs::write(dir.path().join("state"), "shut down").unwrap();
        supervisor.hold_crashed_primary_in_recovery().await.unwrap();
        assert!(supervisor.crashed_as_primary().await);
        assert_eq!(supervisor.recovered_from().await.unwrap(), Some(END));
        assert_eq!(recoveries(dir.path()), 1);
    }

    /// The files of the timeline before end where it was left, long before the
    /// WAL does.
    #[tokio::test]
    async fn the_end_is_not_told_past_a_promotion() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = left_in(dir.path(), "in production", &[OVERFLOWED]);
        let last = read_last_checkpoint(dir.path(), &supervisor.config.pg_data_dir);
        let last = last.await.unwrap().unwrap();
        assert_eq!(supervisor.end_of_wal(&last).await, Some(END));
        std::fs::write(dir.path().join("data/pg_wal/00000002.history"), "").unwrap();
        assert_eq!(supervisor.end_of_wal(&last).await, None);
    }

    /// Nothing says that it would not serve, and a standby claims no more than
    /// it holds.
    #[tokio::test]
    async fn wal_that_cannot_be_read_makes_a_standby() {
        let dir = tempfile::tempdir().unwrap();
        let last = Checkpoint {
            shut_down: false,
            redo: "0/3000028".to_string(),
            timeline: "1".to_string(),
        };
        assert!(standby_would_serve(dir.path(), dir.path(), &last).await);
    }

    #[test]
    fn an_overflow_reads_the_same_from_every_version() {
        let up_to_15 = OVERFLOWED.replace("overflowed", "ovf");
        assert_eq!(lists_all_running(&up_to_15), Some(false));
        assert_eq!(lists_all_running(OVERFLOWED), Some(false));
        assert_eq!(lists_all_running(COMPLETE), Some(true));
        assert_eq!(lists_all_running("desc: LOCK xid 752 db 5"), None);
    }

    /// Whoever follows a leader from here on is a standby like any other.
    #[tokio::test]
    async fn a_plain_standby_signal_ends_the_mark() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = supervisor_running(dir.path(), &[]);
        assert!(!supervisor.crashed_as_primary().await);
        let signal = supervisor.config.pg_data_dir.join("standby.signal");
        std::fs::write(signal, CRASHED_AS_PRIMARY).unwrap();
        assert!(supervisor.crashed_as_primary().await);
        supervisor.keep_standby_signal().await.unwrap();
        assert!(supervisor.crashed_as_primary().await);
        supervisor.ensure_standby_signal().await.unwrap();
        assert!(!supervisor.crashed_as_primary().await);
    }
}
