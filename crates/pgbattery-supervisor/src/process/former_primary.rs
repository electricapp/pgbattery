//! How a primary that did not stop cleanly comes back: as a standby of nobody.
//!
//! Crash recovery ends at the first record it cannot read, as it does at the
//! end of the log, and says nothing. A primary then writes records of its own
//! in that place, 176 bytes by the time it is up: more than the last commit
//! took. A node that lost WAL would say it holds all of it, and lead in place of
//! those that do. A standby writes nothing, so its position is what it holds.

use std::path::Path;
use std::time::Duration;

use pgbattery_core::Result;
use tokio::fs;
use tokio::process::Command;

use super::Supervisor;
use super::config_files::without_upstream;
use super::controldata::{Checkpoint, read_last_checkpoint};

/// How long to look for what lets a standby serve: as long as recovery may
/// take, which reads the same WAL.
const SNAPSHOT_SEARCH_BUDGET: Duration = Duration::from_mins(10);

/// What `standby.signal` holds while this node has followed nobody since it
/// crashed as a primary. `PostgreSQL` only looks whether the file exists.
const CRASHED_AS_PRIMARY: &[u8] = b"crashed as a primary\n";

impl Supervisor {
    /// Have the next start of a primary that did not stop cleanly be a
    /// standby's, following nobody. It leads again by a promotion.
    ///
    /// One that shut down wrote its last record itself and recovers nothing, so
    /// it stays what it was: a restarted leader, a new cluster, a server that
    /// `pg_upgrade` just made.
    ///
    /// # Errors
    /// The directory could not be made a standby's.
    pub(super) async fn hold_crashed_primary_in_recovery(&self) -> Result<()> {
        let (bin, data) = (&self.config.pg_bin_dir, &self.config.pg_data_dir);
        let signal = data.join("standby.signal");
        if signal.exists() {
            return Ok(());
        }
        let last = match read_last_checkpoint(bin, data).await {
            Ok(last) => last,
            // The start is what reports a control file that cannot be read.
            Err(e) => {
                tracing::warn!(error = %e, "Could not read how the last server stopped");
                return Ok(());
            }
        };
        if last.shut_down {
            return Ok(());
        }
        if !standby_would_serve(bin, data, &last).await {
            metrics::counter!("pgbattery_crashed_primary_recovered_in_place").increment(1);
            tracing::warn!(
                "This primary did not stop cleanly, and a transaction with more than 64 \
                 subtransactions keeps it from serving as a standby: recovering it as a primary"
            );
            return Ok(());
        }
        tracing::warn!("This primary did not stop cleanly: starting it as a standby");
        self.rewrite_auto_conf(without_upstream).await?;
        self.write_file_durably(&signal, CRASHED_AS_PRIMARY).await
    }

    /// Whether this standby was a primary, crashed, and has followed nobody
    /// since. Ends with the promotion, rewind, clone or re-point that comes
    /// next, all of which replace or remove the file.
    pub(super) async fn crashed_as_primary(&self) -> bool {
        let signal = self.config.pg_data_dir.join("standby.signal");
        fs::read(signal)
            .await
            .is_ok_and(|text| text == CRASHED_AS_PRIMARY)
    }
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
    let found = tokio::time::timeout(SNAPSHOT_SEARCH_BUDGET, search).await;
    found.ok().flatten().unwrap_or_else(|| {
        tracing::warn!("Could not tell whether a standby would serve on this WAL");
        true
    })
}

/// Whether each list of running transactions since that checkpoint is complete,
/// in the records about standbys that `limit` leaves; `None` if `pg_waldump`
/// did not run. It ends with an error every time, where the WAL does.
async fn running_lists(
    bin: &Path,
    data: &Path,
    last: &Checkpoint,
    limit: &[&str],
) -> Option<Vec<bool>> {
    let output = Command::new(bin.join("pg_waldump"))
        .env("LC_ALL", "C")
        .args(["-r", "Standby", "-t", &last.timeline, "-s", &last.redo])
        .args(limit)
        .arg("-p")
        .arg(data.join("pg_wal"))
        .kill_on_drop(true)
        .output()
        .await
        .ok()?;
    let records = String::from_utf8_lossy(&output.stdout);
    Some(records.lines().filter_map(lists_all_running).collect())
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
    use crate::process::fakes::supervisor_running;

    const COMPLETE: &str = "rmgr: Standby     len (rec/tot):     50/    50, tx:          0, \
        lsn: 0/017B4690, prev 0/017B4618, desc: RUNNING_XACTS nextXid 794 \
        latestCompletedXid 793 oldestRunningXid 794";
    const OVERFLOWED: &str = "rmgr: Standby     len (rec/tot):     58/    58, tx:          0, \
        lsn: 0/01797168, prev 0/01797130, desc: RUNNING_XACTS nextXid 853 \
        latestCompletedXid 751 oldestRunningXid 752; 1 xacts: 752; subxid overflowed";

    /// What a directory becomes whose last server left the control file in
    /// `state` and `records` in the WAL: whether it is a standby's that crashed
    /// as a primary, and whether it still names an upstream.
    async fn started_from(state: &str, records: &[&str]) -> (bool, bool) {
        let dir = tempfile::tempdir().unwrap();
        let control = format!(
            "printf 'Database cluster state:               {state}\\n\
             Latest checkpoint'\\''s REDO location:    0/3000028\\n\
             Latest checkpoint'\\''s TimeLineID:       1\\n'"
        );
        // Asked for one record it prints the first.
        let waldump = format!(
            "printf '{}\\n' | {{ case \"$*\" in *'-n 1'*) head -n 1 ;; *) cat ;; esac; }}; exit 1",
            records.join("\\n")
        );
        let programs = [
            ("pg_controldata", control.as_str()),
            ("pg_waldump", waldump.as_str()),
        ];
        let supervisor = supervisor_running(dir.path(), &programs);
        let conf = supervisor.auto_conf_path();
        std::fs::write(&conf, "primary_conninfo = 'host=10.0.0.2 port=5434 '\n").unwrap();
        supervisor.hold_crashed_primary_in_recovery().await.unwrap();
        let named = std::fs::read_to_string(&conf).unwrap();
        (
            supervisor.crashed_as_primary().await,
            named.contains("primary_conninfo"),
        )
    }

    /// The upstream it had when it last was a standby may be anyone by now.
    #[tokio::test]
    async fn a_crashed_primary_comes_back_as_a_standby_of_nobody() {
        for state in ["in production", "in crash recovery", "shutting down"] {
            assert_eq!(started_from(state, &[COMPLETE]).await, (true, false));
        }
    }

    #[tokio::test]
    async fn a_primary_that_shut_down_comes_back_as_it_was() {
        assert_eq!(started_from("shut down", &[COMPLETE]).await, (false, true));
    }

    /// Such a standby takes no session until a primary streams to it. After a
    /// power loss of the whole cluster there is none.
    #[tokio::test]
    async fn a_standby_that_could_never_serve_is_not_made() {
        let state = "in production";
        assert_eq!(started_from(state, &[OVERFLOWED]).await, (false, true));
        assert_eq!(
            started_from(state, &[OVERFLOWED, COMPLETE]).await,
            (true, false)
        );
        assert_eq!(started_from(state, &[]).await, (true, false));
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
        supervisor.ensure_standby_signal().await.unwrap();
        assert!(!supervisor.crashed_as_primary().await);
    }
}
