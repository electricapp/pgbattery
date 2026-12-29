//! A node past its leader's history: what it may discard, and `pg_rewind` on a
//! copy of its data directory.
//!
//! `pg_rewind` overwrites what it works on, and until it is through that is no
//! database. So it works on a copy beside this node's own, which stays as it is
//! until the copy is whole, as it does for a clone. A file system that can lets
//! the two share their blocks, and then the copy costs next to nothing.
//!
//! The copy is whole once `PostgreSQL` has replayed it to a consistent state
//! with the WAL that is in it. Whatever goes wrong before costs the copy alone,
//! and the node clones the leader's directory instead.

use std::fs;
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pgbattery_core::constants::PG_REWIND_DIVERGENCE_THRESHOLD_BYTES;
use pgbattery_core::{Error, Result, WalEnd};
use tokio::process::Command;

use super::clone::run_for_a_copy;
use super::controldata::read_stopped_wal_end;
use super::disk::entries;
use super::follow::LineageTerm;
use super::room::from_hex;
use super::{Deposal, Supervisor, bounded_peer_conninfo, data_dir};

#[cfg(kani)]
mod proofs;

/// How long the leader may take over a checkpoint asked of it. Asking also
/// hurries one already running, which has at most `shared_buffers` to write.
const SOURCE_CHECKPOINT_BUDGET: Duration = Duration::from_mins(1);

/// How long the leader may take to send one segment of its WAL.
const SEGMENT_BUDGET: Duration = Duration::from_mins(1);

/// Writes one more record and flushes all WAL so far, waiting for no standby. A
/// recovery that is to end where it is consistent ends as it reads the next one.
const FLUSH_WAL_SQL: &str = "SET synchronous_commit = local; \
     SELECT pg_logical_emit_message(true, 'pgbattery', 'rewound');";

/// Outcome of the rewind data-loss gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RewindDecision {
    /// Local WAL ends at or before the fork: nothing is discarded.
    Safe,
    /// The tail past the fork holds no acknowledged commit, or no more of them
    /// than the async RPO. Proceed and record its size.
    WithinTolerance { divergence_bytes: u64 },
    /// Rewinding could discard acknowledged commits past the async RPO.
    /// Refuse for the operator to inspect.
    Refuse { divergence_bytes: u64 },
}

/// Pure decision for the rewind data-loss gate.
///
/// What `pg_rewind` discards is local WAL past the fork, never local WAL past
/// the source's current position, which shrinks to nothing once the new leader
/// writes enough.
///
/// A tail off a timeline newer than `async_through` ran under sync, so none
/// of it was acknowledged, whatever its size. Any other may hold acknowledged
/// commits, and only the published async RPO of it may go.
#[must_use]
pub const fn rewind_divergence_decision(
    local_end: u64,
    fork: WalEnd,
    async_through: u32,
) -> RewindDecision {
    if local_end <= fork.lsn {
        return RewindDecision::Safe;
    }
    let divergence_bytes = local_end - fork.lsn;
    if fork.timeline <= async_through && divergence_bytes > PG_REWIND_DIVERGENCE_THRESHOLD_BYTES {
        RewindDecision::Refuse { divergence_bytes }
    } else {
        RewindDecision::WithinTolerance { divergence_bytes }
    }
}

impl Supervisor {
    /// Let this node discard its WAL from `fork` to `local_lsn`, or refuse
    /// ([`rewind_divergence_decision`]). Padding between the two is no WAL.
    pub(super) async fn judge_discard(
        &self,
        local_lsn: u64,
        fork: WalEnd,
        async_through: u32,
    ) -> Result<()> {
        let padding = self.padding_between(fork.lsn, local_lsn).await;
        match rewind_divergence_decision(local_lsn - padding, fork, async_through) {
            RewindDecision::Safe => Ok(()),
            RewindDecision::WithinTolerance { divergence_bytes } => {
                tracing::warn!(
                    local_lsn,
                    ?fork,
                    divergence_bytes,
                    padding,
                    async_through,
                    "Discarding local WAL past the fork"
                );
                Ok(())
            }
            RewindDecision::Refuse { divergence_bytes } => {
                metrics::counter!("pgbattery_pg_rewind_refused_data_loss_risk").increment(1);
                tracing::error!(
                    local_lsn,
                    ?fork,
                    divergence_bytes,
                    padding,
                    async_through,
                    "Refusing pg_rewind: the local WAL past the fork exceeds what may be \
                     discarded while sync replication was not in force. This node follows \
                     nobody until an operator decides."
                );
                Err(Error::RewindDataLossRisk {
                    local_lsn_bytes: local_lsn,
                    fork_lsn_bytes: fork.lsn,
                    divergence_bytes,
                    threshold_bytes: PG_REWIND_DIVERGENCE_THRESHOLD_BYTES,
                })
            }
        }
    }

    /// Rewind a copy of this node's directory onto the history of `source`, the
    /// primary of a cleared leader, and name it as [`Self::clone_beside`] does a
    /// clone. The server here stops before it is copied, and stays down.
    ///
    /// # Errors
    /// Nothing is left of the copy.
    pub(super) async fn rewind_beside(
        &mut self,
        source: SocketAddr,
        lineage: LineageTerm,
        deposed: &mut Deposal,
    ) -> Result<PathBuf> {
        self.refuse_another_lineage(source, lineage).await?;
        let spaces = tokio::select! {
            biased;
            spaces = self.spaces_with_room(source) => spaces?,
            () = deposed.comes() => return Err(Error::Deposed(source)),
        };
        if !spaces.is_empty() || has_tablespaces(&self.config.pg_data_dir)? {
            return Err(Error::Postgres(
                "a database with tablespaces is cloned: a copy's links would lead to the old ones"
                    .to_string(),
            ));
        }
        self.confirm_no_more().await?;
        let had = self
            .history_of(source)
            .await
            .ok_or_else(|| Error::Postgres(format!("{source} does not say where its WAL ends")))?;
        self.stop().await?;
        let rewound = self.rewound_copy(source, had.end, deposed).await;
        if rewound.is_err() {
            data_dir::abandon(&self.config.pg_data_dir).await?;
        }
        rewound
    }

    /// The copy, whole and synced, with all of `source`'s WAL up to `had`.
    async fn rewound_copy(
        &self,
        source: SocketAddr,
        had: WalEnd,
        deposed: &mut Deposal,
    ) -> Result<PathBuf> {
        let (bin, data) = (&self.config.pg_bin_dir, &self.config.pg_data_dir);
        let copy = data_dir::begin(data, Vec::new()).await?.dir;
        copy_database(data, &copy, source, deposed).await?;

        // Before 16, pg_rewind reads the leader's timeline from its last
        // checkpoint, which until the first since its promotion ends is the old
        // one. It then finds nothing to rewind in a node that did diverge.
        let checkpoint = self.query_peer_within(source, "CHECKPOINT;", SOURCE_CHECKPOINT_BUDGET);
        checkpoint
            .await
            .ok_or_else(|| Error::Postgres(format!("{source} has not finished a checkpoint")))?;
        let mut rewind = Command::new(bin.join("pg_rewind"));
        rewind.arg("--no-sync").arg("-D").arg(&copy);
        rewind.arg("--source-server");
        rewind.arg(bounded_peer_conninfo(source, &self.config.pg_user));
        run_for_a_copy(source, &mut rewind, deposed).await?;
        let since = format!(
            "pg_walfile_name('{:X}/{:X}')",
            had.lsn >> 32,
            had.lsn & 0xFFFF_FFFF
        );
        tokio::select! {
            biased;
            fetched = self.fetch_wal_since(&since, source, &copy) => fetched?,
            () = deposed.comes() => return Err(Error::Deposed(source)),
        }

        self.replay_to_consistency(&copy, source, deposed).await?;
        // Its control file says "shut down" only if that came to its end.
        let end = read_stopped_wal_end(bin, &copy).await?;
        if end.is_none_or(|end| end < had) {
            return Err(Error::Postgres(format!(
                "the copy rewound onto {source} is consistent at {end:?}, before {had:?}, where \
                 that one's WAL ended when it was asked"
            )));
        }
        let auto_conf = copy.join("postgresql.auto.conf");
        let theirs = fs::read_to_string(&auto_conf)?;
        let ours = Self::compute_standby_auto_conf(&theirs, source, None, &self.config);
        fs::write(&auto_conf, ours)?;
        fs::write(copy.join("standby.signal"), "")?;
        let mut sync = Command::new(bin.join("initdb"));
        sync.arg("--sync-only").arg("-D").arg(&copy);
        run_for_a_copy(source, &mut sync, deposed).await?;
        Ok(copy)
    }

    /// Put the WAL in `copy` that `source` has from the segment `since` on, SQL for
    /// its name, synced. `pg_rewind` copies the files of the WAL once, and the
    /// copy is consistent only past what the source had inserted by the end.
    pub(super) async fn fetch_wal_since(
        &self,
        since: &str,
        source: SocketAddr,
        copy: &Path,
    ) -> Result<()> {
        let unread = |what: &str| Error::Postgres(format!("{source} did not {what}"));
        let ended = self.query_peer(source, FLUSH_WAL_SQL).await;
        ended.ok_or_else(|| unread("write a last record"))?;
        let named = format!(
            "SELECT name FROM pg_ls_waldir() WHERE length(name) = 24 AND name BETWEEN \
             {since} AND pg_walfile_name(pg_current_wal_flush_lsn());"
        );
        let files = self.query_peer(source, &named).await;
        let files = files.filter(|files| !files.trim().is_empty());
        let files = files.ok_or_else(|| unread("name its WAL"))?;
        let pg_wal = copy.join("pg_wal");
        for file in files.lines() {
            let read = format!("SELECT encode(pg_read_binary_file('pg_wal/{file}'), 'hex');");
            let hex = self.query_peer_within(source, &read, SEGMENT_BUDGET).await;
            let segment = hex.as_deref().and_then(from_hex);
            let segment = segment.ok_or_else(|| unread(&format!("send {file}")))?;
            let mut here = fs::File::create(pg_wal.join(file))?;
            here.write_all(&segment)?;
            here.sync_all()?;
        }
        fs::File::open(&pg_wal)?.sync_all()?;
        Ok(())
    }

    /// Have a server that nobody can reach replay `copy` until it is consistent,
    /// with no WAL but what is in it, and shut down there.
    async fn replay_to_consistency(
        &self,
        copy: &Path,
        source: SocketAddr,
        deposed: &mut Deposal,
    ) -> Result<()> {
        let signal = copy.join("recovery.signal");
        fs::write(&signal, "")?;
        let mut server = Command::new(self.config.pg_bin_dir.join("postgres"));
        server.arg("-D").arg(copy);
        for setting in [
            "recovery_target=immediate",
            "recovery_target_action=shutdown",
            "restore_command=false",
            "archive_cleanup_command=",
            "recovery_end_command=",
            "archive_mode=off",
            "hot_standby=off",
            "listen_addresses=",
            // It does not start without a socket. This is the copy itself, and
            // short enough for the name of one.
            "unix_socket_directories=.",
            "logging_collector=off",
        ] {
            server.arg("-c").arg(setting);
        }
        run_for_a_copy(source, &mut server, deposed).await?;
        fs::remove_file(signal)?;
        Ok(())
    }
}

fn has_tablespaces(data: &Path) -> io::Result<bool> {
    let links = data.join("pg_tblspc");
    Ok(links.try_exists()? && !entries(&links)?.is_empty())
}

/// Copy the database in `from`, on which no server runs, to the empty `to`.
async fn copy_database(
    from: &Path,
    to: &Path,
    source: SocketAddr,
    deposed: &mut Deposal,
) -> Result<()> {
    let given_up = Arc::new(AtomicBool::new(false));
    let copying = {
        let (from, to, given_up) = (from.to_path_buf(), to.to_path_buf(), Arc::clone(&given_up));
        move || copy_tree(&from, &to, &given_up)
    };
    let mut copying = tokio::task::spawn_blocking(copying);
    let copied = tokio::select! {
        biased;
        copied = &mut copying => copied,
        () = deposed.comes() => {
            given_up.store(true, Ordering::Relaxed);
            // What it wrote is removed next, so not before it has stopped.
            drop(copying.await);
            return Err(Error::Deposed(source));
        }
    };
    let copied = copied.map_err(|e| Error::Postgres(format!("copy task failed: {e}")))?;
    copied.map_err(|e| Error::Postgres(format!("could not copy {}: {e}", from.display())))
}

/// Copy what is in `from`, and what its links lead to, but for what belongs to
/// this node or its last server alone. `fs::copy` shares the blocks where the
/// file system can.
fn copy_tree(from: &Path, to: &Path, given_up: &AtomicBool) -> io::Result<()> {
    for entry in entries(from)? {
        if given_up.load(Ordering::Relaxed) {
            return Err(io::Error::other("given up"));
        }
        let name = entry.file_name().unwrap_or_default();
        let ours = name.to_string_lossy();
        // As a standby the copy would wait for more WAL for ever, where
        // `pg_rewind` finds nothing to rewind and leaves the signal there.
        let ends_with_it = ["postmaster.pid", "standby.signal"].contains(&&*ours);
        if ours.starts_with(".pgbattery-") || ends_with_it {
            continue;
        }
        let there = to.join(name);
        if fs::metadata(&entry)?.is_dir() {
            fs::create_dir(&there)?;
            // Slots of its time as a leader would hold WAL for nobody.
            if ours != "pg_replslot" {
                copy_tree(&entry, &there, given_up)?;
            }
        } else {
            fs::copy(&entry, &there)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::super::fakes::supervisor_running;
    use super::*;

    const fn fork_at(lsn: u64) -> WalEnd {
        WalEnd { timeline: 2, lsn }
    }

    #[test]
    fn divergence_is_measured_from_the_fork() {
        let fork = 100_000_000;
        let local_end = fork + 100 * 1024 * 1024;
        assert!(matches!(
            rewind_divergence_decision(local_end, fork_at(fork), 2),
            RewindDecision::Refuse { .. }
        ));
    }

    /// Under sync replication every acknowledged commit is on the new
    /// leader, so a tail of any size is unacknowledged and may be discarded.
    #[test]
    fn a_tail_written_under_sync_is_never_refused() {
        for async_through in [0, 1] {
            assert!(matches!(
                rewind_divergence_decision(u64::MAX, fork_at(0), async_through),
                RewindDecision::WithinTolerance { .. }
            ));
        }
    }

    /// Pins the published async RPO. Changing it is a data-safety decision,
    /// not a drive-by; the boundary itself is proved (`rewind/proofs.rs`).
    #[test]
    fn test_rewind_divergence_threshold_value() {
        assert_eq!(
            PG_REWIND_DIVERGENCE_THRESHOLD_BYTES,
            16 * 1024 * 1024,
            "threshold is one 16 MiB WAL segment — matches the documented async RPO"
        );
    }

    /// The leader is on timeline 2, at 0/5000000.
    const LEADER: &str = "case \"$*\" in\n\
        *history*) printf '00000002|0/5000000\\n1\\t0/4001EF0\\treason\\n' ;;\n\
        *pg_tablespace_size*) echo '1663|1000|' ;;\n\
        *BETWEEN*0/5000000*) printf '%s\\n' 000000020000000000000005 000000020000000000000006 ;;\n\
        *pg_read_binary_file*0005*) echo 6f6e65 ;;\n\
        *pg_read_binary_file*) echo 74776f ;;\n\
        *) echo 7000 ;;\n\
        esac";

    /// A program that fails if a file with its name says so, and else does `then`.
    fn may_fail(name: &str, then: &str) -> String {
        format!("bin=$(dirname \"$0\")\n[ ! -e \"$bin/{name}-fails\" ] || exit 1\n{then}")
    }

    /// What is in a copy that is named by an argument after `-D`.
    const IN_THE_COPY: &str = "while [ \"$1\" != -D ]; do shift; done; cd \"$2\"";

    fn node(dir: &Path) -> Supervisor {
        let rewinds = may_fail(
            "pg_rewind",
            &format!("{IN_THE_COPY}; echo new > base/1; echo theirs > postgresql.auto.conf"),
        );
        let replays = may_fail(
            "postgres",
            &format!(
                "{IN_THE_COPY}; [ -e recovery.signal ] && [ ! -e standby.signal ] && \
                 echo replayed > replayed"
            ),
        );
        let control = "bin=$(dirname \"$0\"); cat \"$bin/control\"";
        let supervisor = supervisor_running(
            dir,
            &[
                ("psql", LEADER),
                ("pg_rewind", &rewinds),
                ("postgres", &replays),
                ("initdb", &may_fail("initdb", ":")),
                ("pg_controldata", control),
            ],
        );
        says(dir, "shut down in recovery", "0/5000100");
        let data = &supervisor.config.pg_data_dir;
        fs::write(data.join("PG_VERSION"), "18\n").unwrap();
        for within in ["base", "pg_wal", "pg_replslot/pgbattery_1"] {
            fs::create_dir_all(data.join(within)).unwrap();
        }
        fs::write(data.join("base/1"), "old\n").unwrap();
        fs::write(data.join("standby.signal"), "").unwrap();
        supervisor
    }

    /// Have the control file of the copy say this.
    fn says(dir: &Path, state: &str, end: &str) {
        let control = format!(
            "Database cluster state:               {state}\n\
             Latest checkpoint location:           0/4000028\n\
             Latest checkpoint's TimeLineID:       1\n\
             Minimum recovery ending location:     {end}\n\
             Min recovery ending loc's timeline:   2\n"
        );
        fs::write(dir.join("control"), control).unwrap();
    }

    const HAD: WalEnd = WalEnd {
        timeline: 2,
        lsn: 0x0500_0000,
    };

    fn leader() -> SocketAddr {
        "127.0.0.1:5434".parse().unwrap()
    }

    #[tokio::test]
    async fn the_copy_is_rewound_and_the_original_is_as_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let node = node(dir.path());
        let mut never = Deposal::never();
        let copy = node.rewound_copy(leader(), HAD, &mut never).await.unwrap();
        let read = |at: &Path| fs::read_to_string(at).unwrap();
        assert_eq!(read(&copy.join("base/1")), "new\n");
        assert!(copy.join("replayed").exists());
        assert!(copy.join("standby.signal").exists());
        assert!(!copy.join("recovery.signal").exists());
        assert!(read(&copy.join("postgresql.auto.conf")).contains("port=5434"));
        for (file, wal) in [("5", "one"), ("6", "two")] {
            let file = format!("pg_wal/00000002000000000000000{file}");
            assert_eq!(read(&copy.join(file)), wal);
        }
        assert_eq!(entries(&copy.join("pg_replslot")).unwrap().len(), 0);
        let data = &node.config.pg_data_dir;
        assert_eq!(read(&data.join("base/1")), "old\n");
        assert_eq!(entries(&data.join("pg_replslot")).unwrap().len(), 1);
    }

    /// Nothing of the kind is told from what a program says: the copy is used
    /// only if each one ends well and the control file shows what it holds.
    #[tokio::test]
    async fn a_copy_that_is_not_shown_to_be_whole_is_not_used() {
        for fails in ["pg_rewind", "postgres", "initdb"] {
            let dir = tempfile::tempdir().unwrap();
            let node = node(dir.path());
            fs::write(dir.path().join(format!("{fails}-fails")), "").unwrap();
            let mut never = Deposal::never();
            let copy = node.rewound_copy(leader(), HAD, &mut never).await;
            assert!(copy.is_err(), "{fails}");
        }
        for (state, end) in [
            ("in archive recovery", "0/5000100"),
            ("shut down in recovery", "0/4FFFFFF"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let node = node(dir.path());
            says(dir.path(), state, end);
            let mut never = Deposal::never();
            let copy = node.rewound_copy(leader(), HAD, &mut never).await;
            assert!(copy.is_err(), "{state}, {end}");
        }
    }

    #[tokio::test]
    async fn a_copy_ends_with_its_sources_lead() {
        let dir = tempfile::tempdir().unwrap();
        let node = node(dir.path());
        let mut deposed = Deposal::new(std::future::ready(()));
        let copy = node.rewound_copy(leader(), HAD, &mut deposed).await;
        assert!(matches!(copy, Err(Error::Deposed(of)) if of == leader()));
    }
}
