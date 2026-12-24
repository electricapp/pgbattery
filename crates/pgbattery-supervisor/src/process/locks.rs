//! The lock files `PostgreSQL` leaves behind when it dies without releasing
//! them: `postmaster.pid`, and one beside its Unix socket.
//!
//! `PostgreSQL` trusts `kill(pid, 0)` on the pid each one names. A zombie
//! answers that, and so does any thread that has the pid now: a restarted
//! container hands out the same low numbers again. It then refuses to start
//! for as long as the answer stands.

use std::path::{Path, PathBuf};

use tokio::fs;

/// What is known of the postmaster a lock file names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LockOwner {
    /// No such process, a zombie, one of our own threads, or another program.
    Gone,
    /// Running, or not provably gone: without `/proc`, or under `hidepid`, a
    /// live postmaster looks like a dead one.
    MaybeAlive,
}

/// Read `proc` (`/proc`, but for tests) for the postmaster `pid`.
pub(crate) async fn lock_owner(proc: &Path, pid: i32) -> LockOwner {
    let exists = |path: PathBuf| async move { fs::metadata(path).await.is_ok() };
    if !exists(proc.join("self")).await {
        return LockOwner::MaybeAlive;
    }
    let process = proc.join(pid.to_string());
    if !exists(process.clone()).await || exists(proc.join(format!("self/task/{pid}"))).await {
        return LockOwner::Gone;
    }
    let status = fs::read_to_string(process.join("status"))
        .await
        .unwrap_or_default();
    let ended = status
        .lines()
        .find(|l| l.starts_with("State:"))
        .is_some_and(|l| l.contains('Z') || l.contains('X'));
    let cmdline = fs::read(process.join("cmdline")).await.unwrap_or_default();
    let cmdline = String::from_utf8_lossy(&cmdline);
    // The program alone: the arguments of any other may name a path with
    // "postgres" in it. A server process sets a title, "postgres: ...".
    let program = cmdline.split(['\0', ' ']).next().unwrap_or_default();
    let program = program.rsplit('/').next().unwrap_or_default();
    let another_program = !program.is_empty() && !program.starts_with("postgres");
    if ended || another_program {
        LockOwner::Gone
    } else {
        LockOwner::MaybeAlive
    }
}

/// The pid on a lock file's first line.
pub(crate) fn lock_pid(content: &str) -> Option<i32> {
    content.lines().next()?.trim().parse().ok()
}

/// Remove `lock` if the postmaster it names is gone. Best effort: a lock that
/// stays, `PostgreSQL` reports when it starts.
pub(super) async fn release_if_stale(proc: &Path, lock: &Path) {
    let Ok(content) = fs::read_to_string(lock).await else {
        return;
    };
    let Some(pid) = lock_pid(&content) else {
        tracing::warn!(lock = %lock.display(), "Lock file names no pid; leaving it");
        return;
    };
    if lock_owner(proc, pid).await == LockOwner::MaybeAlive {
        tracing::warn!(pid, lock = %lock.display(), "Lock owner may be alive; leaving it to PostgreSQL");
        return;
    }
    tracing::warn!(pid, lock = %lock.display(), "Releasing the lock of a dead postmaster");
    if let Err(e) = fs::remove_file(lock).await {
        tracing::warn!(error = %e, lock = %lock.display(), "Failed to release a stale lock");
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    const RUNNING: &str = "Name:\tx\nState:\tS (sleeping)\n";
    const ZOMBIE: &str = "Name:\tpostgres\nState:\tZ (zombie)\n";
    const POSTGRES: &str = "/usr/lib/postgresql/18/bin/postgres\0-D\0/data\0";

    /// A `/proc` in which this process has thread 17.
    fn proc_with(processes: &[(i32, &str, &str)]) -> tempfile::TempDir {
        let proc = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(proc.path().join("self/task/17")).unwrap();
        for (pid, status, cmdline) in processes {
            let dir = proc.path().join(pid.to_string());
            std::fs::create_dir(&dir).unwrap();
            std::fs::write(dir.join("status"), status).unwrap();
            std::fs::write(dir.join("cmdline"), cmdline).unwrap();
        }
        proc
    }

    #[tokio::test]
    async fn an_owner_is_gone_only_when_that_is_certain() {
        // Our own command line names the data directory, and so "postgres".
        let ours = "pgbattery\0run\0--data-dir\0/var/lib/postgresql/data\0";
        let proc = proc_with(&[
            (17, RUNNING, ours),
            (20, ZOMBIE, ""),
            (21, RUNNING, "/usr/bin/tini\0--\0"),
            (22, RUNNING, "/usr/bin/tini\0--\0/var/lib/postgresql/run\0"),
            (30, RUNNING, POSTGRES),
            (31, RUNNING, ""),
            (32, RUNNING, "postgres: walreceiver streaming 0/3000060\0"),
        ]);
        for gone in [17, 20, 21, 22, 99] {
            let owner = lock_owner(proc.path(), gone).await;
            assert_eq!(owner, LockOwner::Gone, "pid {gone}");
        }
        for alive in [30, 31, 32] {
            let owner = lock_owner(proc.path(), alive).await;
            assert_eq!(owner, LockOwner::MaybeAlive, "pid {alive}");
        }
        let no_proc = tempfile::tempdir().unwrap();
        assert_eq!(
            lock_owner(no_proc.path(), 99).await,
            LockOwner::MaybeAlive,
            "without /proc nothing is certain"
        );
    }

    #[tokio::test]
    async fn only_a_dead_postmasters_lock_is_released() {
        let proc = proc_with(&[(17, RUNNING, "pgbattery\0"), (30, RUNNING, POSTGRES)]);
        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join(".s.PGSQL.5434.lock");
        for (content, kept) in [("17\n/data\n", false), ("30\n/data\n", true), ("?\n", true)] {
            std::fs::write(&lock, content).unwrap();
            release_if_stale(proc.path(), &lock).await;
            assert_eq!(lock.exists(), kept, "{content:?}");
        }
    }
}
