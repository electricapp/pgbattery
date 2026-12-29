//! The running server's processes, for whoever has to end them without the
//! supervisor's lock, which an operation may hold for as long as it hangs.

use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use pgbattery_core::{Error, Result};
use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, kill_process, waitid};
use tokio::process::Child;

/// The postmaster last started here. Clones are about the same one.
#[derive(Debug, Clone, Default)]
pub(crate) struct ServerProcess(Arc<Mutex<State>>);

#[derive(Debug, Default)]
struct State {
    postmaster: Option<Pid>,
    /// This node starts no other.
    over: bool,
}

impl ServerProcess {
    /// Start a postmaster by `spawn`.
    #[allow(
        clippy::significant_drop_tightening,
        reason = "held over the spawn, so that no server slips past `end_for_good`"
    )]
    pub(super) fn start(&self, spawn: impl FnOnce() -> io::Result<Child>) -> Result<Child> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if state.over {
            return Err(Error::Postgres(
                "this node is shutting down and starts no server".to_string(),
            ));
        }
        let child =
            spawn().map_err(|e| Error::Postgres(format!("Failed to start postgres: {e}")))?;
        let pid = child.id().and_then(|pid| i32::try_from(pid).ok());
        state.postmaster = pid.and_then(Pid::from_raw);
        Ok(child)
    }

    /// Kill the server if one runs, and let nobody start another. Whether there
    /// was one.
    ///
    /// Each process is killed, not only the postmaster told to end the others:
    /// that one can hang on the disk they wait for, and a commit that comes back
    /// from there first would still be answered. The next start recovers as
    /// after any crash.
    pub(crate) fn end_for_good(&self) -> bool {
        let last = {
            let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            state.over = true;
            state.postmaster.take()
        };
        let Some(postmaster) = last.filter(|pid| still_runs(*pid)) else {
            return false;
        };
        // Stopped, it starts no more of them.
        signal(postmaster, Signal::STOP);
        for backend in children_of(Path::new("/proc"), postmaster) {
            signal(backend, Signal::KILL);
        }
        signal(postmaster, Signal::KILL);
        true
    }
}

/// Dropped, it kills the server if one runs, and lets nobody start another.
#[derive(Debug, Default)]
pub struct ServerGuard(pub(super) ServerProcess);

impl Drop for ServerGuard {
    fn drop(&mut self) {
        if self.0.end_for_good() {
            tracing::error!("PostgreSQL still ran with nobody left to stop it; killed it");
        }
    }
}

/// Kill `top` and all that descends from it, but this process.
///
/// Each is stopped before its children are read, so it starts no more of them.
/// The last found die first: a server's backends before its postmaster, which
/// could still answer a commit, and `top` after all of them, or whoever starts
/// it again would meet its old server.
pub fn kill_with_all_it_started(top: Pid) {
    let this = rustix::process::getpid();
    let mut found = vec![top];
    let mut read = 0;
    while let Some(parent) = found.get(read).copied() {
        signal(parent, Signal::STOP);
        let children = children_of(Path::new("/proc"), parent).into_iter();
        found.extend(children.filter(|child| *child != this));
        read += 1;
    }
    for process in found.into_iter().rev() {
        signal(process, Signal::KILL);
    }
}

/// Whether `pid` is a child of this process that has not exited. One that was
/// reaped is none, whoever has its pid now. macOS names a stopped one unasked.
fn still_runs(pid: Pid) -> bool {
    let look = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
    waitid(WaitId::Pid(pid), look).is_ok_and(|seen| seen.is_none_or(|status| status.stopped()))
}

fn signal(pid: Pid, signal: Signal) {
    if let Err(e) = kill_process(pid, signal) {
        tracing::warn!(?pid, ?signal, error = %e, "Could not signal a server process");
    }
}

/// The processes whose parent is `parent`, by `proc` (`/proc`, but for tests).
/// None without one.
fn children_of(proc: &Path, parent: Pid) -> Vec<Pid> {
    let entries = std::fs::read_dir(proc).into_iter().flatten().flatten();
    entries
        .filter_map(|entry| {
            let pid = entry.file_name().to_str()?.parse().ok()?;
            let stat = std::fs::read_to_string(entry.path().join("stat")).ok()?;
            (parent_in(&stat)? == parent).then(|| Pid::from_raw(pid))?
        })
        .collect()
}

/// The parent in a line of `/proc/<pid>/stat`: the second field after the
/// program's name, which is in brackets and may hold any other.
fn parent_in(stat: &str) -> Option<Pid> {
    let (_, after) = stat.rsplit_once(')')?;
    Pid::from_raw(after.split_whitespace().nth(1)?.parse().ok()?)
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::process::Stdio;

    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::process::Command;

    use super::*;

    /// A server of one process and a child, which names the child's pid.
    fn fake_server() -> io::Result<Child> {
        Command::new("sh")
            .args(["-c", "tail -f /dev/null & echo $!; wait"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
    }

    #[tokio::test]
    async fn a_server_ended_for_good_is_gone_and_no_other_starts() {
        let server = ServerProcess::default();
        let mut postmaster = server.start(fake_server).unwrap();
        let mut said = BufReader::new(postmaster.stdout.take().unwrap()).lines();
        let backend = said.next_line().await.unwrap().unwrap();
        // Stopped, it could not tell its child to end.
        signal(state_of(&server), Signal::STOP);

        assert!(server.clone().end_for_good());
        assert!(!postmaster.wait().await.unwrap().success());
        if cfg!(target_os = "linux") {
            // The child holds the other end for as long as it lives.
            assert_eq!(said.next_line().await.unwrap(), None);
        } else {
            let backend = Pid::from_raw(backend.parse().unwrap()).unwrap();
            signal(backend, Signal::KILL);
        }
        assert!(server.start(fake_server).is_err(), "started another");
        assert!(!server.end_for_good(), "found one that had ended");
    }

    fn state_of(server: &ServerProcess) -> Pid {
        server.0.lock().unwrap().postmaster.unwrap()
    }

    /// A node, the server it runs and one of its backends. Without `/proc`
    /// only the first is found.
    #[tokio::test]
    async fn all_that_a_process_started_dies_with_it() {
        let mut node = Command::new("sh")
            .args(["-c", "sh -c 'tail -f /dev/null & echo $!; wait' & wait"])
            .stdout(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let mut said = BufReader::new(node.stdout.take().unwrap()).lines();
        said.next_line().await.unwrap().unwrap();
        let pid = Pid::from_raw(i32::try_from(node.id().unwrap()).unwrap()).unwrap();

        kill_with_all_it_started(pid);
        assert!(!node.wait().await.unwrap().success());
        if cfg!(target_os = "linux") {
            // Both others hold the pipe for as long as they live.
            assert_eq!(said.next_line().await.unwrap(), None);
        } else {
            rustix::process::kill_process_group(pid, Signal::KILL).unwrap();
        }
    }

    /// Whoever has the pid of a postmaster that was reaped is left alone.
    #[tokio::test]
    async fn only_a_child_that_runs_is_killed() {
        let server = ServerProcess::default();
        let mut ended = server.start(|| Command::new("true").spawn()).unwrap();
        ended.wait().await.unwrap();
        assert!(!server.end_for_good());
    }

    #[test]
    fn a_process_is_its_parents_whatever_it_is_called() {
        let parent = Pid::from_raw(104);
        assert_eq!(parent_in("270 (postgres) D 104 270 270 0 -1"), parent);
        assert_eq!(parent_in("271 (a) S 7 (b) S 104 271 271 0"), parent);
        assert_eq!(parent_in("271 (a"), None);
    }
}
