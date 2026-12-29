//! Ends a node's process that somebody stopped.
//!
//! A stopped process keeps its connections. The kernel goes on taking new ones
//! for it and acknowledging what clients send, so they wait for as long as it
//! lasts, though the cluster has long elected past it. Killed, it lets them go
//! at once, and they find another node.
//!
//! It takes a second process, since what stops one stops all its threads. It
//! acts on what the kernel says of the node, never on a silence: one that is
//! only slow, or whose runtime is blocked, is not for it to judge.
//!
//! What freezes the whole machine or container freezes the guard with it.
//! There a client's own timeouts have to do (`docs/DEPLOYMENT.md`).

use std::ffi::{OsStr, OsString};
use std::io::{self, Write as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use rustix::process::{Pid, getpid, getppid};

/// The argument that makes this program a guard.
const COMMAND: &str = "guard";

/// How often the guard looks at the node.
const LOOK: Duration = Duration::from_secs(1);

/// How many looks in a row have to find the node stopped. Longer than the
/// cluster takes to elect past it. Counted, not timed: a guard that was
/// suspended together with the node has not looked meanwhile.
const LOOKS: u32 = 5;

/// How long the node goes without a guard that somebody ended.
const REPLACE_AFTER: Duration = Duration::from_secs(1);

/// Whether this process was started as a guard.
#[must_use]
pub fn is_this_process() -> bool {
    let mut args = std::env::args_os().skip(1);
    args.next().as_deref() == Some(OsStr::new(COMMAND)) && args.next().is_none()
}

/// Have a guard end this process should it be stopped. `program` is this one's.
///
/// # Errors
/// The guard, or the thread that replaces one that ended, does not start.
pub fn watch_over_this_process(program: PathBuf) -> io::Result<()> {
    if getpid().is_init() {
        // The kernel takes no SIGKILL for it from inside its own namespace.
        tracing::warn!(
            "pgbattery is process 1 of its container, which nothing in there can kill. Run it \
             under an init (`docker run --init`), or its clients wait for as long as it is stopped"
        );
        return Ok(());
    }
    // Under the name this process goes by, so that who signals pgbattery by
    // its name reaches both.
    let name = std::env::args_os()
        .next()
        .unwrap_or_else(|| "pgbattery".into());
    let mut guard = start(&program, &name)?;
    let replace = move || {
        loop {
            // Waiting for a child closes its input unless that was taken, and
            // the guard ends when its input does.
            let alive = guard.stdin.take();
            let ended = guard.wait();
            drop(alive);
            tracing::debug!(?ended, "The guard of this process ended; starting another");
            guard = loop {
                std::thread::sleep(REPLACE_AFTER);
                match start(&program, &name) {
                    Ok(another) => break another,
                    Err(e) => tracing::warn!(error = %e, "Nothing watches over this process"),
                }
            };
        }
    };
    let thread = std::thread::Builder::new().name("guard".to_string());
    thread.spawn(replace).map(drop)
}

fn start(program: &Path, name: &OsString) -> io::Result<Child> {
    Command::new(program)
        .arg0(name)
        .arg(COMMAND)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        // Whoever interrupts the node from its terminal means the node, which
        // may take a while to shut down.
        .process_group(0)
        .spawn()
}

/// Be the guard of the process that started this one, until that ends.
///
/// Its server dies with it, as in a crash of the node: left running, it would
/// keep the next process from starting one.
pub fn run() {
    let Some(node) = getppid() else {
        return;
    };
    std::thread::spawn(|| {
        // Nothing is ever written: it ends when the node does.
        drop(io::copy(&mut io::stdin(), &mut io::sink()));
        std::process::exit(0);
    });
    let mut stopped = 0;
    // For as long as it is the parent, the pid is still the node's.
    while getppid() == Some(node) {
        std::thread::sleep(LOOK);
        stopped = if is_stopped(node) { stopped + 1 } else { 0 };
        if stopped >= LOOKS {
            let told = writeln!(
                io::stderr(),
                "pgbattery {} has been stopped for {LOOKS} s; killing it to let its clients go",
                node.as_raw_nonzero(),
            );
            drop(told);
            crate::supervisor::kill_with_all_it_started(node);
            return;
        }
    }
}

/// Whether a signal stopped `pid`. One that a debugger holds is not.
#[cfg(target_os = "linux")]
fn is_stopped(pid: Pid) -> bool {
    let stat = std::fs::read_to_string(format!("/proc/{}/stat", pid.as_raw_nonzero()));
    stat.is_ok_and(|stat| state_in(&stat) == Some('T'))
}

/// Whether a signal stopped `pid`.
#[cfg(not(target_os = "linux"))]
fn is_stopped(pid: Pid) -> bool {
    let pid = pid.as_raw_nonzero().to_string();
    let state = Command::new("ps")
        .args(["-o", "state=", "-p", &pid])
        .output();
    state.is_ok_and(|state| state.stdout.starts_with(b"T"))
}

/// The state in a line of `/proc/<pid>/stat`: the first field after the
/// program's name, which is in brackets and may hold any other.
#[cfg(any(target_os = "linux", test))]
fn state_in(stat: &str) -> Option<char> {
    let (_, after) = stat.rsplit_once(')')?;
    after.trim_start().chars().next()
}

#[cfg(test)]
mod tests {
    use super::state_in;

    #[test]
    fn a_state_is_read_past_any_name() {
        assert_eq!(state_in("270 (pgbattery) T 104 270 270 0 -1"), Some('T'));
        assert_eq!(state_in("271 (a) T 7 (b) S 104 271 271 0"), Some('S'));
        assert_eq!(state_in("272 (traced) t 104"), Some('t'));
        assert_eq!(state_in("273 (cut"), None);
    }
}
