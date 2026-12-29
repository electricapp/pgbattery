//! A node's process that is stopped is killed by its guard, and its clients
//! learn of it.

#![allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

use std::io::{BufRead as _, BufReader, ErrorKind, Read as _};
use std::net::{TcpListener, TcpStream};
use std::os::unix::process::ExitStatusExt as _;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use rustix::process::{Pid, Signal, kill_process, test_kill_process};

/// Ends a hang.
const HANG: Duration = Duration::from_secs(60);

/// Not a test of its own: the process that those below stop. It is guarded as a
/// node is, and takes connections as a gateway does.
#[test]
#[ignore = "started by the other tests"]
fn guarded_process() {
    pgbattery::guard::watch_over_this_process(PathBuf::from(env!("CARGO_BIN_EXE_pgbattery")))
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    println!("\nport {}", listener.local_addr().unwrap().port());
    let clients: Vec<_> = listener.incoming().collect();
    drop(clients);
}

/// Start [`guarded_process`], and return it with the port it listens on.
fn node() -> (Child, u16) {
    let mut node = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "guarded_process", "--ignored", "--nocapture"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = BufReader::new(node.stdout.take().unwrap()).lines();
    let port = lines
        .map_while(Result::ok)
        .find_map(|line| line.strip_prefix("port ")?.parse().ok())
        .unwrap();
    (node, port)
}

fn pid_of(process: &Child) -> Pid {
    Pid::from_raw(i32::try_from(process.id()).unwrap()).unwrap()
}

#[test]
fn a_stopped_process_lets_its_clients_go() {
    let (mut node, port) = node();
    let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
    client.set_read_timeout(Some(HANG)).unwrap();

    kill_process(pid_of(&node), Signal::STOP).unwrap();
    // The kernel still takes connections for it, and its clients wait on them.
    TcpStream::connect(("127.0.0.1", port)).unwrap();

    // The client's end closes, or is reset.
    let heard = client.read(&mut [0; 1]);
    let let_go =
        !heard.is_err_and(|e| matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut));
    if !let_go {
        node.kill().unwrap();
    }
    let ended = node.wait().unwrap();
    assert!(
        let_go,
        "the client still waits on a process that is stopped"
    );
    assert_eq!(ended.signal(), Some(Signal::KILL.as_raw()));
    assert!(TcpStream::connect(("127.0.0.1", port)).is_err());
}

/// The guard of `node`, once it runs.
fn guard_of(node: &Child) -> Pid {
    loop {
        let children = Command::new("pgrep")
            .args(["-P", &node.id().to_string()])
            .output()
            .unwrap();
        let children = String::from_utf8(children.stdout).unwrap();
        if let Some(guard) = children.lines().next() {
            return Pid::from_raw(guard.trim().parse().unwrap()).unwrap();
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// As when their container or machine is paused, or somebody signals pgbattery
/// by its name: an old leader that wakes up must do so as itself.
#[test]
fn a_process_stopped_together_with_its_guard_wakes_up_with_it() {
    /// Longer than the guard bears with a stopped node.
    const SUSPENDED: Duration = Duration::from_secs(8);
    /// As many looks as it takes the guard to act.
    const LOOKED_AGAIN: Duration = Duration::from_secs(6);

    let (mut node, port) = node();
    let both = [pid_of(&node), guard_of(&node)];
    for pid in both {
        kill_process(pid, Signal::STOP).unwrap();
    }
    std::thread::sleep(SUSPENDED);
    for pid in both {
        kill_process(pid, Signal::CONT).unwrap();
    }
    std::thread::sleep(LOOKED_AGAIN);
    assert!(node.try_wait().unwrap().is_none(), "killed as it woke up");
    TcpStream::connect(("127.0.0.1", port)).unwrap();

    // However the node ends, its guard ends too.
    node.kill().unwrap();
    node.wait().unwrap();
    let deadline = std::time::Instant::now() + HANG;
    while test_kill_process(both[1]).is_ok() {
        assert!(std::time::Instant::now() < deadline, "the guard lives on");
        std::thread::sleep(Duration::from_millis(20));
    }
}
