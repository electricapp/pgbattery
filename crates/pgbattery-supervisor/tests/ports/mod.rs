//! Ports for the servers that tests start.

use std::net::TcpListener;
use std::sync::atomic::{AtomicU16, Ordering};

/// A port for one server, given to no other in this process.
///
/// Not one that the system picks: it picks from the same ports for every
/// connection that is made before the server gets there. Those begin at 32768
/// on Linux and at 49152 on macOS.
pub(super) fn for_a_server() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let first = 10_000 + u16::try_from(std::process::id() % 200).unwrap_or_default() * 100;
    loop {
        let port = first + NEXT.fetch_add(1, Ordering::Relaxed);
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}
