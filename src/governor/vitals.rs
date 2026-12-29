//! What a node says of itself for an operator to read: whether its
//! `PostgreSQL` answers, how much room its disks have and whether they take a
//! write, and which members answer it.
//!
//! `status` and `doctor` name a fault from these (`commands::diagnosis`), and
//! nothing in the cluster decides on them. It runs apart from the reconciler,
//! whose passes may hang on the very fault that is to be named.

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use parking_lot::RwLock;
use tokio::sync::watch;
use tokio::time::timeout;

use super::disk_watch::TakesAWrite;
use super::network::{RaftRpcClient, RpcType};
use super::state_machine::{ClusterState, NodeId};
use crate::observability::metrics::{
    DISK_AVAILABLE_GAUGE, DISK_SIZE_GAUGE, DISK_TAKES_WRITES_GAUGE, PEER_ANSWERS_GAUGE,
    PG_ANSWERS_GAUGE,
};
use crate::supervisor::LivenessProbe;

/// How often a node looks at itself. Each look has every other member write to
/// its disks once.
const INTERVAL: Duration = Duration::from_secs(5);

/// How long one question may take. A member gives its own disks a second
/// before it answers.
const BUDGET: Duration = Duration::from_millis(1_500);

/// A directory whose file system this node needs room on.
#[derive(Debug, Clone)]
pub(crate) struct Volume {
    /// Its label in the metrics.
    pub holds: &'static str,
    pub path: PathBuf,
}

/// Looks at one node, again and again.
pub(crate) struct Vitals {
    pub node_id: NodeId,
    pub postgres: LivenessProbe,
    pub volumes: Vec<Volume>,
    pub takes_a_write: TakesAWrite,
    pub members: Arc<RwLock<ClusterState>>,
    pub peers: RaftRpcClient,
}

impl Vitals {
    /// Look and publish until shutdown.
    pub(crate) async fn run(self, mut shutdown_rx: watch::Receiver<bool>) {
        let looks = async {
            loop {
                tokio::join!(self.postgres(), self.disks(), self.peers());
                tokio::time::sleep(INTERVAL).await;
            }
        };
        tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|ending| *ending) => {}
            () = looks => {}
        }
    }

    async fn postgres(&self) {
        let answers = self.postgres.answers(BUDGET).await;
        metrics::gauge!(PG_ANSWERS_GAUGE).set(f64::from(u8::from(answers)));
    }

    async fn disks(&self) {
        let takes_writes = (self.takes_a_write)().await;
        metrics::gauge!(DISK_TAKES_WRITES_GAUGE).set(f64::from(u8::from(takes_writes)));
        for volume in &self.volumes {
            let path = volume.path.clone();
            // A file system that hangs keeps this thread, and its last figures.
            let room = tokio::task::spawn_blocking(move || room_on(&path));
            match timeout(BUDGET, room).await {
                Ok(Ok(Ok(room))) => room.publish(volume.holds),
                Ok(Ok(Err(e))) => {
                    tracing::debug!(holds = volume.holds, error = %e, "Could not read a disk's room");
                }
                Ok(Err(_)) | Err(_) => {
                    tracing::debug!(
                        holds = volume.holds,
                        "A disk did not say how much room it has"
                    );
                }
            }
        }
    }

    /// Every other member, and where its Raft answers.
    fn others(&self) -> Vec<(NodeId, SocketAddr)> {
        let state = self.members.read();
        let others = state
            .nodes
            .values()
            .filter(|member| member.id != self.node_id)
            .map(|member| (member.id, member.raft_addr))
            .collect();
        drop(state);
        others
    }

    /// Ask every other member. What it answers does not matter here, only
    /// that it does: a broken disk or server has a gauge of its own there.
    async fn peers(&self) {
        join_all(self.others().into_iter().map(async |(id, addr)| {
            let mut conn = None;
            let answer = self
                .peers
                .call::<_, bool>(&mut conn, addr, RpcType::CouldConfirm, &());
            let answers = matches!(timeout(BUDGET, answer).await, Ok(Ok(_)));
            metrics::gauge!(PEER_ANSWERS_GAUGE, "node" => id.to_string())
                .set(f64::from(u8::from(answers)));
        }))
        .await;
    }
}

/// Room on a file system, in bytes, for a user who is not root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Room {
    available: u64,
    size: u64,
}

impl Room {
    #[allow(clippy::cast_precision_loss, reason = "a gauge for people to read")]
    fn publish(self, holds: &'static str) {
        metrics::gauge!(DISK_AVAILABLE_GAUGE, "holds" => holds).set(self.available as f64);
        metrics::gauge!(DISK_SIZE_GAUGE, "holds" => holds).set(self.size as f64);
    }
}

fn room_on(path: &Path) -> io::Result<Room> {
    let fs = rustix::fs::statvfs(path)?;
    Ok(Room {
        available: fs.f_bavail.saturating_mul(fs.f_frsize),
        size: fs.f_blocks.saturating_mul(fs.f_frsize),
    })
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    #[test]
    fn room_is_read_in_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let room = room_on(dir.path()).unwrap();
        assert!(room.available <= room.size, "{room:?}");
        // No test machine has a disk under 64 MB: blocks would fall below it.
        assert!(room.size > 64 << 20, "{room:?}");
    }

    #[test]
    fn a_missing_directory_has_no_room_to_report() {
        assert!(room_on(Path::new("/nonexistent/pgbattery")).is_err());
    }
}
