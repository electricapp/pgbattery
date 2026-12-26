//! The components a node's write authority rests on, and what ends with them.

use std::fmt::Display;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{error, info};

use super::disk_watch::Disks;
use super::pg_control::{PgControl, PgFence};
use super::reconciler::{Driver, Management};
use super::{Governor, SharedLeaseState, disk_watch, fence};

/// Raft, the reconciler and the lease fence of one node, ready to run.
pub(crate) struct Core<P, M, F, R, D> {
    pub governor: Governor,
    pub reconciler: Driver<P, M>,
    /// The fence's own session, taken once: it never waits on the supervisor
    /// lock after this.
    pub fence_session: F,
    pub lease: SharedLeaseState,
    /// Answers the other nodes' Raft RPCs until shutdown.
    pub rpc_server: R,
    pub disks: D,
}

impl<P, M, F, R, D> Core<P, M, F, R, D>
where
    P: PgControl + 'static,
    M: Management,
    F: PgFence + 'static,
    R: Future<Output = crate::error::Result<()>> + Send + 'static,
    D: Disks + 'static,
{
    pub(crate) fn spawn(
        self,
        shutdown_tx: &watch::Sender<bool>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        let Self {
            mut governor,
            reconciler,
            fence_session,
            lease,
            rpc_server,
            disks,
        } = self;
        vec![
            spawn_component(
                "disk-watch",
                shutdown_tx,
                disk_watch::run(disks, lease.clone(), shutdown_rx.clone()),
            ),
            spawn_component("governor", shutdown_tx, async move { governor.run().await }),
            spawn_component("reconciler", shutdown_tx, async move {
                reconciler.run().await;
                Ok::<(), std::convert::Infallible>(())
            }),
            spawn_component("raft-rpc", shutdown_tx, rpc_server),
            spawn_component(
                "lease-fence",
                shutdown_tx,
                fence::run(fence_session, lease, shutdown_rx),
            ),
        ]
    }
}

/// Spawn a component this node cannot run without: however it ends, by
/// return, error or panic, the node shuts down with it. A node that lost
/// its lease fence, reconciler or Raft core still answers, and wrongly.
pub(crate) fn spawn_component<F, E>(
    name: &'static str,
    shutdown_tx: &watch::Sender<bool>,
    fut: F,
) -> JoinHandle<()>
where
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: Display + Send + 'static,
{
    let shutdown_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        match tokio::spawn(fut).await {
            Ok(Ok(())) => info!(component = name, "Component ended"),
            Ok(Err(e)) => error!(error = %e, component = name, "Component failed"),
            Err(e) => error!(error = %e, component = name, "Component panicked"),
        }
        shutdown_tx.send_replace(true);
    })
}
