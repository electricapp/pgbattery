//! The components a node's write authority rests on, and what ends with them.

use std::convert::Infallible;
use std::fmt::Display;
use std::time::Duration;

use tokio::sync::{oneshot, watch};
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
        // Dropped with the reconciler, however that ends.
        let (until_it_ends, its_end) = oneshot::channel::<Infallible>();
        vec![
            spawn_component(
                "disk-watch",
                shutdown_tx,
                disk_watch::run(disks, lease.clone(), shutdown_rx),
            ),
            spawn_component("governor", shutdown_tx, async move { governor.run().await }),
            spawn_component("reconciler", shutdown_tx, async move {
                let _until_it_ends = until_it_ends;
                reconciler.run().await;
                Ok::<(), Infallible>(())
            }),
            spawn_component("raft-rpc", shutdown_tx, rpc_server),
            spawn_component(
                "lease-fence",
                shutdown_tx,
                fence::run(fence_session, lease, async { drop(its_end.await) }),
            ),
        ]
    }
}

/// How long a node that shuts down waits for its components. A call that one of
/// them made may hang on its disk.
const COMPONENTS_END_WITHIN: Duration = Duration::from_secs(30);

/// Wait for the components of a node that shuts down, and then end the server
/// that they may have left.
pub(crate) async fn until_ended(components: Vec<JoinHandle<()>>, end_server: impl FnOnce()) {
    let all = async {
        for component in components {
            // Each logs its own failure as it ends.
            drop(component.await);
        }
    };
    if tokio::time::timeout(COMPONENTS_END_WITHIN, all)
        .await
        .is_err()
    {
        error!(
            waited = ?COMPONENTS_END_WITHIN,
            "A component of this node hangs, and the shutdown goes on without it"
        );
    }
    end_server();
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
