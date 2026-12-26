//! Shuts down a leader whose disk takes no more writes.
//!
//! A disk that hangs fails nothing. Heartbeats need none, so the leader keeps
//! its quorum while every commit waits, though its followers' disks are sound
//! and could serve. If only writes hang, `SELECT 1` goes on answering. If reads
//! do too it stops, but the reconciler, whose passes hang on the same disk,
//! takes over a minute to act on that. So this runs apart from it.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::time::{Duration, SystemTime};

use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tracing::{error, warn};

use super::SharedLeaseState;
use crate::error::{Error, Result};

/// How often a leader's disks are written to, and a write that has yet to end is
/// looked at again.
const INTERVAL: Duration = Duration::from_secs(1);

/// How many looks a write may take. Counted, so that a process that was
/// suspended does not take the time it lost for its disk's. A healthy disk of
/// 40 MB/s needed 0.5 s for one under a bulk load.
const LOOKS: u32 = 10;

/// The disks a leader's commits wait for.
pub(crate) trait Disks: Send + Sync {
    /// Have one small write on each of them, however long that takes.
    fn write(&self) -> impl Future<Output = io::Result<()>> + Send;
}

/// The directories of the WAL and of the Raft store.
#[derive(Debug)]
pub(crate) struct DataDisks(pub Vec<PathBuf>);

impl Disks for DataDisks {
    async fn write(&self) -> io::Result<()> {
        let dirs = self.0.clone();
        let touch_all = move || dirs.iter().try_for_each(|dir| touch(dir));
        tokio::task::spawn_blocking(touch_all).await?
    }
}

/// Set the directory's time, which a sync has to put on the disk and which
/// leaves nothing behind.
fn touch(dir: &Path) -> io::Result<()> {
    let dir = File::open(dir)?;
    dir.set_modified(SystemTime::now())?;
    dir.sync_all()
}

/// Watch the disks of this node while it leads, until shutdown.
///
/// # Errors
/// It leads and its disk hangs: another has to.
pub(crate) async fn run<D: Disks>(
    disks: D,
    lease: SharedLeaseState,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    tokio::select! {
        biased;
        _ = shutdown_rx.wait_for(|ending| *ending) => Ok(()),
        () = hangs_under_a_leader(&disks, &lease) => {
            metrics::counter!("pgbattery_leader_disk_hung_shutdowns").increment(1);
            error!(looks = LOOKS, "This leader's disk takes no writes; shutting down for failover");
            Err(Error::Storage(format!(
                "the disk under this leader has not taken a write for {LOOKS} s"
            )))
        }
    }
}

/// Until a write has hung for [`LOOKS`] while this node leads.
async fn hangs_under_a_leader<D: Disks>(disks: &D, lease: &SharedLeaseState) {
    loop {
        sleep(INTERVAL).await;
        if !lease.read().is_leader() {
            continue;
        }
        let mut write = pin!(disks.write());
        let mut looks = 0;
        // One at a time: a write that hangs keeps its thread.
        let written = loop {
            if let Ok(written) = timeout(INTERVAL, &mut write).await {
                break written;
            }
            looks += 1;
            if looks >= LOOKS && lease.read().is_leader() {
                return;
            }
        };
        // One that fails is for `PostgreSQL` and Raft to act on, which it fails
        // too.
        if let Err(e) = written {
            warn!(error = %e, "Could not write to this leader's disk");
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::governor::lease::tests::promising_leader;

    /// Takes this many writes, and hangs on the next.
    struct HangsAfter(AtomicU32);

    impl Disks for HangsAfter {
        async fn write(&self) -> io::Result<()> {
            if self.0.load(Ordering::Relaxed) == 0 {
                std::future::pending::<()>().await;
            }
            self.0.fetch_sub(1, Ordering::Relaxed);
            Ok(())
        }
    }

    /// Whether a node is shut down within a minute.
    async fn is_shut_down(writes: u32, leads: bool) -> bool {
        let (lease, _) = promising_leader();
        if !leads {
            lease.write().update_from_raft(false, None);
        }
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let watched = run(HangsAfter(AtomicU32::new(writes)), lease, shutdown_rx);
        let ended = timeout(Duration::from_mins(1), watched).await;
        ended.is_ok_and(|ended| ended.is_err())
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_leader_on_a_disk_that_hangs_is_shut_down() {
        assert!(is_shut_down(0, true).await);
        assert!(is_shut_down(5, true).await, "it worked at first");
        assert!(!is_shut_down(0, false).await, "a follower");
        assert!(!is_shut_down(u32::MAX, true).await, "a disk that works");
    }

    /// It is written to for as long as the node leads, and keeps nothing.
    #[tokio::test]
    async fn a_directory_is_written_to_and_left_as_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let long_ago = SystemTime::UNIX_EPOCH + Duration::from_hours(1);
        let opened = File::open(dir.path()).unwrap();
        opened.set_modified(long_ago).unwrap();
        DataDisks(vec![dir.path().to_path_buf()])
            .write()
            .await
            .unwrap();
        assert!(opened.metadata().unwrap().modified().unwrap() > long_ago);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        let gone = DataDisks(vec![dir.path().join("pg_wal")]);
        assert_eq!(
            gone.write().await.unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}
