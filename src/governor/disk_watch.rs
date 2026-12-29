//! Shuts down a leader whose disk takes no more writes, keeps it out of the
//! cluster until it does, and says of any node whether its disk does.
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
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures_util::FutureExt as _;
use futures_util::future::BoxFuture;
use tokio::sync::{Mutex, watch};
use tokio::time::{sleep, timeout};
use tracing::{error, warn};

use super::SharedLeaseState;
use crate::error::{Error, Result};
use crate::observability::metrics::DISK_TAKES_WRITES_GAUGE;
use crate::supervisor::Whereabouts;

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

/// The disks of a node, wherever its database is at each write.
#[derive(Debug, Clone)]
pub(crate) struct NodeDisks {
    pub database: Whereabouts,
    pub raft: PathBuf,
}

impl Disks for NodeDisks {
    async fn write(&self) -> io::Result<()> {
        let wal = self.database.data_dir().join("pg_wal");
        DataDisks(vec![wal, self.raft.clone()]).write().await
    }
}

/// Of the same disks, those that a directory is there to say something of. One
/// that is about to be cloned or replaced is no fault of its disk.
#[derive(Debug, Clone)]
pub(crate) struct DisksInUse(pub NodeDisks);

impl Disks for DisksInUse {
    async fn write(&self) -> io::Result<()> {
        let dirs = [
            self.0.database.data_dir().join("pg_wal"),
            self.0.raft.clone(),
        ];
        let touch_those_there = move || {
            let written = dirs.iter().map(|dir| touch(dir));
            written
                .filter(|end| !matches!(end, Err(e) if e.kind() == io::ErrorKind::NotFound))
                .collect::<io::Result<()>>()
        };
        tokio::task::spawn_blocking(touch_those_there).await?
    }
}

/// Says whether a node's disks take a write now.
pub(crate) type TakesAWrite = Arc<dyn Fn() -> BoxFuture<'static, bool> + Send + Sync>;

/// For whoever asks that of `disks`: a write that has not ended in a second is
/// a no. They are written to one at a time, since one that hangs keeps its
/// thread.
pub(crate) fn takes_a_write<D: Disks + 'static>(disks: D) -> TakesAWrite {
    let disks = Arc::new(Mutex::new(disks));
    Arc::new(move || {
        let alone = Arc::clone(&disks).lock_owned();
        let written = async {
            let disks = alone.await;
            // By itself: it goes on when nobody waits for the answer.
            tokio::spawn(async move { disks.write().await }).await
        };
        let answer = timeout(INTERVAL, written);
        async { matches!(answer.await, Ok(Ok(Ok(())))) }.boxed()
    })
}

/// Set the directory's time, which a sync has to put on the disk and which
/// leaves nothing behind.
fn touch(dir: &Path) -> io::Result<()> {
    let dir = File::open(dir)?;
    dir.set_modified(SystemTime::now())?;
    dir.sync_all()
}

/// Until each disk of this node has taken a write, however long that is. A node
/// starts no Raft before: one that shut down over a disk that hangs would stand
/// again a second later, and win.
pub(crate) async fn until_written<D: Disks>(disks: &D) {
    let mut write = pin!(disks.write());
    let written = if let Ok(written) = timeout(INTERVAL, &mut write).await {
        written
    } else {
        warn!("This node's disk takes no writes; it stays out of the cluster until it does");
        // What `status` names it by, before the task that keeps it runs.
        metrics::gauge!(DISK_TAKES_WRITES_GAUGE).set(0.0);
        write.await
    };
    // A node that has yet to clone has no WAL to write to.
    if let Err(e) = written {
        warn!(error = %e, "Could not write to this node's disk");
    }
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
            lease.write().update_from_raft(None, None);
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

    /// Counts the writes that begin, of which none ends.
    struct Hangs(Arc<AtomicU32>);

    impl Disks for Hangs {
        async fn write(&self) -> io::Result<()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            std::future::pending().await
        }
    }

    /// Asked for as long as it hangs, it would have a thread kept each time.
    #[tokio::test(start_paused = true)]
    async fn a_disk_that_hangs_takes_no_write_and_is_not_sent_another() {
        let begun = Arc::new(AtomicU32::new(0));
        let hangs = takes_a_write(Hangs(Arc::clone(&begun)));
        assert!(!hangs().await);
        assert!(!hangs().await);
        assert_eq!(begun.load(Ordering::Relaxed), 1);
        let works = takes_a_write(HangsAfter(AtomicU32::new(2)));
        assert!(works().await);
        assert!(works().await);
        assert!(!works().await);
        let gone = DataDisks(vec![PathBuf::from("no/such/pg_wal")]);
        assert!(!takes_a_write(gone)().await);
    }

    /// An upgrade and its rollback leave the directory a node started with.
    #[tokio::test]
    async fn the_disks_are_those_of_where_the_database_is_now() {
        let dir = tempfile::tempdir().unwrap();
        let data = |name: &str| dir.path().join(name);
        std::fs::create_dir_all(data("old/pg_wal")).unwrap();
        std::fs::create_dir_all(data("new/pg_wal")).unwrap();
        let mut home = pgbattery_supervisor::Home::new(data("bin"), data("old"));
        let disks = NodeDisks {
            database: home.whereabouts(),
            raft: dir.path().to_path_buf(),
        };
        let take_a_write = takes_a_write(disks.clone());
        assert!(take_a_write().await);

        std::fs::rename(data("old"), data("discarded")).unwrap();
        assert!(!take_a_write().await, "nothing is where it looks");
        let in_use = takes_a_write(DisksInUse(disks));
        assert!(in_use().await, "a directory that is away is no broken disk");

        home.moves_to(data("bin"), data("new"));
        assert!(take_a_write().await, "it looks where the database is");
        assert!(in_use().await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_stays_out_until_its_disk_has_taken_a_write() {
        let within_an_hour = |writes| async move {
            let disks = HangsAfter(AtomicU32::new(writes));
            timeout(Duration::from_hours(1), until_written(&disks)).await
        };
        assert!(within_an_hour(0).await.is_err(), "a disk that hangs");
        assert!(within_an_hour(1).await.is_ok(), "a disk that works");
        let to_be_cloned = DataDisks(vec![PathBuf::from("no/such/pg_wal")]);
        until_written(&to_be_cloned).await;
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
