//! The one door by which this node's data directory is replaced.
//!
//! What is there may be the last copy of an acknowledged write but the
//! leader's. So it stays, whatever is wrong with it, until a whole clone of the
//! leader's is beside it. Only the primary of a cleared leader is cloned, and
//! that one has every acknowledged write: a clone that begins no earlier than
//! where its WAL ended when it was asked has all that this node gave its word
//! for, whatever becomes of the leader meanwhile.

use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;

use pgbattery_core::{Error, ReplicationSlot, Result, WalEnd, parse_lsn};
use rustix::fs::{StatVfs, statvfs};
use tokio::process::Command;

use super::controldata::read_last_checkpoint;
use super::follow::{LineageTerm, serves_cluster_lineage};
use super::{Supervisor, bounded_peer_conninfo, data_dir};
use crate::program::Running;

/// How many bytes a clone takes: the databases, and the WAL that is there.
const SIZE_SQL: &str = "SELECT (SELECT sum(pg_database_size(oid)) FROM pg_database) \
                        + (SELECT sum(size) FROM pg_ls_waldir());";

/// How long a clone that is given up may take to be gone.
const REAP_BUDGET: Duration = Duration::from_secs(5);

/// Comes once this node sees that the leader it follows leads no longer, or
/// another term.
///
/// A deposed leader's server goes on serving a clone to the end, which can take
/// hours. The next leader waits for this node to say what it holds meanwhile.
pub struct Deposal(Pin<Box<dyn Future<Output = ()> + Send>>);

impl Deposal {
    pub fn new(seen: impl Future<Output = ()> + Send + 'static) -> Self {
        Self(Box::pin(seen))
    }

    /// Of a leader that nobody deposes.
    #[must_use]
    pub fn never() -> Self {
        Self::new(std::future::pending())
    }

    /// Wait for it. Once it came, whatever was under way for that leader ends.
    pub async fn comes(&mut self) {
        (&mut self.0).await;
    }
}

impl fmt::Debug for Deposal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Deposal").finish_non_exhaustive()
    }
}

/// How many bytes `disk` has left; `None` if it does not say. Not every file
/// system in user space or on a network counts its blocks: it says that it has
/// none at all.
fn room_on(disk: &StatVfs) -> Option<u64> {
    (disk.f_blocks > 0).then(|| disk.f_bavail.saturating_mul(disk.f_frsize))
}

impl Supervisor {
    /// Replace this node's data directory with a clone of `source`'s, the
    /// primary of a cleared leader, and follow that.
    ///
    /// For a directory it cannot be followed from: one with no database or
    /// another cluster's, one past its history, a copy a rewind left half
    /// written, or a standby whose WAL the leader no longer holds.
    ///
    /// The clone is given up when the leader is `deposed` before it is whole:
    /// nothing is lost with it, and the next one waits for this node's answer.
    ///
    /// # Errors
    /// The directory here is as it was, unless the clone was whole. Then the
    /// next pass, or the next start, goes on from that.
    pub(super) async fn reprovision_from(
        &mut self,
        source: SocketAddr,
        lineage: LineageTerm,
        deposed: &mut Deposal,
    ) -> Result<()> {
        let data = self.config.pg_data_dir.clone();
        // A stale leader view can name an address now serving a fresh initdb,
        // and "a different cluster" then describes the source, not this node.
        let source_lineage = self.peer_lineage(source).await;
        if !serves_cluster_lineage(lineage, source_lineage) {
            metrics::counter!("pgbattery_reprovision_refused_foreign_source").increment(1);
            return Err(Error::Postgres(format!(
                "refusing to replace {} with a copy of {source}: it serves lineage \
                 {source_lineage:?}, the cluster's committed lineage is {lineage:?}",
                data.display()
            )));
        }
        metrics::counter!("pgbattery_reprovision_foreign_data_dir").increment(1);
        tracing::warn!(
            %source,
            data_dir = %data.display(),
            "Cloning the leader's data directory beside this one, to replace it"
        );
        // A write confirmed from here on might not be in the clone. A node with
        // something on record confirms none, and its server may not answer.
        if self.on_record().await?.is_none() {
            self.take_wal_only_from(None).await?;
        }
        let incoming = match self.clone_beside(source, deposed).await {
            Ok(incoming) => incoming,
            Err(e) => {
                // It has the room that the database here may need.
                data_dir::abandon(&data).await?;
                return Err(e);
            }
        };
        self.stop().await?;
        self.replace_with(&incoming).await?;
        metrics::counter!("pgbattery_data_dir_replaced").increment(1);
        self.start_on(source, lineage).await?;
        tracing::info!(%source, "Re-provisioned from the leader and restarted as a standby");
        Ok(())
    }

    /// Clone `source` into an empty directory within this node's, and name it
    /// once it is whole, synced, and known to lack nothing.
    async fn clone_beside(&self, source: SocketAddr, deposed: &mut Deposal) -> Result<PathBuf> {
        let had = self.history_of(source).await.ok_or_else(|| {
            Error::Postgres(format!(
                "{source} does not say where its WAL ends, so nothing would show what a clone lacks"
            ))
        })?;
        self.refuse_without_room(source).await?;
        let incoming = data_dir::begin(&self.config.pg_data_dir).await?;
        self.run_pg_basebackup(source, &incoming, deposed).await?;
        let last = read_last_checkpoint(&self.config.pg_bin_dir, &incoming).await?;
        let begins = last.timeline.parse().ok().zip(parse_lsn(&last.redo));
        let begins = begins.map(|(timeline, lsn)| WalEnd { timeline, lsn });
        if begins.is_none_or(|begins| begins < had.end) {
            return Err(Error::Postgres(format!(
                "the clone of {source} begins at {begins:?}, before {:?}, where that one's WAL \
                 ended when it was asked: it may lack what this node confirmed",
                had.end
            )));
        }
        Ok(incoming)
    }

    /// Refuse a clone for which there is no room beside what is here.
    ///
    /// # Errors
    /// There is none, or `source` does not say how much it takes.
    pub async fn refuse_without_room(&self, source: SocketAddr) -> Result<()> {
        let data = &self.config.pg_data_dir;
        if !data_dir::holds_database(data)? {
            return Ok(());
        }
        let size = self.query_peer(source, SIZE_SQL).await;
        let needed: u64 = size
            .and_then(|size| size.trim().parse().ok())
            .ok_or_else(|| Error::Postgres(format!("{source} does not say how large it is")))?;
        let disk = statvfs(data).map_err(std::io::Error::from)?;
        // Without an answer the clone finds out. What is here stays either way.
        let Some(free) = room_on(&disk).filter(|free| *free <= needed) else {
            return Ok(());
        };
        metrics::counter!("pgbattery_clone_refused_no_room").increment(1);
        Err(Error::Postgres(format!(
            "NO ROOM to replace {}: a clone of {source} takes {needed} bytes beside it, and {free} \
             are free. What is there stays, because it may be the last copy of an acknowledged \
             write, and this node follows nobody until there is room",
            data.display()
        )))
    }

    /// Put the whole database in `incoming`, a directory that
    /// [`data_dir::begin`] named, in the place of this node's. It has all that
    /// was on record as given up. No server may run here.
    ///
    /// # Errors
    /// It is not in place, and [`Self::complete_replacement`] may go on.
    pub async fn replace_with(&self, incoming: &Path) -> Result<()> {
        data_dir::commit(&self.config.pg_data_dir, incoming).await?;
        self.complete_replacement().await
    }

    /// Go on with a replacement that was cut short once the new database was
    /// whole. Every start does this first.
    ///
    /// # Errors
    /// It is still not in place.
    pub async fn complete_replacement(&self) -> Result<()> {
        let data = &self.config.pg_data_dir;
        if data_dir::is_committed(data)? {
            // First, so that no record of the old one is ever held against the
            // new one.
            self.forget_given_up().await?;
        }
        data_dir::complete(data).await
    }

    /// Clone `source`'s database into `dir`.
    ///
    /// Streams WAL (`-Xs`) against this node's own replication slot, so the
    /// source cannot recycle WAL the copy still needs. The copy is a standby
    /// (`-R` writes `standby.signal`) from the moment it is in place, or a
    /// crash right then would start it as a second primary.
    async fn run_pg_basebackup(
        &self,
        source: SocketAddr,
        dir: &Path,
        deposed: &mut Deposal,
    ) -> Result<()> {
        let slot = ReplicationSlot::for_node(self.config.node_id).to_string();
        let mut clone = Command::new(self.config.pg_bin_dir.join("pg_basebackup"));
        clone
            .arg("-w")
            .arg("-d")
            .arg(bounded_peer_conninfo(source, &self.config.pg_user))
            .arg("-D")
            .arg(dir)
            .arg("-Fp")
            // At once, not over the leader's next checkpoint interval.
            .arg("--checkpoint=fast")
            .arg("-Xs")
            .arg("-R")
            .arg("-S")
            .arg(&slot);
        let failed = |e| Error::Postgres(format!("Failed to run pg_basebackup: {e}"));
        let mut copying = Running::start(&mut clone).map_err(failed)?;
        let ended = tokio::select! {
            biased;
            ended = copying.wait() => Some(ended),
            () = deposed.comes() => None,
        };
        let Some(status) = ended else {
            // Gone, not only told to go: what it wrote is removed next.
            copying.kill();
            drop(tokio::time::timeout(REAP_BUDGET, copying.wait()).await);
            return Err(Error::Deposed(source));
        };
        let status = status.map_err(failed)?;
        if !status.success() {
            return Err(Error::Postgres(format!(
                "pg_basebackup from {source} failed with exit code {:?}",
                status.code()
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::fs;

    use pgbattery_core::{GivenUp, Rewind};

    use super::super::fakes::supervisor_running;
    use super::*;

    /// The leader is on timeline 2, at 0/5000000, and as large as `size` says.
    const LEADER: &str = "bin=$(dirname \"$0\")\n\
        case \"$*\" in\n\
        *history*) printf '00000002|0/5000000\\n1\\t0/4001EF0\\treason\\n' ;;\n\
        *pg_database_size*) cat \"$bin/size\" ;;\n\
        *) echo 7000 ;;\n\
        esac";

    /// Says `redo` of any directory that it is asked about.
    const CONTROL: &str = "bin=$(dirname \"$0\")\n\
        echo 'Database cluster state: in production'\n\
        echo \"Latest checkpoint's REDO location: $(cat \"$bin/redo\")\"\n\
        echo \"Latest checkpoint's TimeLineID: 2\"";

    /// Copies a database. After half of it, it hangs or fails if there is a file
    /// that says so.
    const CLONE: &str = "bin=$(dirname \"$0\")\n\
        while [ \"$1\" != -D ]; do shift; done\n\
        echo new > \"$2/PG_VERSION\"\n\
        [ ! -e \"$bin/hangs\" ] || { touch \"$bin/half\"; exec sleep 60; }\n\
        [ ! -e \"$bin/fails\" ]";

    fn node(dir: &Path) -> Supervisor {
        let programs = [
            ("psql", LEADER),
            ("pg_controldata", CONTROL),
            ("pg_basebackup", CLONE),
        ];
        let supervisor = supervisor_running(dir, &programs);
        fs::write(dir.join("size"), "1000").unwrap();
        fs::write(dir.join("redo"), "0/5000028").unwrap();
        fs::write(supervisor.config.pg_data_dir.join("PG_VERSION"), "old\n").unwrap();
        supervisor
    }

    fn version(supervisor: &Supervisor) -> String {
        fs::read_to_string(supervisor.config.pg_data_dir.join("PG_VERSION")).unwrap()
    }

    /// Whatever goes wrong, what this node holds is still there, and nothing
    /// says that it gave it up.
    #[tokio::test]
    async fn no_directory_goes_before_a_whole_clone_that_lacks_nothing() {
        let leader = "127.0.0.1:5434".parse().unwrap();
        for (file, says, because) in [
            ("fails", "", "exit code"),
            ("size", "9223372036854775807", "NO ROOM"),
            ("size", "", "how large"),
            // Taken of a node that had been put back by then.
            ("redo", "0/4FFFFFF", "may lack"),
            // Its server would serve the clone to the end all the same.
            ("hangs", "", "leads no longer"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut supervisor = node(dir.path());
            fs::write(dir.path().join(file), says).unwrap();
            let half = dir.path().join("half");
            let mut deposed = Deposal::new(async move {
                while !half.exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            });
            let lineage = LineageTerm::Unenforced;
            let clone = supervisor.reprovision_from(leader, lineage, &mut deposed);
            let refused = clone.await.unwrap_err().to_string();
            assert!(refused.contains(because), "{refused}");
            assert_eq!(version(&supervisor), "old\n", "{because}");
            assert_eq!(supervisor.record().await.unwrap(), None, "{because}");
            let left = fs::read_dir(&supervisor.config.pg_data_dir).unwrap();
            assert!(left.count() <= 2, "{because}: the clone takes room");
        }
    }

    /// A node on such a disk could never be cloned.
    #[test]
    fn a_disk_that_counts_no_blocks_is_not_a_full_one() {
        let disk = |f_blocks, f_bavail| StatVfs {
            f_blocks,
            f_bavail,
            f_frsize: 4_096,
            ..statvfs("/").unwrap()
        };
        assert_eq!(room_on(&disk(0, 0)), None);
        assert_eq!(room_on(&disk(10, 0)), Some(0));
        assert_eq!(room_on(&disk(10, 3)), Some(12_288));
    }

    /// There is no server here to start on it.
    #[tokio::test]
    async fn a_whole_clone_takes_the_place_of_what_was_there() {
        let dir = tempfile::tempdir().unwrap();
        let mut supervisor = node(dir.path());
        let end = WalEnd {
            timeline: 1,
            lsn: 7,
        };
        let rewind = Rewind::Begun;
        let held = Some(GivenUp { end, rewind });
        supervisor.set_record(held).await.unwrap();
        let leader = "127.0.0.1:5434".parse().unwrap();
        let mut stays = Deposal::never();
        let clone = supervisor.reprovision_from(leader, LineageTerm::Unenforced, &mut stays);
        clone.await.unwrap_err();
        assert_eq!(version(&supervisor), "new\n");
        assert_eq!(supervisor.record().await.unwrap(), None);
    }

    /// The process died once the clone was whole. The record says that a rewind
    /// left the old directory half done, which would have the start give the
    /// new one up too.
    #[tokio::test]
    async fn a_start_completes_a_replacement_before_it_reads_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = node(dir.path());
        let data = &supervisor.config.pg_data_dir;
        let incoming = data_dir::begin(data).await.unwrap();
        fs::write(incoming.join("PG_VERSION"), "new\n").unwrap();
        data_dir::commit(data, &incoming).await.unwrap();
        let end = WalEnd {
            timeline: 1,
            lsn: 7,
        };
        let rewind = Rewind::Begun;
        let held = Some(GivenUp { end, rewind });
        supervisor.set_record(held).await.unwrap();

        supervisor.complete_replacement().await.unwrap();
        supervisor.give_up_half_rewound().await.unwrap();
        assert!(data_dir::holds_database(data).unwrap());
        assert_eq!(version(&supervisor), "new\n");
    }
}
