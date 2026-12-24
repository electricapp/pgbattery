//! What this node gave up with its data directory and has yet to get back.
//!
//! A new leader opens on what a majority says it holds. A node that replaces
//! its directory may have held the last copy of an acknowledged write, so how
//! far that went is on record first, and is its answer (`settled_wal`) until
//! its running server has all of it again.
//!
//! There is never both a record and a sync name, so the node has confirmed
//! nothing the record does not cover: every start takes the name away, and
//! [`Supervisor::given_up`] ends the record before a re-point gives it back.
//!
//! The record is not in the directory: `pg_rewind` removes what its source
//! does not have.

use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};

use pgbattery_core::{Error, GivenUp, Result, Rewind, WalEnd};

use super::standing::{Divergence, WalStanding};
use super::{Supervisor, data_dir};

/// Where a supervisor keeps its [`GivenUp`].
pub trait GivenUpStore: Debug + Send + Sync {
    /// # Errors
    /// The record could not be read.
    fn load(&self) -> Result<Option<GivenUp>>;
    /// Durable once it returns.
    ///
    /// # Errors
    /// Nothing may be built on the change.
    fn save(&self, given_up: Option<GivenUp>) -> Result<()>;
}

/// A record that ends with the process, for a server no cluster asks.
#[derive(Debug, Default)]
pub struct InMemory(Mutex<Option<GivenUp>>);

impl GivenUpStore for InMemory {
    fn load(&self) -> Result<Option<GivenUp>> {
        Ok(*self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn save(&self, given_up: Option<GivenUp>) -> Result<()> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = given_up;
        Ok(())
    }
}

impl Supervisor {
    /// Off the runtime's threads: a write waits for the disk.
    async fn in_store<T: Send + 'static>(
        &self,
        work: impl FnOnce(&dyn GivenUpStore) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let store = Arc::clone(&self.given_up);
        tokio::task::spawn_blocking(move || work(store.as_ref()))
            .await
            .map_err(|e| Error::Postgres(format!("record of what was given up: {e}")))?
    }

    pub(super) async fn record(&self) -> Result<Option<GivenUp>> {
        self.in_store(|store| store.load()).await
    }

    pub(super) async fn set_record(&self, record: Option<GivenUp>) -> Result<()> {
        self.in_store(move |store| store.save(record)).await
    }

    /// What this node gave up. One that recovered in place gave nothing up.
    pub(super) async fn on_record(&self) -> Result<Option<GivenUp>> {
        let record = self.record().await?;
        Ok(record.filter(|given_up| given_up.rewind != Rewind::InPlace))
    }

    /// Where the WAL of this node ended as it crashed as a primary, if it had to
    /// recover in place, which wrote past that.
    pub(super) async fn recovered_from(&self) -> Result<Option<WalEnd>> {
        let record = self.record().await?;
        let in_place = record.filter(|given_up| given_up.rewind == Rewind::InPlace);
        Ok(in_place.map(|given_up| given_up.end))
    }

    /// How far the WAL went that this node gave up and does not hold again.
    ///
    /// The record ends here, once the running server has all of it. One on a
    /// later timeline has: the leader that began that was cleared, so it had
    /// every write acknowledged before (`governor::settlement::covers`).
    ///
    /// # Errors
    /// The record could not be read, or not removed.
    pub async fn given_up(&self) -> Result<Option<WalEnd>> {
        let Some(GivenUp { end, rewind }) = self.record().await? else {
            return Ok(None);
        };
        if rewind == Rewind::InPlace {
            // Promoted, or on a leader's history, it has only WAL that counts.
            if self.has_postmaster() && !self.crashed_as_primary().await {
                self.forget_given_up().await?;
            }
            return Ok(None);
        }
        let now = self.session.wal_end().await.ok().flatten();
        if now.is_none_or(|now| now < end) {
            return Ok(Some(end));
        }
        self.forget_given_up().await?;
        tracing::info!(?end, ?now, "Holds again all that it gave up");
        Ok(None)
    }

    /// Drop the record. By itself only where the cluster's log says that what
    /// this node held is superseded: its timelines are of another count then.
    ///
    /// # Errors
    /// The record could not be removed.
    pub async fn forget_given_up(&self) -> Result<()> {
        self.set_record(None).await
    }

    /// Have it on record that no acknowledged write past `end` is only here.
    ///
    /// A record that is there keeps its end: this node has confirmed nothing
    /// since, and its directory may hold less by now.
    pub(super) async fn give_up(&self, end: WalEnd, rewind: Rewind) -> Result<()> {
        let first = self.on_record().await?;
        let end = first.map_or(end, |first| first.end);
        self.set_record(Some(GivenUp { end, rewind })).await
    }

    /// Note in the record, if there is one, what the directory is by now.
    pub(super) async fn set_rewind(&self, rewind: Rewind) -> Result<()> {
        match self.on_record().await? {
            Some(before) if before.rewind != rewind => self.give_up(before.end, rewind).await,
            Some(_) | None => Ok(()),
        }
    }

    /// Before this directory is cleared for a copy of `leader`'s: give up what
    /// both hold. Past the point where the two part nothing was acknowledged,
    /// or that leader would not have been cleared.
    ///
    /// Without a record this node says nothing until the copy is whole. That is
    /// so where it cannot tell: a stopped standby knows what it replayed and not
    /// what it had received, and a crashed primary not what it lost.
    pub(super) async fn give_up_for(&self, leader: SocketAddr) -> Result<()> {
        if !data_dir::holds_database(&self.config.pg_data_dir)? || self.on_record().await?.is_some()
        {
            return Ok(());
        }
        self.take_wal_only_from(None).await?;
        let shared = match self.standing_against(leader).await {
            WalStanding::Past(Divergence { fork, .. }) => Some(fork),
            WalStanding::On if self.has_postmaster() => self.session.wal_end().await?,
            WalStanding::On | WalStanding::Short | WalStanding::Unplaced | WalStanding::Unknown => {
                None
            }
        };
        match shared {
            Some(end) => self.give_up(end, Rewind::None).await,
            None => Ok(()),
        }
    }

    /// Stop, to have a backup put in this directory's place, which may be older
    /// than what this node confirmed.
    ///
    /// # Errors
    /// The server did not stop, or it cannot say where its WAL ends. The
    /// directory has to stay.
    pub async fn stop_for_restore(&mut self) -> Result<()> {
        if !data_dir::is_empty(&self.config.pg_data_dir) && self.on_record().await?.is_none() {
            self.take_wal_only_from(None).await?;
            let end = self.wal_end().await?.ok_or_else(|| {
                Error::Postgres("this node has yet to replay its WAL to the end".to_string())
            })?;
            self.give_up(end, Rewind::None).await?;
        }
        self.stop().await?;
        self.set_rewind(Rewind::None).await
    }

    /// Give up what a `pg_rewind` left that began and did not end: a mix of two
    /// databases. At a start, it died with the process before this one.
    ///
    /// # Errors
    /// The directory could not be given up, or the record not changed.
    pub async fn give_up_half_rewound(&self) -> Result<()> {
        let on_record = self.on_record().await?;
        if on_record.is_some_and(|given_up| given_up.rewind == Rewind::Begun) {
            data_dir::give_up(&self.config.pg_data_dir)?;
            self.set_rewind(Rewind::None).await?;
        }
        Ok(())
    }

    /// Whether this directory still lacks WAL of a leader it was rewound onto,
    /// and `leader` is another. What it lacks may be gone with that one, and a
    /// server would wait for it for ever.
    pub(super) async fn lost_its_source(&self, leader: SocketAddr) -> Result<bool> {
        let on_record = self.on_record().await?;
        let source = on_record.map(|given_up| given_up.rewind);
        Ok(matches!(source, Some(Rewind::Onto(source)) if source != leader))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::super::LineageTerm;
    use super::super::fakes::supervisor_running;
    use super::*;

    /// A disk that takes no more writes.
    #[derive(Debug)]
    struct Full;

    impl GivenUpStore for Full {
        fn load(&self) -> Result<Option<GivenUp>> {
            Ok(None)
        }

        fn save(&self, _: Option<GivenUp>) -> Result<()> {
            Err(Error::Storage("no space left on device".to_string()))
        }
    }

    /// The directory may hold the last copy of an acknowledged write but the
    /// leader's, and nothing would say so.
    #[tokio::test]
    async fn no_directory_is_cleared_that_is_not_on_record() {
        let dir = tempfile::tempdir().unwrap();
        // It stopped on timeline 1, 272 bytes past where the leader left that.
        let mut supervisor = supervisor_running(
            dir.path(),
            &[
                (
                    "pg_controldata",
                    "echo 'Database cluster state: shut down'\n\
                     echo 'Latest checkpoint location: 0/4002000'\n\
                     echo \"Latest checkpoint's TimeLineID: 1\"",
                ),
                (
                    "psql",
                    "case \"$*\" in\n\
                     *history*) printf '00000002|0/5003A10\\n1\\t0/4001EF0\\treason\\n' ;;\n\
                     *) echo 7000 ;;\n\
                     esac",
                ),
                ("pg_basebackup", "exit 1"),
            ],
        );
        let data = supervisor.config.pg_data_dir.clone();
        std::fs::write(data.join("PG_VERSION"), "18\n").unwrap();
        let leader = "127.0.0.1:5434".parse().unwrap();

        let kept = std::mem::replace(&mut supervisor.given_up, Arc::new(Full));
        let clone = supervisor.reprovision_from(leader, LineageTerm::Unenforced);
        clone.await.unwrap_err();
        assert!(data_dir::holds_database(&data).unwrap());

        supervisor.given_up = kept;
        let (timeline, lsn) = (1, 0x0400_1EF0);
        let shared = WalEnd { timeline, lsn };
        // The second finds the directory that the first emptied.
        for _ in 0..2 {
            let clone = supervisor.reprovision_from(leader, LineageTerm::Unenforced);
            clone.await.unwrap_err();
            assert!(!data_dir::holds_database(&data).unwrap());
            assert_eq!(supervisor.given_up().await.unwrap(), Some(shared));
        }

        // Whatever is given up next was not confirmed since.
        for lsn in [0, u64::MAX] {
            let next = WalEnd { timeline, lsn };
            supervisor.give_up(next, Rewind::None).await.unwrap();
            assert_eq!(supervisor.given_up().await.unwrap(), Some(shared));
        }
    }

    /// Its server does not say where its WAL ends, and a backup may be older.
    #[tokio::test]
    async fn a_node_that_cannot_say_what_it_holds_takes_no_backup() {
        let dir = tempfile::tempdir().unwrap();
        let mut supervisor = supervisor_running(dir.path(), &[]);
        supervisor.stop_for_restore().await.unwrap();
        std::fs::write(supervisor.config.pg_data_dir.join("PG_VERSION"), "18\n").unwrap();
        supervisor.stop_for_restore().await.unwrap_err();
    }
}
