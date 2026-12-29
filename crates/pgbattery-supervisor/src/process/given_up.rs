//! What this node gave up with its data directory and has yet to get back.
//!
//! A new leader opens on what a majority says it holds. A clone and a rewound
//! copy lack nothing that this node confirmed, and it goes on from those. A
//! backup may be older, and what was there may have been the last copy of an
//! acknowledged write. So how far that went is on record first, and is this
//! node's answer (`settled_wal`) until its running server has all of it again.
//!
//! There is never both a record and a sync name, so the node has confirmed
//! nothing the record does not cover: every start takes the name away, and
//! [`Supervisor::given_up`] ends the record before a re-point gives it back.
//!
//! The record is not in the directory, which is what is replaced.

use std::fmt::Debug;
use std::sync::{Arc, Mutex, PoisonError};

use pgbattery_core::{Error, GaveWayTo, GivenUp, Result, WalEnd};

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

/// Off the runtime's threads: a write waits for the disk.
async fn in_store<T: Send + 'static>(
    store: &Arc<dyn GivenUpStore>,
    work: impl FnOnce(&dyn GivenUpStore) -> Result<T> + Send + 'static,
) -> Result<T> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || work(store.as_ref()))
        .await
        .map_err(|e| Error::Postgres(format!("record of what was given up: {e}")))?
}

pub(super) async fn load(store: &Arc<dyn GivenUpStore>) -> Result<Option<GivenUp>> {
    in_store(store, |store| store.load()).await
}

impl Supervisor {
    pub(super) async fn record(&self) -> Result<Option<GivenUp>> {
        load(&self.given_up).await
    }

    pub(super) async fn set_record(&self, record: Option<GivenUp>) -> Result<()> {
        in_store(&self.given_up, move |store| store.save(record)).await
    }

    /// What this node gave up. One that recovered in place gave nothing up.
    pub(super) async fn on_record(&self) -> Result<Option<GivenUp>> {
        let record = self.record().await?;
        Ok(record.filter(|given_up| given_up.to == GaveWayTo::Backup))
    }

    /// Where the WAL of this node ended as it crashed as a primary, if it had to
    /// recover in place, which wrote past that.
    pub(super) async fn recovered_from(&self) -> Result<Option<WalEnd>> {
        let record = self.record().await?;
        let recovered = record.filter(|given_up| given_up.to == GaveWayTo::Recovery);
        Ok(recovered.map(|given_up| given_up.end))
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
        let Some(GivenUp { end, to }) = self.record().await? else {
            return Ok(None);
        };
        if to == GaveWayTo::Recovery {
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
    pub(super) async fn give_up(&self, end: WalEnd) -> Result<()> {
        let first = self.on_record().await?;
        let end = first.map_or(end, |first| first.end);
        let to = GaveWayTo::Backup;
        self.set_record(Some(GivenUp { end, to })).await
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
            self.give_up(end).await?;
        }
        self.stop().await
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::super::fakes::supervisor_running;
    use super::*;

    /// Whatever is given up later was not confirmed since.
    #[tokio::test]
    async fn the_first_record_says_how_much_was_given_up() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = supervisor_running(dir.path(), &[]);
        let at = |lsn| WalEnd { timeline: 1, lsn };
        for lsn in [700, 0, u64::MAX] {
            supervisor.give_up(at(lsn)).await.unwrap();
            assert_eq!(supervisor.given_up().await.unwrap(), Some(at(700)));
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
