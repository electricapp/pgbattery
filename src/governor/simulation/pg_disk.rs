//! What `PostgreSQL` does when its disk fails it.
//!
//! Crash recovery ends at the first WAL record that fails its CRC, exactly as
//! it does at the end of the log: the server comes up shorter and says nothing.
//! A page that fails its checksum is an error to whoever reads it. A write the
//! disk has no room for is a panic, and takes the server down.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pgbattery_core::{Error, Result};
use tokio::time::sleep;

use super::Sabotage;
use super::coverage::Situation;
use super::history::History;
use super::net::node_at;
use super::postgres::{DataDirectory, Key, Pg, Postgres, Refusal, Reply, Row, Statement};
use crate::governor::disk_watch::Disks;
use crate::governor::state_machine::NodeId;

/// How long the disk is asked again whether it writes yet.
const STALL_POLL: Duration = Duration::from_millis(5);

/// Whether the disk of one node's data directory, or of its Raft store, takes
/// writes.
#[derive(Clone)]
pub(super) struct DiskHealth {
    stalled: Arc<AtomicBool>,
    full: Arc<AtomicBool>,
    history: History,
}

impl DiskHealth {
    pub(super) fn sound(history: History) -> Self {
        Self {
            stalled: Arc::default(),
            full: Arc::default(),
            history,
        }
    }

    pub(super) fn set_stalled(&self, stalled: bool) {
        self.stalled.store(stalled, Ordering::Relaxed);
    }

    pub(super) fn set_full(&self, full: bool) {
        self.full.store(full, Ordering::Relaxed);
    }

    pub(super) fn is_stalled(&self) -> bool {
        self.stalled.load(Ordering::Relaxed)
    }

    /// Until a write would complete.
    pub(super) async fn writes(&self) {
        while self.is_stalled() {
            self.history.reached(Situation::WriteStalled);
            sleep(STALL_POLL).await;
        }
    }

    /// Whether a write finds room.
    fn has_room(&self) -> bool {
        let full = self.full.load(Ordering::Relaxed);
        if full {
            self.history.reached(Situation::WriteFoundNoRoom);
        }
        !full
    }

    /// Until a write is made, or fails for want of room.
    pub(super) async fn takes_writes(&self) -> Result<()> {
        self.writes().await;
        if self.has_room() {
            return Ok(());
        }
        Err(Error::Postgres(
            "model: no space left on device".to_string(),
        ))
    }
}

/// What the watch over a leader's disk writes to, and a voter that is asked
/// whether it could confirm a commit.
#[derive(Clone)]
pub(super) struct Watched {
    pub disk: DiskHealth,
    pub sabotage: Option<Sabotage>,
}

impl Disks for Watched {
    async fn write(&self) -> std::io::Result<()> {
        if self.sabotage != Some(Sabotage::HungDiskIsKept) {
            self.disk.writes().await;
        }
        Ok(())
    }
}

impl DataDirectory {
    /// The commits crash recovery would replay, oldest first: where the record
    /// of each starts, and its write.
    ///
    /// None of a primary that was shut down: it starts from the checkpoint that
    /// ends its WAL, and without that one it does not start.
    pub(super) fn replays(&self) -> Vec<(u64, u64)> {
        let pg = self.0.lock();
        if pg.shut_down && !pg.standby {
            return Vec::new();
        }
        pg.wal.commits_past(pg.redo)
    }

    /// The record that starts at `lsn` is damaged. Recovery ends there.
    pub(super) fn lose_wal_from(&self, lsn: u64) {
        let mut pg = self.0.lock();
        pg.wal.truncate(lsn);
        if let Some((leader, end)) = pg.said.filter(|(_, end)| end.lsn > lsn) {
            pg.no_longer_has = Some((leader, end));
        }
    }

    /// Whom it told that its WAL goes to an end, as `(timeline, lsn)`, before a
    /// disk lost some of that.
    pub(super) fn no_longer_has(&self) -> Option<(NodeId, (u32, u64))> {
        let (leader, end) = self.0.lock().no_longer_has?;
        Some((node_at(leader), (end.timeline, end.lsn)))
    }

    /// Damage the page that `row` is on.
    pub(super) fn spoil_page(&self, row: Key) {
        self.0.lock().bad_pages.insert(row);
    }

    /// Whether it has a damaged page, known or not.
    pub(super) fn is_damaged(&self) -> bool {
        !self.0.lock().bad_pages.is_empty()
    }
}

impl Pg {
    /// What `statement` comes to if the row it is about is on a damaged page.
    pub(super) fn on_a_bad_page(&self, pg: &Postgres, statement: Statement) -> Option<Reply> {
        let (Statement::Read(row) | Statement::Append(row, _) | Statement::Set(row, _)) = statement
        else {
            return None;
        };
        if !pg.bad_pages.contains(&row) {
            return None;
        }
        if self.sabotage != Some(Sabotage::PagesUnchecked) {
            return Some(Reply::Refused(Refusal::DataCorrupted));
        }
        // Without a checksum the page answers, and not with its rows.
        matches!(statement, Statement::Read(_)).then(|| Reply::Row(Row::new()))
    }

    /// A backend dies, and with it every session. The postmaster exits, as
    /// `restart_after_crash = off` has it.
    pub(super) fn lose_backend(&self, pg: &mut Postgres) {
        let Some(server) = pg.server.take() else {
            return;
        };
        self.log("PostgreSQL lost a backend");
        server.abort();
        pg.exited = true;
        if self.sabotage == Some(Sabotage::RecoversInPlace) {
            pg.exited = false;
            drop(tokio::spawn(self.clone().restart_after_crash()));
        }
    }

    /// Replay the WAL and go on as before.
    async fn restart_after_crash(self) {
        self.takes(200..600).await;
        let mut pg = self.data.0.lock();
        if pg.server.is_some() {
            // The reconciler was faster.
            return;
        }
        // What the end-of-recovery checkpoint says to the next start.
        pg.shut_down = true;
        pg.wal.shutdown_checkpoint(false);
        self.launch(&mut pg);
        self.log("PostgreSQL recovered in place");
        if pg.client_writable() {
            let at = self.clock.elapsed();
            self.history.opened(at, self.node, &pg.wal.writes());
        }
    }

    /// Room for one more write. Without it the server panics.
    pub(super) fn has_room(&self, pg: &mut Postgres) -> bool {
        let room = self.disk.has_room();
        if !room {
            self.lose_backend(pg);
        }
        room
    }
}
