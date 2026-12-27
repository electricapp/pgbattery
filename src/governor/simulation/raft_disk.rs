//! One node's Raft store across its restarts: the drive, the transactions
//! waiting on it, and what the store owes when it next opens.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rand::RngExt as _;
use rand::rngs::SmallRng;
use tokio::time::sleep;

use super::Sabotage;
use super::drive::{Drive, Ending};
use super::host::Seat;
use super::pg_disk::DiskHealth;
use super::raft_store::{Contents, Owed};
use crate::error::Result;
use crate::governor::state_machine::NodeId;
use crate::governor::storage::{Disk, RedbLogStorage, Transaction};

/// Runs redb transactions on the host's own thread, after as long as the seed
/// says an fsync takes.
#[derive(Clone)]
struct SimDisk {
    rng: Arc<Mutex<SmallRng>>,
    slowest: Arc<Mutex<Duration>>,
    health: DiskHealth,
    drive: Drive,
    /// Those whose fsync has not come back, oldest first.
    waiting: Arc<Mutex<BTreeMap<u64, Transaction>>>,
    /// Sync a transaction only as the next one is made.
    answers_first: bool,
    /// The store that is open.
    store: Arc<Mutex<Option<RedbLogStorage>>>,
    /// What it held before the first transaction that failed.
    acknowledged: Arc<Mutex<Option<Contents>>>,
}

impl SimDisk {
    /// Run `transaction`. One that fails can land by half, and the store then
    /// answers with that, though it told nobody.
    fn commit(&self, transaction: Transaction) {
        if self.answers_first {
            self.drive.hold_syncs(false);
            self.drive.hold_syncs(true);
        }
        let before = self.drive.may_fail().then(|| {
            let store = self.store.lock().clone();
            Contents::of(&store?).ok()
        });
        if !transaction() {
            let mut acknowledged = self.acknowledged.lock();
            *acknowledged = acknowledged.take().or_else(|| before.flatten());
        }
    }
}

impl std::fmt::Debug for SimDisk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimDisk").finish_non_exhaustive()
    }
}

impl Disk for SimDisk {
    fn run(&self, transaction: Transaction) {
        let slowest = u64::try_from(self.slowest.lock().as_millis()).unwrap();
        let fsync = Duration::from_millis(self.rng.lock().random_range(1..=slowest));
        let ticket = {
            let mut waiting = self.waiting.lock();
            let ticket = waiting.last_key_value().map_or(0, |(last, _)| last + 1);
            waiting.insert(ticket, transaction);
            ticket
        };
        let disk = self.clone();
        drop(tokio::spawn(async move {
            sleep(fsync).await;
            disk.health.writes().await;
            let transaction = disk.waiting.lock().remove(&ticket);
            if let Some(transaction) = transaction {
                disk.commit(transaction);
            }
        }));
    }
}

pub(super) struct RaftDisk {
    disk: SimDisk,
    owed: Owed,
    /// How often the drive had gone wrong when the store opened.
    errors: usize,
}

impl RaftDisk {
    /// The longest a healthy drive takes over an fsync.
    pub(super) const ORDINARY_FSYNC: Duration = Duration::from_millis(8);

    pub(super) fn new(seat: &Seat) -> Self {
        let drive = Drive::new(seat.rng.lock().random(), seat.history.clone());
        Self {
            disk: SimDisk {
                rng: Arc::clone(&seat.rng),
                slowest: Arc::new(Mutex::new(Self::ORDINARY_FSYNC)),
                health: seat.disk.clone(),
                drive,
                waiting: Arc::default(),
                answers_first: seat.sabotage == Some(Sabotage::AnswersBeforeSync),
                store: Arc::default(),
                acknowledged: Arc::default(),
            },
            owed: Owed::Unknown,
            errors: 0,
        }
    }

    pub(super) const fn drive(&self) -> &Drive {
        &self.disk.drive
    }

    pub(super) fn set_slowest_fsync(&self, slowest: Duration) {
        *self.disk.slowest.lock() = slowest;
    }

    /// Open the store as a starting node does. An error is a node that does
    /// not start.
    pub(super) fn open(&mut self) -> Result<RedbLogStorage> {
        self.errors = self.disk.drive.errors();
        *self.disk.acknowledged.lock() = None;
        let file = self.disk.drive.open();
        let builder = RedbLogStorage::builder();
        let store = RedbLogStorage::on(self.disk.clone(), &builder, file);
        // What redb panicked over is in the error.
        if store.is_err() {
            drop(super::runtime::SimulationThread::panic());
        }
        let store = store?;
        *self.disk.store.lock() = Some(store.clone());
        Ok(store)
    }

    /// What the store that just opened answers and should not, if anything.
    pub(super) fn lie(&self) -> Option<String> {
        // A node that cannot read its store does not answer from it.
        let read = Contents::of(self.disk.store.lock().as_ref()?).ok()?;
        self.owed.broken_by(&read)
    }

    /// Whether the drive went wrong since the store was last opened.
    pub(super) fn went_wrong(&self) -> bool {
        self.disk.drive.errors() != self.errors
    }

    /// Where the log ends, as `(term, leader, index)`; at the start of it, for
    /// a store that is not open.
    pub(super) fn log_end(&self) -> (u64, NodeId, u64) {
        let store = self.disk.store.lock();
        let last = store.as_ref().and_then(|s| s.last_entry().unwrap());
        last.map_or((0, 0, 0), |entry| {
            (entry.term, entry.leader_node_id, entry.index)
        })
    }

    /// End the process that has the store open.
    pub(super) fn end(&mut self, ending: Ending) {
        let went_wrong = self.went_wrong();
        let drive = &self.disk.drive;
        let mut waiting = std::mem::take(&mut *self.disk.waiting.lock());
        let Some(store) = self.disk.store.lock().clone() else {
            if ending == Ending::PowerLoss {
                drive.lose_power();
            }
            return;
        };
        let mut allowed = vec![Contents::of(&store)];
        match ending {
            Ending::PowerLoss => {
                drive.watch();
                if let Some((_, transaction)) = waiting.pop_first() {
                    self.disk.commit(transaction);
                }
                allowed.push(Contents::of(&store));
                if drive.lose_power() {
                    allowed.swap_remove(0).ok();
                }
            }
            Ending::Killed => drive.abandon(),
            Ending::CleanStop => {}
        }
        let allowed: Result<Vec<Contents>> = allowed.into_iter().collect();
        *self.disk.store.lock() = None;
        let acknowledged = self.disk.acknowledged.lock().take();
        self.owed = match (acknowledged, allowed) {
            (Some(acknowledged), _) => Owed::About(acknowledged),
            (None, Ok(allowed)) if !went_wrong => Owed::OneOf(allowed),
            (None, Ok(mut allowed)) => Owed::About(allowed.swap_remove(0)),
            (None, Err(_)) => Owed::Unknown,
        };
    }
}
