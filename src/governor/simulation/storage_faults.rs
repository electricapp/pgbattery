//! Faults of the disks, and what they may cost.
//!
//! The rule is R3 of `docs/CONTRACTS.md`. While a quorum of nodes has disks
//! that kept what they were given, nothing acknowledged is lost, no vote is
//! taken back, and that quorum serves. Past that the cluster may stop, and
//! still answers nothing it cannot vouch for. [`Atlas`] knows which of the two
//! a run is under. WAL is damaged only where a quorum has the same.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

use rand::RngExt as _;
use serde::{Deserialize, Serialize};

use super::coverage::Situation;
use super::drive::{Damage, Ending, Glitch};
use super::faults::{Fault, Kind, Reach};
use super::schedule::World;
use crate::governor::state_machine::NodeId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum StorageFault {
    /// The node stops, its Raft store is damaged, and it starts again.
    SpoiltStore { damage: Damage, stopped: bool },
    /// The node is killed, and once it is back its drive goes wrong, on the
    /// operation after this many.
    Glitch { glitch: Glitch, after: u32 },
    /// The power fails, or had, and the WAL is damaged this many commits from
    /// its end.
    SpoiltWal { lost: usize },
    /// A backend of `PostgreSQL` dies, over WAL damaged like that, or whole.
    LostBackend { lost: usize },
    /// The pages are damaged that hold the rows written this many commits before
    /// the last.
    SpoiltPage { back: usize },
    /// No write completes until it ends.
    Stall,
    /// The same, on a node whose Raft store has a disk of its own, which works.
    StallData,
    /// No write succeeds until it ends.
    Full,
}

/// How many commits damage to the WAL costs.
const LOST: RangeInclusive<usize> = 1..=30;

impl StorageFault {
    /// The name of its kind, and its reach.
    pub(super) const fn describe(self, node: NodeId) -> (&'static str, Reach) {
        match self {
            Self::SpoiltStore { .. } => (SPOILT_STORE.name, Reach::Node(node)),
            Self::Glitch { .. } => (DRIVE_GLITCH.name, Reach::Node(node)),
            Self::SpoiltWal { .. } => (SPOILT_WAL.name, Reach::Node(node)),
            Self::LostBackend { .. } => (LOST_BACKEND.name, Reach::Moment),
            Self::SpoiltPage { .. } => (SPOILT_PAGE.name, Reach::Moment),
            Self::Stall => (STALLED_DISK.name, Reach::Node(node)),
            Self::StallData => (STALLED_DATA.name, Reach::Node(node)),
            Self::Full => (FULL_DISK.name, Reach::Node(node)),
        }
    }

    /// Whether it leaves the Raft store with less than it was given.
    const fn spoils_the_store(self) -> bool {
        matches!(
            self,
            Self::SpoiltStore { .. }
                | Self::Glitch {
                    glitch: Glitch::FailedSync,
                    ..
                }
        )
    }
}

pub(super) const SPOILT_STORE: Kind = Kind {
    name: "spoilt-store",
    weight: 1,
    lasts: None,
    draw: |world, node| {
        let damage = [
            Damage::Rot,
            Damage::LostWrite,
            Damage::TornWrite,
            Damage::MisdirectedWrite,
        ];
        let what = StorageFault::SpoiltStore {
            damage: damage[world.pick(&[2, 1, 1, 1])],
            stopped: world.pick(&[1, 1]) == 1,
        };
        Fault::Storage(node, what)
    },
};

pub(super) const DRIVE_GLITCH: Kind = Kind {
    name: "drive-glitch",
    weight: 2,
    lasts: None,
    draw: |world, node| {
        let glitches = [
            Glitch::FlippedRead,
            Glitch::MisdirectedRead,
            Glitch::FailedRead,
            Glitch::FailedSync,
        ];
        let what = StorageFault::Glitch {
            glitch: glitches[world.pick(&[1, 1, 1, 1])],
            after: world.rng.random_range(0..12),
        };
        Fault::Storage(node, what)
    },
};

pub(super) const SPOILT_WAL: Kind = Kind {
    name: "spoilt-wal",
    weight: 2,
    lasts: None,
    draw: |world, node| {
        let lost = world.rng.random_range(LOST);
        Fault::Storage(node, StorageFault::SpoiltWal { lost })
    },
};

pub(super) const LOST_BACKEND: Kind = Kind {
    name: "lost-backend",
    weight: 2,
    lasts: None,
    draw: |world, node| {
        let lost = [0, world.rng.random_range(LOST)][world.pick(&[1, 1])];
        Fault::Storage(node, StorageFault::LostBackend { lost })
    },
};

pub(super) const SPOILT_PAGE: Kind = Kind {
    name: "spoilt-page",
    weight: 1,
    lasts: None,
    draw: |world, node| {
        // Clients soon have no more use for a row.
        let back = world.rng.random_range(0..20);
        Fault::Storage(node, StorageFault::SpoiltPage { back })
    },
};

pub(super) const STALLED_DISK: Kind = Kind {
    name: "stalled-disk",
    weight: 1,
    lasts: None,
    draw: |_, node| Fault::Storage(node, StorageFault::Stall),
};

pub(super) const STALLED_DATA: Kind = Kind {
    name: "stalled-data",
    weight: 1,
    lasts: None,
    draw: |_, node| Fault::Storage(node, StorageFault::StallData),
};

pub(super) const FULL_DISK: Kind = Kind {
    name: "full-disk",
    weight: 1,
    lasts: None,
    draw: |_, node| Fault::Storage(node, StorageFault::Full),
};

/// Which nodes' Raft stores no longer hold what they were given.
#[derive(Default)]
pub(super) struct Atlas {
    /// And whether each has shown, once it runs again, that it does after all.
    spoilt: BTreeMap<NodeId, bool>,
    /// Whether there were ever more at once than a quorum does without.
    exceeded: bool,
}

impl World {
    /// How many nodes no restart brings back.
    pub(super) fn refused(&self) -> usize {
        self.hosts.iter().filter(|host| host.is_refused()).count()
    }

    /// Whether a node that runs lost WAL to a backup put in its directory's
    /// place, which one that no restart brings back may be the last to hold.
    pub(super) fn waits_for_a_refused(&self) -> bool {
        let mut running = self.hosts.iter().filter(|host| !host.is_refused());
        self.refused() > 0 && running.any(|host| host.data().gave_up())
    }

    /// The nodes whose Raft stores are bad now.
    pub(super) fn spoilt(&mut self) -> BTreeSet<NodeId> {
        self.survey();
        self.atlas.spoilt.keys().copied().collect()
    }

    /// Whether a quorum's Raft stores were good all along.
    pub(super) const fn kept_a_quorums_stores(&self) -> bool {
        !self.atlas.exceeded
    }

    /// Take off the atlas whoever runs again: a store that opens is checked
    /// whole. Put on it whoever is refused: a misread while one opened can leave
    /// it so that no later start takes it.
    ///
    /// Every step does, or a run that drew more would see the same sooner.
    pub(super) fn survey(&mut self) {
        let hosts = self.hosts.iter().zip(self.members());
        let refused = hosts.filter(|(host, _)| host.is_refused());
        for node in refused.map(|(_, node)| node).collect::<Vec<_>>() {
            self.spoil(node, true);
        }
        for (host, node) in self.hosts.iter().zip(self.members()) {
            if host.is_running() && self.atlas.spoilt.get(&node) == Some(&true) {
                self.atlas.spoilt.remove(&node);
            }
        }
    }

    /// Whether the Raft store of `node` may be the next to go bad.
    fn may_spoil(&self, node: NodeId) -> bool {
        let bad = &self.atlas.spoilt;
        let mix = self.mix.as_ref();
        bad.contains_key(&node) || mix.is_none_or(|mix| bad.len() < mix.bad_stores)
    }

    fn spoil(&mut self, node: NodeId, heals: bool) {
        *self.atlas.spoilt.entry(node).or_insert(heals) &= heals;
        if self.atlas.spoilt.len() > (self.hosts.len() - 1) / 2 {
            self.atlas.exceeded = true;
            self.history.reached(Situation::QuorumsStoresBad);
        }
    }

    /// Whether a quorum besides `node` holds all of `writes`, on nodes that a
    /// restart brings back.
    ///
    /// WAL is damaged only then, whatever has become of the Raft stores. Recovery
    /// does not say that it is gone, so with one good copy and its node away the
    /// others can elect without it: two faults, which is more than R3 covers.
    /// So is a copy on an older timeline: a former primary rewinds, and until
    /// that is done its directory holds nothing.
    fn is_kept_without(&self, node: NodeId, writes: &[u64]) -> bool {
        let hosts = self.hosts.iter().zip(self.members());
        let others = hosts.filter(|(_, other)| *other != node);
        let keepers = others.filter(|(host, other)| {
            let held: BTreeSet<u64> = host.data().writes().into_iter().collect();
            let holds_all = writes.iter().all(|write| held.contains(write));
            holds_all && !self.atlas.spoilt.contains_key(other)
        });
        let on: Vec<u32> = keepers
            .map(|(host, _)| host.data().wal().end().timeline)
            .collect();
        on.len() > self.hosts.len() / 2 && on.iter().all(|timeline| *timeline == on[0])
    }

    /// Where the WAL of `node` ends once its last `lost` commits are gone. None
    /// when recovery replays fewer, or they are not kept elsewhere.
    fn loses(&mut self, node: NodeId, lost: usize) -> Option<u64> {
        let replays = self.host(node).data().replays();
        let gone = replays.get(replays.len().checked_sub(lost)?..)?;
        let writes: Vec<u64> = gone.iter().map(|(_, write)| *write).collect();
        let (from, _) = gone.first()?;
        self.is_kept_without(node, &writes).then_some(*from)
    }

    fn lose_wal(&mut self, node: NodeId, from: u64) {
        let owed = self.history.owed();
        let data = self.host(node).data();
        let mut replays = data.replays().into_iter();
        let confirmed = replays.any(|(at, write)| at >= from && owed.contains(&write));
        data.lose_wal_from(from);
        let left = data.writes().into_iter().collect();
        self.history.has_left(node, &left);
        if confirmed {
            self.history.reached(Situation::ConfirmedWalLost);
        }
    }

    /// Do `what` to `node`. False when nothing came of it.
    pub(super) fn harm(&mut self, node: NodeId, what: StorageFault) -> bool {
        self.survey();
        let now = self.now;
        // Only a host that is down loses WAL without being stopped for it.
        let ready = match what {
            StorageFault::SpoiltWal { .. } => !self.host(node).is_refused(),
            _ => self.host(node).is_running(),
        };
        if !ready || what.spoils_the_store() && !self.may_spoil(node) {
            return false;
        }
        match what {
            StorageFault::SpoiltStore { damage, stopped } => {
                let ending = [Ending::PowerLoss, Ending::CleanStop][usize::from(stopped)];
                self.host(node).stop(now, ending);
                // `Claim::Harm` is what says that it did damage.
                if self.host(node).drive().damage(damage) {
                    self.spoil(node, true);
                }
            }
            StorageFault::Glitch { glitch, after } => {
                self.host(node).stop(now, Ending::Killed);
                self.host(node).drive().arm(glitch, after);
                if what.spoils_the_store() {
                    // What it dropped still reads back until the power fails.
                    self.spoil(node, false);
                }
            }
            StorageFault::SpoiltWal { lost } => {
                let Some(from) = self.loses(node, lost) else {
                    return false;
                };
                if self.host(node).is_up() {
                    self.host(node).crash(now);
                }
                self.lose_wal(node, from);
            }
            StorageFault::LostBackend { lost } => {
                let from = self.loses(node, lost);
                if lost > 0 && from.is_none() || !self.host(node).lose_backend() {
                    return false;
                }
                if let Some(from) = from {
                    self.lose_wal(node, from);
                }
            }
            StorageFault::SpoiltPage { back } => {
                let writes = self.host(node).data().writes();
                let Some(write) = writes.iter().rev().nth(back) else {
                    return false;
                };
                for row in self.transcript.contents(*write).keys() {
                    self.host(node).data().spoil_page(*row);
                }
            }
            StorageFault::Stall => self.set_stalled(node, true),
            StorageFault::StallData => self.host(node).disk().set_stalled(true),
            StorageFault::Full => self.set_full(node, true),
        }
        true
    }

    /// End `what`. False when it was over already, or never had an end.
    pub(super) fn mend(&mut self, node: NodeId, what: StorageFault) -> bool {
        match what {
            StorageFault::SpoiltStore { .. }
            | StorageFault::Glitch { .. }
            | StorageFault::SpoiltWal { .. } => return self.end(Fault::Crash(node)),
            StorageFault::LostBackend { .. } | StorageFault::SpoiltPage { .. } => return false,
            StorageFault::Stall => self.set_stalled(node, false),
            StorageFault::StallData => self.host(node).disk().set_stalled(false),
            StorageFault::Full => self.set_full(node, false),
        }
        true
    }

    fn set_stalled(&mut self, node: NodeId, stalled: bool) {
        self.host(node).disk().set_stalled(stalled);
        self.host(node).raft_health().set_stalled(stalled);
    }

    fn set_full(&mut self, node: NodeId, full: bool) {
        self.host(node).disk().set_full(full);
        self.host(node).drive().set_full(full);
    }
}
