//! Every kind of fault, in the one place that has to know of it.
//!
//! To add one: a variant of [`Fault`], its line in [`Fault::describe`], its row
//! in [`KINDS`], and its arms in [`World::begin`] and [`World::end`]. The rest
//! follows from those: a run draws whether the kind is switched on at all, a
//! sweep fails until the kind has bitten, and a failure prints, replays and
//! shrinks with it. A kind without a row is not drawn: only a schedule that is
//! written down has it.

use std::collections::BTreeSet;
use std::ops::Range;
use std::time::Duration;

use rand::RngExt as _;
use serde::{Deserialize, Serialize};

use super::coverage::Situation;
use super::net::{Link, Traffic, Weather};
use super::raft_disk::RaftDisk;
use super::schedule::World;
use super::storage_faults::{self, StorageFault};
use crate::governor::state_machine::NodeId;

/// What a fault does. It is written into schedules that are kept, so a variant
/// is renamed with them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Fault {
    /// The link delivers nothing in these directions.
    Cut {
        node: NodeId,
        inbound: bool,
        outbound: bool,
    },
    CutPair(NodeId, NodeId),
    /// The node hears nobody and is not heard, and its `PostgreSQL` is.
    CutRaft(NodeId),
    /// The other way round: nobody reaches the node's `PostgreSQL`, nor does it
    /// reach another.
    CutPostgres(NodeId),
    /// What one sends the other takes this much longer to arrive.
    Late {
        from: NodeId,
        to: NodeId,
        by_ms: u64,
    },
    Crash(NodeId),
    /// A crash that is back at once, inside every lease it held or honoured.
    Bounce(NodeId),
    Suspend(NodeId),
    /// The process is told to shut down. `held`: an operation has the lock that
    /// a stop needs, for longer than the process has.
    Shutdown {
        node: NodeId,
        held: bool,
    },
    Reset(NodeId, NodeId),
    Storm,
    SlowDisk(NodeId),
    Transfer {
        to: NodeId,
    },
    /// Queries read a table for the first time since it was written, for as
    /// long as this lasts: that is WAL, on a fenced primary too.
    HintBits(NodeId),
    /// Queries on a standby lock what its WAL changes, one after the other, from
    /// now on. That is nothing to mend: a quorum serves all the same.
    Queries(NodeId),
    /// A crash that nothing ends.
    Lose(NodeId),
    /// An operator removes a lost node, and accepts to lose what only it holds.
    Remove(NodeId),
    /// An operator restores a node from a backup that lacks the last write all
    /// others have, and what came after it.
    Restore(NodeId),
    Storage(NodeId, StorageFault),
}

/// What is broken for as long as a fault lasts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reach {
    Node(NodeId),
    Link(NodeId, NodeId),
    Cluster,
    /// Nothing: it is over as it lands.
    Moment,
}

impl Fault {
    /// The name of its kind, and its reach.
    pub(super) const fn describe(self) -> (&'static str, Reach) {
        match self {
            Self::Cut { node, .. } => ("cut", Reach::Node(node)),
            Self::CutPair(a, b) => ("cut-pair", Reach::Link(a, b)),
            Self::CutRaft(node) => ("cut-raft", Reach::Node(node)),
            Self::CutPostgres(node) => ("cut-postgres", Reach::Node(node)),
            Self::Late { from, to, .. } => ("late", Reach::Link(from, to)),
            Self::Crash(node) => ("crash", Reach::Node(node)),
            Self::Bounce(node) => ("bounce", Reach::Node(node)),
            Self::Suspend(node) => ("suspend", Reach::Node(node)),
            Self::Shutdown { .. } => ("shutdown", Reach::Moment),
            Self::Reset(..) => ("reset", Reach::Moment),
            Self::Storm => ("storm", Reach::Cluster),
            Self::SlowDisk(node) => ("slow-disk", Reach::Node(node)),
            Self::Transfer { .. } => ("transfer", Reach::Moment),
            Self::HintBits(node) => ("hint-bits", Reach::Node(node)),
            Self::Queries(_) => ("queries", Reach::Moment),
            Self::Lose(_) => ("lose", Reach::Moment),
            Self::Remove(_) => ("remove", Reach::Moment),
            Self::Restore(_) => ("restore", Reach::Moment),
            Self::Storage(node, what) => what.describe(node),
        }
    }

    /// The highest node it names, 0 for none.
    pub(super) fn highest(self) -> NodeId {
        match self {
            Self::Storm => 0,
            Self::CutPair(one, other)
            | Self::Late {
                from: one,
                to: other,
                ..
            }
            | Self::Reset(one, other) => one.max(other),
            Self::Cut { node, .. }
            | Self::CutRaft(node)
            | Self::CutPostgres(node)
            | Self::Crash(node)
            | Self::Bounce(node)
            | Self::Suspend(node)
            | Self::Shutdown { node, .. }
            | Self::SlowDisk(node)
            | Self::Transfer { to: node }
            | Self::HintBits(node)
            | Self::Queries(node)
            | Self::Lose(node)
            | Self::Remove(node)
            | Self::Restore(node)
            | Self::Storage(node, _) => node,
        }
    }
}

/// One kind of fault, and its switch.
pub(super) struct Kind {
    /// As [`Fault::describe`] names it.
    pub name: &'static str,
    /// How often it is drawn, against the others that are on.
    pub weight: u32,
    /// How long it lasts, in ms, for a kind that has a length of its own.
    pub lasts: Option<Range<u64>>,
    /// One of these against the cluster as it stands. The node is the drawn
    /// victim, mostly the leader.
    pub draw: fn(&mut World, NodeId) -> Fault,
}

pub(super) const KINDS: &[Kind] = &[
    Kind {
        name: "cut",
        weight: 5,
        lasts: None,
        draw: |world, node| {
            let (inbound, outbound) =
                [(true, true), (true, false), (false, true)][world.pick(&[3, 1, 1])];
            Fault::Cut {
                node,
                inbound,
                outbound,
            }
        },
    },
    Kind {
        name: "cut-pair",
        weight: 1,
        lasts: None,
        draw: |world, node| Fault::CutPair(node, world.other_than(node)),
    },
    Kind {
        name: "cut-raft",
        weight: 1,
        lasts: None,
        draw: |world, node| Fault::CutRaft([node, world.other_than(node)][world.pick(&[1, 1])]),
    },
    Kind {
        name: "cut-postgres",
        weight: 1,
        lasts: None,
        draw: |_, node| Fault::CutPostgres(node),
    },
    // Long enough for a vote to outlast every timer around it.
    Kind {
        name: "late",
        weight: 1,
        lasts: None,
        draw: |world, node| Fault::Late {
            from: world.other_than(node),
            to: node,
            by_ms: world.rng.random_range(200..3_000),
        },
    },
    Kind {
        name: "crash",
        weight: 2,
        lasts: None,
        draw: |_, node| Fault::Crash(node),
    },
    Kind {
        name: "bounce",
        weight: 1,
        lasts: Some(5..100),
        draw: |world, node| Fault::Bounce(world.other_than(node)),
    },
    Kind {
        name: "suspend",
        weight: 1,
        lasts: None,
        draw: |_, node| Fault::Suspend(node),
    },
    Kind {
        name: "shutdown",
        weight: 1,
        lasts: None,
        draw: |world, node| Fault::Shutdown {
            node,
            held: world.pick(&[1, 1]) == 1,
        },
    },
    Kind {
        name: "reset",
        weight: 1,
        lasts: None,
        draw: |world, node| Fault::Reset(node, world.other_than(node)),
    },
    Kind {
        name: "storm",
        weight: 1,
        lasts: None,
        draw: |_, _| Fault::Storm,
    },
    // A follower's: its Raft falls behind while its WAL keeps up.
    Kind {
        name: "slow-disk",
        weight: 2,
        lasts: None,
        draw: |world, node| Fault::SlowDisk(world.other_than(node)),
    },
    Kind {
        name: "transfer",
        weight: 2,
        lasts: None,
        draw: |world, node| Fault::Transfer {
            to: world.other_than(node),
        },
    },
    Kind {
        name: "queries",
        weight: 1,
        lasts: None,
        draw: |world, node| Fault::Queries(world.other_than(node)),
    },
    storage_faults::SPOILT_STORE,
    storage_faults::DRIVE_GLITCH,
    storage_faults::SPOILT_WAL,
    storage_faults::LOST_BACKEND,
    storage_faults::SPOILT_PAGE,
    storage_faults::STALLED_DISK,
    storage_faults::STALLED_DATA,
    storage_faults::FULL_DISK,
];

impl World {
    /// An index into `weights`, each as likely as its weight.
    pub(super) fn pick(&mut self, weights: &[u32]) -> usize {
        let mut drawn = self.rng.random_range(0..weights.iter().sum::<u32>());
        let past = |weight: &u32| {
            let within = drawn < *weight;
            drawn = drawn.saturating_sub(*weight);
            within
        };
        weights.iter().position(past).unwrap()
    }

    pub(super) fn other_than(&mut self, node: NodeId) -> NodeId {
        let others: Vec<NodeId> = self.members().filter(|id| *id != node).collect();
        others[self.rng.random_range(0..others.len())]
    }

    /// Do `fault` to the cluster. False when it found nothing to do it to.
    pub(super) fn begin(&mut self, fault: Fault) -> bool {
        let now = self.now;
        if let (_, Reach::Node(node)) = fault.describe()
            && !self.members().contains(&node)
        {
            return false;
        }
        match fault {
            Fault::Cut { .. } | Fault::CutPair(..) | Fault::CutRaft(_) | Fault::CutPostgres(_) => {
                for link in self.links(fault) {
                    self.net.cut(link);
                }
            }
            Fault::Late { from, to, by_ms } => {
                self.net.delay(from, to, Duration::from_millis(by_ms));
            }
            Fault::Crash(node) | Fault::Bounce(node) => {
                if !self.host(node).is_up() {
                    return false;
                }
                self.host(node).crash(now);
            }
            Fault::Suspend(node) => {
                if !self.host(node).is_running() {
                    return false;
                }
                self.host(node).suspend(now);
            }
            Fault::Shutdown { node, held } => {
                return self.members().contains(&node) && self.host(node).shut_down(held);
            }
            Fault::Reset(a, b) => return self.net.reset(a, b) > 0,
            Fault::Storm => self.net.set_weather(Weather {
                max_latency: Duration::from_millis(250),
                loss_per_mille: 50,
            }),
            Fault::SlowDisk(node) => {
                self.host(node)
                    .set_slowest_fsync(Duration::from_millis(600));
            }
            Fault::Transfer { to } => {
                let Some(leader) = self.hosts.iter().find(|host| host.leads()) else {
                    return false;
                };
                leader.transfer(to);
            }
            Fault::HintBits(node) => {
                self.queried.insert(node);
            }
            Fault::Queries(node) => {
                return self.members().contains(&node) && self.host(node).data().begin_queries();
            }
            Fault::Lose(node) => {
                self.host(node).crash(now);
                self.lost.insert(node);
                self.history.has_left(node, &BTreeSet::new());
            }
            Fault::Remove(lost) => {
                let Some(leader) = self.hosts.iter().find(|host| host.leads()) else {
                    return false;
                };
                leader.remove(lost);
                let disks = self.disks_but(lost).flatten().collect();
                self.history.let_go_of(now, lost, disks);
            }
            Fault::Restore(node) => {
                let held = self.disks_but(node).map(BTreeSet::from_iter);
                let all = held.reduce(|one, other| &one & &other).unwrap_or_default();
                let restored = self.host(node).data().restore_without_the_last(&all);
                let left = self.host(node).data().writes().into_iter().collect();
                self.history.has_left(node, &left);
                return restored;
            }
            Fault::Storage(node, what) => return self.harm(node, what),
        }
        true
    }

    /// The writes in the WAL of each node but `without` and those lost for good.
    fn disks_but(&self, without: NodeId) -> impl Iterator<Item = Vec<u64>> {
        let disks = self.members().zip(&self.hosts);
        let others = disks.filter(move |(node, _)| *node != without && !self.lost.contains(node));
        others.map(|(_, host)| host.data().writes())
    }

    /// Undo `fault`. False when there was nothing left to undo.
    pub(super) fn end(&mut self, fault: Fault) -> bool {
        let now = self.now;
        match fault {
            Fault::Cut { .. } | Fault::CutPair(..) | Fault::CutRaft(_) | Fault::CutPostgres(_) => {
                for link in self.links(fault) {
                    if self.net.heal(link, now) > 0 {
                        self.history.reached(Situation::SegmentsHeld);
                    }
                }
            }
            Fault::Late { from, to, .. } => self.net.delay(from, to, Duration::ZERO),
            Fault::Crash(node) | Fault::Bounce(node) => {
                if self.host(node).is_up() || self.host(node).is_refused() {
                    return false;
                }
                self.host(node).boot(now);
            }
            Fault::Suspend(node) => self.host(node).resume(now),
            Fault::Storm => self.net.set_weather(Weather::CALM),
            Fault::SlowDisk(node) => self.host(node).set_slowest_fsync(RaftDisk::ORDINARY_FSYNC),
            Fault::HintBits(node) => return self.queried.remove(&node),
            Fault::Storage(node, what) => return self.mend(node, what),
            Fault::Reset(..)
            | Fault::Shutdown { .. }
            | Fault::Transfer { .. }
            | Fault::Queries(_)
            | Fault::Lose(_)
            | Fault::Remove(_)
            | Fault::Restore(_) => return false,
        }
        true
    }

    fn links(&self, fault: Fault) -> Vec<Link> {
        let around = |node, inbound, outbound| {
            let others = self.members().filter(move |other| *other != node);
            let both = move |other| [(outbound, (node, other)), (inbound, (other, node))];
            let cut = others.flat_map(both).filter(|(cut, _)| *cut);
            cut.map(|(_, ends)| ends).collect()
        };
        let (ends, of): (Vec<_>, &[Traffic]) = match fault {
            Fault::Cut {
                node,
                inbound,
                outbound,
            } => (around(node, inbound, outbound), &Traffic::ALL),
            Fault::CutPair(a, b) => (vec![(a, b), (b, a)], &Traffic::ALL),
            Fault::CutRaft(node) => (around(node, true, true), &[Traffic::Agents]),
            Fault::CutPostgres(node) => (around(node, true, true), &[Traffic::Postgres]),
            _ => (Vec::new(), &[]),
        };
        let links = ends.into_iter();
        links
            .flat_map(|(from, to)| of.iter().map(move |of| (from, to, *of)))
            .collect()
    }
}
