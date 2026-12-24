//! What happened in one run, and the contracts it is held to.
//!
//! The text is what a failing seed prints and what two runs of one seed must
//! agree on byte for byte. Its last line digests every segment the network
//! carried, so runs that differ anywhere differ there.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use crate::governor::state_machine::NodeId;

/// How long a server may stay writable once its lease has lapsed: the fence's
/// tick, its two statements, and a tick that had just begun.
const FENCE_BOUND: Duration = Duration::from_millis(500);

/// What did happen, so a sweep can prove its faults bit.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Tally {
    pub promotions: usize,
    pub rewinds: usize,
    pub crashes: usize,
    pub pauses: usize,
    pub cuts: usize,
    /// Segments a cut link held until it healed.
    pub held_segments: usize,
    pub resets: usize,
    pub transfers: usize,
    pub fences: usize,
    /// Writes acknowledged with a standby holding them.
    pub acked: usize,
    /// Writes acknowledged under the async fallback.
    pub acked_async: usize,
    /// Those of them the final primary lacks: what the fallback cost.
    pub lost_async: usize,
    /// Nodes lost for good once the other faults were over.
    pub losses: usize,
    /// Writes an operator accepted to lose with a node.
    pub let_go: usize,
    /// Crashed primaries whose recovery wrote past the end of their WAL.
    pub recovered_in_place: usize,
}

/// One host as a step left it. A paused or crashed host runs nothing, so it is
/// not observed.
#[derive(Debug, Clone, Copy)]
pub(super) struct Observation {
    pub node: NodeId,
    pub lease_valid: bool,
    pub client_writable: bool,
    /// Whether the log, as far as this node has applied it, says async.
    pub committed_async: bool,
}

/// How long after async ends a leader may still act on having seen it: its
/// last look at the mode, and the statement that opens writes.
const MODE_SETTLES: Duration = Duration::from_millis(50);

/// What a leader's readers saw, as a gateway began to relay to it or as it came
/// to show more than it had acknowledged.
pub(super) struct Shown {
    pub node: NodeId,
    pub writes: Vec<u64>,
    /// How many standbys a commit waits for.
    pub required: usize,
}

#[derive(Default)]
struct Record {
    lines: Vec<String>,
    digest: u64,
    /// Writes no failover may lose: each was acknowledged with a standby
    /// holding it, whatever mode the log names then or later.
    durable: BTreeSet<u64>,
    /// Every write acknowledged with none holding it.
    async_writes: BTreeSet<u64>,
    /// The nodes whose applied log says async.
    committed_async: BTreeSet<NodeId>,
    /// Whether writes opened or a node's log changed mode since last asked.
    turned: bool,
    /// When each node was first seen writable without a lease.
    unfenced: BTreeMap<NodeId, Duration>,
    /// The leader each node's gateway relays to.
    relaying: BTreeMap<NodeId, NodeId>,
    /// What leaders showed their readers, not yet held to the disks.
    shown: Vec<Shown>,
    /// When each node's log last said async.
    async_seen: BTreeMap<NodeId, Duration>,
    violation: Option<String>,
    tally: Tally,
}

#[derive(Clone, Default)]
pub(super) struct History(Arc<Mutex<Record>>);

impl History {
    pub(super) fn event(&self, at: Duration, node: NodeId, what: impl Display) {
        self.0.lock().line(at, &format_args!("node{node} {what}"));
    }

    /// Something done to the cluster rather than by it.
    pub(super) fn fault(&self, at: Duration, what: impl Display) {
        self.0.lock().line(at, &format_args!("FAULT {what}"));
    }

    pub(super) fn tally(&self, count: impl FnOnce(&mut Tally)) {
        count(&mut self.0.lock().tally);
    }

    pub(super) fn counts(&self) -> Tally {
        self.0.lock().tally
    }

    /// Fold one network segment into the digest.
    pub(super) fn segment(&self, pipe: u64, sent: Duration, due: Option<Duration>, len: usize) {
        let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap();
        let mut record = self.0.lock();
        let words = [
            pipe,
            millis(sent),
            due.map_or(u64::MAX, millis),
            u64::try_from(len).unwrap(),
        ];
        // FNV-1a over whole words.
        record.digest = words.iter().fold(record.digest, |digest, word| {
            (digest ^ word).wrapping_mul(0x0100_0000_01b3)
        });
    }

    /// A broken contract. The first one is the run's verdict.
    pub(super) fn violate(&self, at: Duration, contract: &str, what: impl Display) {
        let mut record = self.0.lock();
        let text = format!("VIOLATION {contract}: {what}");
        record.line(at, &text);
        record.violation.get_or_insert(text);
    }

    pub(super) fn violation(&self) -> Option<String> {
        self.0.lock().violation.clone()
    }

    /// The log without its acknowledgements, which are most of it.
    pub(super) fn summary(&self) -> String {
        let record = self.0.lock();
        let told = record.lines.iter().filter(|line| !line.contains(" acked "));
        told.fold(String::new(), |text, line| text + line + "\n")
    }

    /// The whole log, ending with the digest.
    pub(super) fn text(&self) -> String {
        let record = self.0.lock();
        let lines = record.lines.join("\n");
        format!("{lines}\nsegments {:016x}\n", record.digest)
    }

    /// `node` told a client that `write` is committed: `held` when a standby
    /// had flushed it, `by_async` when `node`'s log says none has to.
    pub(super) fn acked(&self, at: Duration, node: NodeId, write: u64, held: bool, by_async: bool) {
        let mode = if by_async { "async" } else { "sync" };
        self.event(at, node, format_args!("acked write {write} ({mode})"));
        if !held && !by_async {
            self.violate(
                at,
                "R2",
                format_args!("node{node} acknowledged write {write}, which no standby holds"),
            );
        }
        let mut record = self.0.lock();
        if held {
            record.durable.insert(write);
            record.tally.acked += 1;
        } else {
            record.async_writes.insert(write);
            record.tally.acked_async += 1;
        }
    }

    /// An operator accepts to lose the writes that are not `kept`: those no
    /// node has that is still there.
    pub(super) fn let_go_of_all_but(&self, kept: &BTreeSet<u64>) {
        let mut record = self.0.lock();
        let before = record.durable.len();
        record.durable.retain(|write| kept.contains(write));
        record.tally.let_go += before - record.durable.len();
    }

    /// L3: a leader that promoted holds every write a standby confirmed.
    pub(super) fn promoted(&self, at: Duration, node: NodeId, term: u64, holds: &[u64]) {
        if let Some(lost) = self.first_missing(holds) {
            self.violate(
                at,
                "L3",
                format_args!(
                    "node{node} promoted in term {term} without acknowledged write {lost}"
                ),
            );
        }
    }

    /// L3 again, for a primary that opens: one that never was a standby did
    /// not promote.
    pub(super) fn opened(&self, at: Duration, node: NodeId, holds: &[u64]) {
        self.event(at, node, "writes open");
        self.0.lock().turned = true;
        if let Some(lost) = self.first_missing(holds) {
            self.violate(
                at,
                "L3",
                format_args!("node{node} opened without acknowledged write {lost}"),
            );
        }
    }

    /// Whether the gateway of `node` relays reads to `leader` now and did not
    /// before.
    pub(super) fn begins_to_relay(&self, node: NodeId, leader: Option<NodeId>) -> bool {
        let mut record = self.0.lock();
        let Some(leader) = leader else {
            record.relaying.remove(&node);
            return false;
        };
        record.relaying.insert(node, leader) != Some(leader)
    }

    /// L4: what a leader shows once gateways relay to it must outlive it, on
    /// the disks of as many others as a commit waits for.
    pub(super) fn showed(&self, shown: Option<Shown>) {
        self.0.lock().shown.extend(shown);
    }

    /// Hold what leaders showed to the `disks` of the nodes: a standby that
    /// has stopped since still has it.
    pub(super) fn hold_shown(&self, at: Duration, disks: impl Fn() -> Vec<(NodeId, Vec<u64>)>) {
        let shown: Vec<Shown> = {
            let mut record = self.0.lock();
            let shown = std::mem::take(&mut record.shown);
            let by_async = |node| {
                let seen = record.async_seen.get(&node);
                seen.is_some_and(|seen| at.saturating_sub(*seen) < MODE_SETTLES)
            };
            shown.into_iter().filter(|s| !by_async(s.node)).collect()
        };
        if shown.is_empty() {
            return;
        }
        let disks: Vec<(NodeId, BTreeSet<u64>)> = disks()
            .into_iter()
            .map(|(node, writes)| (node, writes.into_iter().collect()))
            .collect();
        for Shown {
            node,
            writes,
            required,
        } in shown
        {
            let holding = disks
                .iter()
                .filter(|(other, disk)| {
                    *other != node && writes.iter().all(|write| disk.contains(write))
                })
                .count();
            if holding < required {
                self.violate(
                    at,
                    "L4",
                    format_args!(
                        "node{node} serves reads of {} writes that {holding} other nodes have \
                         on disk, not {required}",
                        writes.len()
                    ),
                );
            }
        }
    }

    /// W1 and W2: the surviving primary holds each acknowledged write once.
    pub(super) fn settled(&self, at: Duration, node: NodeId, holds: &[u64]) {
        if let Some(lost) = self.first_missing(holds) {
            self.violate(
                at,
                "W1",
                format_args!("acknowledged write {lost} is not on node{node}, the final primary"),
            );
        }
        let mut seen: BTreeSet<u64> = holds.iter().copied().collect();
        let lost = {
            let record = self.0.lock();
            record.async_writes.difference(&seen).count()
        };
        self.tally(|t| t.lost_async = lost);
        seen.clear();
        if let Some(twice) = holds.iter().find(|write| !seen.insert(**write)) {
            self.violate(
                at,
                "W2",
                format_args!("write {twice} is on node{node} twice"),
            );
        }
    }

    fn first_missing(&self, holds: &[u64]) -> Option<u64> {
        let holds: BTreeSet<u64> = holds.iter().copied().collect();
        self.0.lock().durable.difference(&holds).next().copied()
    }

    /// L1, and the fence's bound, over the hosts that ran this step.
    pub(super) fn observe(&self, at: Duration, hosts: &[Observation]) {
        let writers: Vec<NodeId> = hosts
            .iter()
            .filter(|host| host.lease_valid && host.client_writable)
            .map(|host| host.node)
            .collect();
        if writers.len() > 1 {
            self.violate(
                at,
                "L1",
                format_args!("nodes {writers:?} each hold a valid lease over a writable primary"),
            );
        }
        for host in hosts {
            self.follow_mode(at, host);
            let since = {
                let mut record = self.0.lock();
                if host.lease_valid || !host.client_writable {
                    record.unfenced.remove(&host.node);
                    continue;
                }
                *record.unfenced.entry(host.node).or_insert(at)
            };
            if at.saturating_sub(since) > FENCE_BOUND {
                self.violate(
                    at,
                    "L2",
                    format_args!(
                        "node{} still takes writes {} ms after its lease lapsed",
                        host.node,
                        at.saturating_sub(since).as_millis()
                    ),
                );
            }
        }
    }

    /// Whether the cluster turned since this was last asked.
    pub(super) fn turned(&self) -> bool {
        std::mem::take(&mut self.0.lock().turned)
    }

    fn follow_mode(&self, at: Duration, host: &Observation) {
        let mut record = self.0.lock();
        let node = host.node;
        if host.committed_async {
            record.async_seen.insert(node, at);
        }
        if !host.committed_async {
            if record.committed_async.remove(&node) {
                record.turned = true;
                record.line(at, &format_args!("node{node} applies sync"));
            }
        } else if record.committed_async.insert(node) {
            record.turned = true;
            record.line(at, &format_args!("node{node} applies async"));
        }
    }

    /// Forget how long `node` has been writable: it did not run meanwhile.
    pub(super) fn stopped_running(&self, node: NodeId) {
        let mut record = self.0.lock();
        record.unfenced.remove(&node);
        record.relaying.remove(&node);
    }
}

impl Record {
    fn line(&mut self, at: Duration, what: &dyn Display) {
        self.lines.push(format!("{:>7} ms  {what}", at.as_millis()));
    }
}
