//! What happened in one run, and the contracts it is held to.
//!
//! The text is what a failing seed prints and what two runs of one seed must
//! agree on byte for byte. Its last line digests the rest and every segment the
//! network carried, so runs that differ anywhere differ there.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use super::coverage::{Claim, Coverage, Situation};
use super::judgement::{Ending, judge};
use super::postgres::{Key, Row};
use super::transcript::Book;
use super::wal::Wal;
use crate::governor::state_machine::NodeId;

/// How long a server may stay writable once its lease has lapsed: the fence's
/// tick, its two statements, and a tick that had just begun.
const FENCE_BOUND: Duration = Duration::from_millis(500);

/// One host as a step left it. A paused or crashed host runs nothing, so it is
/// not observed.
#[derive(Debug, Clone, Copy)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent facts, seen at one moment"
)]
pub(super) struct Observation {
    pub node: NodeId,
    /// Whether Raft on this node says that it leads.
    pub leads: bool,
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
    /// The writes each node gave its word for and still has: it acknowledged
    /// them, or said that it has flushed them. What a copy of another's
    /// directory holds counts once its own server has said so.
    word: BTreeMap<NodeId, BTreeSet<u64>>,
    /// The nodes whose applied log says async.
    committed_async: BTreeSet<NodeId>,
    /// Whether writes opened or a node's log changed mode since last asked.
    turned: bool,
    /// When each node was first seen writable without a lease.
    unfenced: BTreeMap<NodeId, Duration>,
    /// The nodes that stopped running, until they are seen again.
    away: BTreeSet<NodeId>,
    /// The leader each node's gateway relays to.
    relaying: BTreeMap<NodeId, NodeId>,
    /// What leaders showed their readers, not yet held to the disks.
    shown: Vec<Shown>,
    /// When each node's log last said async.
    async_seen: BTreeMap<NodeId, Duration>,
    violation: Option<String>,
    /// When a client last heard that its write is committed.
    last_acked: Duration,
    /// How many writes an operator accepted to lose with a node.
    let_go: usize,
    let_go_at: Duration,
    /// Who was seen to lead each term.
    elected: BTreeMap<u64, NodeId>,
    /// The newest leader, until it opens writes.
    unopened: Option<NodeId>,
    /// What each node is in the middle of, by what its death would make of it.
    under_way: BTreeSet<(NodeId, Situation)>,
    /// Whom each node is cloning that clones one.
    cloning: BTreeMap<NodeId, NodeId>,
    coverage: Coverage,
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

    pub(super) fn reached(&self, claim: impl Into<Claim>) {
        self.0.lock().coverage.reached(claim);
    }

    /// `node` begins what would be `cut_short` if it died before the end.
    pub(super) fn begins(&self, node: NodeId, cut_short: Situation) {
        self.0.lock().under_way.insert((node, cut_short));
    }

    pub(super) fn ends(&self, node: NodeId, cut_short: Situation) {
        self.0.lock().under_way.remove(&(node, cut_short));
    }

    /// `node` begins to clone `source`, or is done with it.
    pub(super) fn clones(&self, node: NodeId, source: Option<NodeId>) {
        let cloning = &mut self.0.lock().cloning;
        cloning.remove(&node);
        cloning.extend(source.map(|source| (node, source)));
    }

    /// Who is cloning `source`.
    pub(super) fn cloning(&self, source: NodeId) -> BTreeSet<NodeId> {
        let record = self.0.lock();
        let of_it = record.cloning.iter().filter(|(_, from)| **from == source);
        of_it.map(|(node, _)| *node).collect()
    }

    pub(super) fn died(&self, node: NodeId) {
        self.stopped_running(node);
        let mut record = self.0.lock();
        record.cloning.remove(&node);
        let cut_short = record.under_way.extract_if(.., |(on, _)| *on == node);
        for (_, situation) in cut_short.collect::<Vec<_>>() {
            record.coverage.reached(situation);
        }
    }

    /// The healed quorum took this long to serve.
    pub(super) fn served_after(&self, took: Duration) {
        self.0.lock().coverage.slowest_service = took;
    }

    /// The healed quorum waits for a node outside it.
    pub(super) fn stalemate(&self) {
        self.0.lock().coverage.stalemates = 1;
    }

    pub(super) fn last_acked(&self) -> Duration {
        self.0.lock().last_acked
    }

    pub(super) fn let_go(&self) -> usize {
        self.0.lock().let_go
    }

    /// Where the run got in the `simulated` time it ran for.
    pub(super) fn coverage(&self, simulated: Duration) -> Coverage {
        let mut coverage = self.0.lock().coverage.clone();
        coverage.simulated = simulated;
        coverage
    }

    /// Fold one network segment into the digest.
    pub(super) fn segment(&self, pipe: u64, sent: Duration, due: Option<Duration>, len: usize) {
        let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap();
        self.0.lock().digest([
            pipe,
            millis(sent),
            due.map_or(u64::MAX, millis),
            u64::try_from(len).unwrap(),
        ]);
    }

    /// A broken contract. The first one is the run's verdict.
    pub(super) fn violate(&self, at: Duration, contract: &str, what: impl Display) {
        let mut record = self.0.lock();
        let text = format!("{contract}: {what}");
        record.line(at, &format_args!("VIOLATION {text}"));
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
        format!("{lines}\ndigest {:016x}\n", record.digest)
    }

    /// Every line and every segment, in one word.
    pub(super) fn digest(&self) -> u64 {
        self.0.lock().digest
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
        record.last_acked = at;
        if held {
            record.durable.insert(write);
        }
        record.coverage.reached(if by_async {
            Situation::AckUnderAsync
        } else {
            Situation::AckUnderSync
        });
    }

    /// `node` says to somebody that it holds `writes`.
    pub(super) fn gave_word(&self, node: NodeId, writes: impl IntoIterator<Item = u64>) {
        self.0.lock().word.entry(node).or_default().extend(writes);
    }

    /// `node` has a directory with `writes` in the place of its own, while
    /// `leader` leads. What it no longer has of what it gave its word for has to
    /// be with a third.
    pub(super) fn replaced(
        &self,
        at: Duration,
        node: NodeId,
        leader: NodeId,
        writes: &BTreeSet<u64>,
    ) {
        let last = {
            let mut record = self.0.lock();
            let word = record.word.entry(node).or_default();
            let gone: BTreeSet<u64> = word
                .extract_if(.., |write| !writes.contains(write))
                .collect();
            let elsewhere = record.given_by_others(&[node, leader]);
            let owed = gone.intersection(&record.durable);
            owed.copied().find(|write| !elsewhere.contains(write))
        };
        if let Some(write) = last {
            let what = format!(
                "node{node} gave up write {write}, which nobody but node{leader}, the leader, has"
            );
            self.violate(at, "W1", what);
        }
    }

    /// The disk of `node` lost all but `writes`, by no doing of its own.
    pub(super) fn has_left(&self, node: NodeId, writes: &BTreeSet<u64>) {
        if let Some(word) = self.0.lock().word.get_mut(&node) {
            word.retain(|write| writes.contains(write));
        }
    }

    /// An operator lets go of `lost`, and with it of the writes that no other
    /// node has: neither gave its word for, nor holds on one of the `disks`
    /// that are left. A node whose clone has just taken its place has yet to say
    /// a word.
    pub(super) fn let_go_of(&self, at: Duration, lost: NodeId, disks: BTreeSet<u64>) {
        let mut record = self.0.lock();
        let mut kept = record.given_by_others(&[lost]);
        kept.extend(disks);
        record.let_go_at = at;
        let before = record.durable.len();
        record.durable.retain(|write| kept.contains(write));
        record.let_go += before - record.durable.len();
    }

    /// Whether this is the first sight of `node` leading `term`, and nobody has
    /// led a later one. A node suspended as it won wakes to a term long over.
    ///
    /// L1: nobody else has led it. A lease, a clearance and an open primary are
    /// all known by the number of their leader's term.
    pub(super) fn newly_elected(&self, at: Duration, term: u64, node: NodeId) -> bool {
        let mut record = self.0.lock();
        let last = record.elected.last_key_value();
        let newest = last.is_none_or(|(last, _)| *last < term);
        let first = *record.elected.entry(term).or_insert(node);
        if first != node {
            drop(record);
            let what = format_args!("node{first} and node{node} both lead term {term}");
            self.violate(at, "L1", what);
            return false;
        }
        if !newest {
            return false;
        }
        if record.elected.len() > 1 {
            record.coverage.reached(Situation::Failover);
        }
        if record.unopened.replace(node).is_some() {
            record.coverage.reached(Situation::DeposedBeforeOpening);
        }
        true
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
        let wakes = {
            let mut record = self.0.lock();
            record.turned = true;
            record.unopened = None;
            record.away.contains(&node)
        };
        // A statement under way as its machine stopped lands as it wakes, and
        // the fence has its bound to close what that opened.
        if !wakes && let Some(lost) = self.first_missing(holds) {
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
            // As it was last seen: a suspended node applies nothing.
            let by_async = |node| {
                let seen = record.async_seen.get(&node);
                record.committed_async.contains(&node)
                    || seen.is_some_and(|seen| at.saturating_sub(*seen) < MODE_SETTLES)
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

    /// W1, T1 and T2, for the clients in `book`, by the WAL of the final
    /// primary and the `rows` it shows.
    pub(super) fn judge(&self, at: Duration, book: &Book, wal: &Wal, rows: &BTreeMap<Key, Row>) {
        let judged = {
            let record = self.0.lock();
            let ending = Ending {
                at,
                wal,
                rows,
                durable: &record.durable,
                let_go: record.let_go_at,
            };
            judge(book, &ending)
        };
        {
            let mut record = self.0.lock();
            record.line(at, &format_args!("transactions {:016x}", judged.digest));
            record.coverage.transactions = judged.transactions;
            for situation in judged.reached {
                record.coverage.reached(situation);
            }
        }
        if let Some((contract, how)) = judged.violation {
            self.violate(at, contract, how);
        }
    }

    /// The writes no failover may lose.
    pub(super) fn owed(&self) -> BTreeSet<u64> {
        self.0.lock().durable.clone()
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
        if hosts.iter().filter(|host| host.leads).count() > 1 {
            self.reached(Situation::TwoLeaders);
        }
        for host in hosts {
            self.follow_mode(at, host);
            let since = {
                let mut record = self.0.lock();
                record.away.remove(&host.node);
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
                record.coverage.reached(Situation::ReturnToSync);
                record.line(at, &format_args!("node{node} applies sync"));
            }
        } else if record.committed_async.insert(node) {
            record.turned = true;
            record.coverage.reached(Situation::AsyncFallback);
            record.line(at, &format_args!("node{node} applies async"));
        }
    }

    /// Forget how long `node` has been writable: it did not run meanwhile.
    pub(super) fn stopped_running(&self, node: NodeId) {
        let mut record = self.0.lock();
        record.away.insert(node);
        record.unfenced.remove(&node);
        record.relaying.remove(&node);
    }
}

impl Record {
    /// What a node other than `these` has and gave its word for.
    fn given_by_others(&self, these: &[NodeId]) -> BTreeSet<u64> {
        let others = self.word.iter().filter(|(node, _)| !these.contains(node));
        others.flat_map(|(_, writes)| writes).copied().collect()
    }

    fn line(&mut self, at: Duration, what: &dyn Display) {
        let line = format!("{:>7} ms  {what}", at.as_millis());
        self.digest(line.bytes().map(u64::from));
        self.lines.push(line);
    }

    fn digest(&mut self, words: impl IntoIterator<Item = u64>) {
        self.digest = digest(self.digest, words);
    }
}

/// Fold `words` into `digest`: FNV-1a over whole words.
pub(super) fn digest(digest: u64, words: impl IntoIterator<Item = u64>) -> u64 {
    words.into_iter().fold(digest, |digest, word| {
        (digest ^ word).wrapping_mul(0x0100_0000_01b3)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A leader that shows a write nobody else has, a second after its log was
    /// last seen in this mode.
    fn shows_alone(committed_async: bool) -> Option<String> {
        let history = History::default();
        let leader = Observation {
            node: 1,
            leads: true,
            lease_valid: true,
            client_writable: true,
            committed_async,
        };
        history.observe(Duration::ZERO, &[leader]);
        history.showed(Some(Shown {
            node: 1,
            writes: vec![7],
            required: 1,
        }));
        history.hold_shown(Duration::from_secs(1), || vec![(1, vec![7]), (2, vec![])]);
        history.violation()
    }

    /// Suspended, it is not seen, and applies nothing that would end async.
    #[test]
    fn a_leader_under_async_shows_what_it_likes_for_as_long_as_it_is_not_seen() {
        assert_eq!(shows_alone(true), None);
        assert!(shows_alone(false).is_some_and(|broken| broken.starts_with("L4")));
    }

    /// A node that lacks an acknowledged write opens, and stays open this long.
    fn opens_without(wakes: bool, stays: Duration) -> Option<String> {
        let history = History::default();
        history.0.lock().durable.insert(7);
        let mut open = Observation {
            node: 1,
            leads: true,
            lease_valid: false,
            client_writable: false,
            committed_async: false,
        };
        history.observe(Duration::ZERO, &[open]);
        if wakes {
            history.stopped_running(1);
        }
        history.opened(Duration::from_secs(9), 1, &[]);
        open.client_writable = true;
        history.observe(Duration::from_secs(9), &[open]);
        history.observe(Duration::from_secs(9) + stays, &[open]);
        history.violation()
    }

    #[test]
    fn a_leader_that_wakes_as_it_opens_has_the_fences_bound_to_close() {
        assert_eq!(opens_without(true, FENCE_BOUND), None);
        let late = opens_without(true, FENCE_BOUND + Duration::from_millis(5));
        assert!(late.is_some_and(|broken| broken.starts_with("L2")));
        let awake = opens_without(false, Duration::ZERO);
        assert!(awake.is_some_and(|broken| broken.starts_with("L3")));
    }
}
