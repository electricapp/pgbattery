//! One run: form a cluster, break it as the schedule says, heal a quorum of
//! it, then all of it, and hold what is left to its promises.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use parking_lot::Mutex;
use rand::rngs::SmallRng;
use rand::{Rng as _, RngExt as _, SeedableRng as _};

use super::boundary::{Aim, Boundary};
use super::coverage::{Claim, Coverage, Situation};
use super::faults::{Fault, KINDS, Reach};
use super::history::{History, Observation};
use super::host::{Host, Seat};
use super::net::Net;
use super::pg_disk::DiskHealth;
use super::postgres::{PEER_TIMEOUT, RECEIVER_RETRY};
use super::runtime::SimulationThread;
use super::storage_faults::Atlas;
use super::swarm::{self, MAX_TIMED, Mix, Schedule, Timings};
use super::transcript::Transcript;
use super::{STEP, Sabotage, switched_on};
use crate::governor::DEFAULT_LEASE_DURATION;
use crate::governor::reconciler::replication::required_sync_standbys;
use crate::governor::state_machine::NodeId;
use crate::supervisor::Holds;

/// Longer than the model takes to start a server.
pub(super) const FOUNDER_LEADS_BY: Duration = Duration::from_millis(700);
/// How long the founding cluster may take to serve every member.
const FORMATION_BOUND: Duration = Duration::from_mins(1);
/// V2: every member streaming again this soon after the last fault heals, and
/// what it takes to copy a directory.
const RESYNC_BOUND: Duration = Duration::from_mins(2);
/// Docker's restart of a process that exited.
const RESTART: Duration = Duration::from_secs(1);
/// How often [`Fault::HintBits`] writes.
const HINT_BITS_EVERY_MS: u128 = 50;

#[derive(Debug, Clone, Copy)]
enum Event {
    /// Draw a fault and apply it to the cluster as it is then.
    Strike,
    /// Do so around the moment a timer of this node runs out.
    AimedStrike(Aim, NodeId),
    /// Draw who is healed when the faults stop, and strike at the others.
    PickQuorum,
    Apply(Fault, Duration),
    End(Fault),
}

/// What breaks the cluster.
#[derive(Clone)]
pub(super) enum Plan {
    /// Whatever the seed draws.
    Drawn,
    /// What is written, under the seed's delays.
    Written(Schedule),
}

pub(super) struct Ran {
    pub history: History,
    /// What it was given, with the strikes as they landed: under the same
    /// seed, the same run again.
    pub schedule: Schedule,
    pub coverage: Coverage,
}

pub(super) struct World {
    pub(super) now: Duration,
    /// Draws the faults, and nothing in a run whose faults are written.
    pub(super) rng: SmallRng,
    pub(super) net: Net,
    pub(super) hosts: Vec<Host>,
    pub(super) history: History,
    pub(super) transcript: Transcript,
    /// By time, what breaks before what heals, then as they were planned.
    events: BTreeMap<(Duration, bool, u64), Event>,
    planned: u64,
    /// What this run is given. The strikes a seed draws are added as they land.
    schedule: Schedule,
    pub(super) mix: Option<Mix>,
    pub(super) atlas: Atlas,
    /// When the founding cluster first served. Strikes are timed from then.
    served: Option<Duration>,
    /// The nodes whose tables are read for the first time.
    pub(super) queried: BTreeSet<NodeId>,
    /// The nodes that are lost for good, with their disks.
    pub(super) lost: BTreeSet<NodeId>,
    _thread: SimulationThread,
}

/// The generator of one thing the seed decides. Each has its own, so that one
/// drawing more leaves the rest as they were.
fn stream(seed: u64, of: &str) -> SmallRng {
    // FNV-1a.
    let named = of.bytes().fold(0xcbf2_9ce4_8422_2325, |hash: u64, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    });
    SmallRng::seed_from_u64(seed ^ named)
}

impl World {
    pub(super) fn new(seed: u64, plan: Plan, sabotage: Option<Sabotage>) -> Self {
        let mut rng = stream(seed, "faults");
        let (schedule, mix) = match plan {
            Plan::Drawn => {
                let (schedule, mix) = swarm::draw(&mut rng);
                (schedule, Some(mix))
            }
            Plan::Written(schedule) => (schedule, None),
        };
        let thread = SimulationThread::new(stream(seed, "raft").next_u64());
        let history = History::default();
        let net = Net::new(stream(seed, "net").next_u64(), history.clone());
        let transcript = Transcript::default();
        let transactions = Arc::new(AtomicU64::new(1));
        let hosts = (1..=schedule.nodes)
            .map(|node| {
                Host::new(Seat {
                    node,
                    members: (1..=schedule.nodes).collect(),
                    net: net.clone(),
                    history: history.clone(),
                    transcript: transcript.clone(),
                    rng: Arc::new(Mutex::new(stream(seed, &format!("node {node}")))),
                    transactions: Arc::clone(&transactions),
                    timings: schedule.timings,
                    clients: schedule.clients,
                    pause_ms: schedule.pause_ms,
                    archiving: schedule.archiving,
                    shares_blocks: schedule.shares_blocks,
                    disk: DiskHealth::sound(history.clone()),
                    raft_disk: DiskHealth::sound(history.clone()),
                    sabotage,
                })
            })
            .collect();
        Self {
            now: Duration::ZERO,
            rng,
            net,
            hosts,
            history,
            transcript,
            events: BTreeMap::new(),
            planned: 0,
            schedule,
            mix,
            atlas: Atlas::default(),
            served: None,
            queried: BTreeSet::new(),
            lost: BTreeSet::new(),
            _thread: thread,
        }
    }

    pub(super) fn members(&self) -> RangeInclusive<NodeId> {
        1..=self.schedule.nodes
    }

    pub(super) fn run(mut self) -> Ran {
        // A standby that finds no primary waits seconds to ask again, so the
        // founder comes first.
        self.host(1).boot(Duration::ZERO);
        while self.now < FOUNDER_LEADS_BY {
            self.step();
        }
        for host in self.hosts.iter_mut().skip(1) {
            host.boot(self.now);
        }
        self.live();
        let coverage = self.history.coverage(self.now);
        for host in &mut self.hosts {
            host.crash(self.now);
        }
        Ran {
            history: self.history,
            schedule: self.schedule,
            coverage,
        }
    }

    fn live(&mut self) {
        if !self.runs_until(FORMATION_BOUND, Self::serves_everyone) {
            self.verdict("V1", "the founding cluster never served");
            return;
        }
        self.served = Some(self.now);
        self.plan_strikes();
        let over = self.now + Duration::from_millis(self.schedule.over_ms);
        while self.now < over && self.history.violation().is_none() {
            self.step();
        }
        self.fire();
        let broken = self.freeze();
        self.quorum_serves();
        for fault in broken {
            self.end_now(fault);
        }
        self.history.fault(self.now, "over");
        let mut owed = self.kept_a_quorums_stores();
        let bound = RESYNC_BOUND + Duration::from_millis(self.schedule.timings.copy_ms);
        if owed && !self.runs_until(bound, Self::serves_everyone) {
            let all: Vec<NodeId> = self.members().collect();
            owed = !self.waits_for_a_refused() && !self.has_no_good_copy(&all);
            if owed {
                let bound = bound.as_secs();
                self.verdict(
                    "V2",
                    format_args!("a member is not streaming {bound} s after the last fault"),
                );
            } else {
                self.history.stalemate();
            }
        }
        // No run passes without being judged, but for one whose cluster owes
        // nobody a primary: this panics for want of one.
        let primary = self.hosts.iter().find(|host| host.serves());
        if self.history.violation().is_none() && (primary.is_some() || owed) {
            let data = primary.unwrap().data();
            let (wal, rows) = (data.wal(), data.rows());
            self.transcript
                .read(|book| self.history.judge(self.now, book, &wal, &rows));
        }
    }

    /// No more faults. The quorum is healed; what else is broken stays so,
    /// and is returned.
    fn freeze(&mut self) -> Vec<Fault> {
        self.mix = None;
        for host in &self.hosts {
            host.drive().disarm();
        }
        let ends = std::mem::take(&mut self.events).into_values();
        let lasting = ends.filter_map(|event| match event {
            Event::End(fault) => Some(fault),
            _ => None,
        });
        let quorum = self.schedule.quorum.clone();
        let (stays, heals): (Vec<Fault>, Vec<Fault>) = lasting.partition(|fault| {
            let (_, reach) = fault.describe();
            match reach {
                Reach::Node(node) => !quorum.contains(&node),
                Reach::Link(a, b) => !quorum.contains(&a) || !quorum.contains(&b),
                Reach::Cluster | Reach::Moment => false,
            }
        });
        for fault in heals {
            self.end_now(fault);
        }
        self.history.fault(
            self.now,
            format_args!("frozen: {stays:?} but for {quorum:?}"),
        );
        if !stays.is_empty() {
            self.history.reached(Situation::QuorumLeftAlone);
        }
        stays
    }

    /// V1: a quorum that can talk elects, opens and serves, whatever has
    /// become of the rest.
    ///
    /// Unless one of it holds less than it gave up, on a backup: that may be the
    /// last copy of a write but for one outside, which the others wait for. Nor
    /// is it owed by a quorum one of whose Raft stores is bad, or without a good
    /// copy ([`Self::has_no_good_copy`], [`Self::lost_what_it_told`]).
    fn quorum_serves(&mut self) {
        let bad = self.spoilt();
        // A deposed leader acknowledges nothing past its lease.
        let from = self.now + DEFAULT_LEASE_DURATION;
        let bound = service_bound(self.schedule.timings);
        let began = self.now;
        let quorum = self.schedule.quorum.clone();
        let gave_up = |world: &Self| {
            let mut members = world.hosts.iter().zip(world.members());
            members.any(|(host, id)| quorum.contains(&id) && host.data().gave_up())
        };
        // A clone takes the time it takes, but no more than nobody can spare.
        let mut copying = Duration::ZERO;
        let longest = Duration::from_millis(self.schedule.timings.copy_ms);
        // Another has to lead for a page that is found to be damaged only now.
        let mut changes = Duration::ZERO;
        let mut known = self.damaged_in(&quorum);
        while self.history.last_acked() <= from && self.history.violation().is_none() {
            let at = self.now;
            if at >= began + bound + copying + changes {
                break;
            }
            let waits = self.waits_for_a_clone(&quorum);
            self.step();
            if waits && copying < longest {
                copying += self.now.saturating_sub(at);
            }
            for node in self.damaged_in(&quorum) {
                if known.insert(node) {
                    changes += leader_change(self.schedule.timings);
                }
            }
        }
        let waived = copying + changes;
        if self.history.last_acked() > from {
            self.history.served_after(self.now.saturating_sub(began));
            return;
        }
        if quorum.iter().any(|id| bad.contains(id)) {
            return;
        }
        let held: Vec<_> = quorum.iter().map(|id| self.host(*id).holds()).collect();
        let excused = self.has_no_good_copy(&quorum) || self.lost_what_it_told(&quorum);
        if !gave_up(self) && !excused {
            let bound = (bound + waived).as_secs();
            self.verdict(
                "V1",
                format_args!(
                    "a healed quorum acknowledged no write within {bound} s, holding {held:?}"
                ),
            );
        } else if self.history.violation().is_none() {
            self.history.stalemate();
            self.history
                .fault(self.now, format_args!("stalemate: {held:?}"));
        }
    }

    /// Which of `nodes` know that they have a damaged page.
    fn damaged_in(&self, nodes: &[NodeId]) -> BTreeSet<NodeId> {
        let members = self.members().zip(&self.hosts);
        let members = members.filter(|(id, host)| nodes.contains(id) && host.data().knows_damage());
        members.map(|(id, _)| id).collect()
    }

    /// Whether each of `nodes` that has the most WAL has a damaged page, but for
    /// one that no restart brings back. Nobody can be cloned from them, and who
    /// has less may have the last good copy of that page: what to give up is an
    /// operator's to say. No node can know that nothing of the rest was
    /// acknowledged.
    fn has_no_good_copy(&self, nodes: &[NodeId]) -> bool {
        let members = self.hosts.iter().zip(self.members());
        let members = members.filter(|(host, id)| nodes.contains(id) && !host.is_refused());
        let held = members.map(|(host, _)| (host.holds().1, host.data().is_damaged()));
        let held: Vec<((u32, u64), bool)> = held.collect();
        let most = held.iter().map(|(end, _)| *end).max();
        let mut with_the_most = held.iter().filter(|(end, _)| Some(*end) == most);
        !held.is_empty() && with_the_most.all(|(_, damaged)| *damaged)
    }

    /// Whether one of `nodes` told who leads now of WAL that a disk has lost since
    /// and none of them has. It may have confirmed what was in it, and somebody
    /// else may have that: the leader waits for them, or for an operator.
    fn lost_what_it_told(&self, nodes: &[NodeId]) -> bool {
        let members = self.hosts.iter().zip(self.members());
        let members = members.filter(|(_, id)| nodes.contains(id));
        let members: Vec<&Host> = members.map(|(host, _)| host).collect();
        let most = members.iter().map(|host| host.holds().1).max();
        let mut lost = members.iter().filter_map(|it| it.data().no_longer_has());
        lost.any(|(told, end)| self.newest_leader() == Some(told) && Some(end) > most)
    }

    fn newest_leader(&self) -> Option<NodeId> {
        let members = self.members().zip(&self.hosts);
        let led = members.filter_map(|(id, host)| Some((host.leads_in()?, id)));
        led.max().map(|(_, leader)| leader)
    }

    /// Whether a majority could serve under one of `quorum` as it is: each hears
    /// that one, and has WAL that is on its history.
    fn could_serve_without_a_copy(&self, quorum: &[NodeId]) -> bool {
        let members = self.members().zip(&self.hosts);
        let there = members.filter(|(id, host)| quorum.contains(id) && host.is_running());
        let holds = there.filter_map(|(id, host)| Some((id, host.data().holds()?)));
        let holds: BTreeMap<NodeId, Holds> = holds.collect();
        holds.iter().any(|(leader, its)| {
            let follows = |(id, holds): &(&NodeId, &Holds)| {
                let hears = *id == leader || self.net.connects_all(*leader, **id);
                hears && holds.follows(its)
            };
            2 * holds.iter().filter(follows).count() > self.hosts.len()
        })
    }

    /// Whether the newest leader, of the quorum or not, has too few standbys in
    /// it that it hears and that are not cloning it, and nobody could do without
    /// the copy. One that clones anybody else is only held up.
    fn waits_for_a_clone(&self, quorum: &[NodeId]) -> bool {
        if self.could_serve_without_a_copy(quorum) {
            return false;
        }
        let needed = required_sync_standbys(self.hosts.len() - 1);
        self.newest_leader().is_some_and(|leader| {
            let clones = self.history.cloning(leader);
            let others = quorum.iter().filter(|id| **id != leader);
            let heard = others.filter(|id| self.net.connects(leader, **id));
            let free = heard.filter(|id| !clones.contains(id)).count();
            !clones.is_empty() && free < needed
        })
    }

    /// A liveness verdict, unless a safety one already ended the run.
    fn verdict(&self, contract: &str, what: impl std::fmt::Display) {
        if self.history.violation().is_none() {
            self.history.violate(self.now, contract, what);
        }
    }

    fn serves_everyone(&self) -> bool {
        let refused = self.refused();
        let mut hosts = self.hosts.iter();
        hosts.any(|host| host.serves_whole_cluster(refused))
    }

    /// Step until `done`, for at most `bound`. True once it is; a violation
    /// ends the run early.
    fn runs_until(&mut self, bound: Duration, done: impl Fn(&Self) -> bool) -> bool {
        let deadline = self.now + bound;
        while !done(self) {
            if self.now >= deadline || self.history.violation().is_some() {
                return false;
            }
            self.step();
        }
        true
    }

    /// Everything planned for this moment or before it.
    fn fire(&mut self) {
        while let Some(event) = self.events.first_entry() {
            let at = event.key().0;
            if at > self.now {
                break;
            }
            match event.remove() {
                Event::Strike => {
                    let node = self.victim();
                    self.strike(at, node);
                }
                Event::AimedStrike(aim, node) => {
                    // Half at the node whose timer it is.
                    let node = if self.rng.random_bool(0.5) {
                        node
                    } else {
                        self.victim()
                    };
                    if self.strike(at, node) {
                        let landing = Claim::Landing(aim.boundary, aim.side);
                        self.history.reached(landing);
                    }
                }
                Event::PickQuorum => self.pick_quorum(at),
                Event::Apply(fault, lasts) => {
                    self.apply(at, fault, lasts);
                }
                Event::End(fault) => self.end_now(fault),
            }
        }
    }

    fn step(&mut self) {
        self.fire();
        self.now += STEP;
        let seen: Vec<Observation> = self
            .hosts
            .iter()
            .filter_map(|host| host.step(self.now))
            .collect();
        self.history.observe(self.now, &seen);
        self.survey();
        self.notice_readers();
        self.history.hold_shown(self.now, || {
            let disks = self.members().zip(&self.hosts);
            disks
                .map(|(node, host)| (node, host.data().writes()))
                .collect()
        });
        if self.now.as_millis().is_multiple_of(HINT_BITS_EVERY_MS) {
            for node in self.queried.clone() {
                self.host(node).data().write_hint_bits();
            }
        }
        let turned = self.history.turned();
        if self.served.is_some() {
            if turned {
                self.ambush();
            }
            self.take_aim();
        }
        if let Some(panic) = SimulationThread::panic() {
            self.history.violate(self.now, "no panic", panic);
        }
        for node in self.members() {
            if self.host(node).has_exited() {
                self.history
                    .fault(self.now, format_args!("node{node} exited"));
                let now = self.now;
                self.host(node).exit(now);
                self.schedule(RESTART, Event::End(Fault::Crash(node)));
            }
        }
    }

    /// Note what a leader shows whenever a gateway begins to relay to it, and
    /// whenever it releases commits while one does.
    fn notice_readers(&self) {
        let relayed_to: Vec<Option<NodeId>> = self.hosts.iter().map(Host::relays_to).collect();
        let released: Vec<bool> = self.hosts.iter().map(|h| h.data().has_released()).collect();
        for (reader, leader) in self.members().zip(&relayed_to) {
            let begins = self.history.begins_to_relay(reader, *leader);
            let shown = self.members().zip(&self.hosts).zip(&released);
            for ((node, host), released) in shown {
                if *leader == Some(node) && (begins || *released) {
                    self.history.showed(host.data().shows(node));
                }
            }
        }
    }

    fn schedule(&mut self, after: Duration, event: Event) {
        let heals = matches!(event, Event::End(_));
        self.events
            .insert((self.now + after, heals, self.planned), event);
        self.planned += 1;
    }

    fn millis(&mut self, range: Range<u64>) -> Duration {
        Duration::from_millis(self.rng.random_range(range))
    }

    fn plan_strikes(&mut self) {
        let Some(mix) = self.mix.clone() else {
            for (after, fault, lasts) in self.schedule.strikes.clone() {
                let apply = Event::Apply(fault, Duration::from_millis(lasts));
                self.schedule(Duration::from_millis(after), apply);
            }
            return;
        };
        let over = Duration::from_millis(self.schedule.over_ms);
        let mut after = self.millis(0..mix.gap_ms);
        for _ in 0..MAX_TIMED {
            if after >= over {
                break;
            }
            self.schedule(after, Event::Strike);
            after += self.millis(1..mix.gap_ms);
        }
        self.schedule(over, Event::PickQuorum);
        if switched_on().is_none()
            && let Some(aim) = mix.aim
        {
            self.lead_to(aim.boundary);
        }
    }

    /// Bring about what starts the timer behind `boundary`, if few runs would.
    fn lead_to(&mut self, boundary: Boundary) {
        let Some(leader) = self.leader() else {
            return;
        };
        let silent = self.other_than(leader);
        for other in self.members().filter(|node| *node != leader) {
            let (fault, lasts) = match boundary {
                // Every standby loses its stream, and asks again in a while.
                Boundary::AsyncFallback | Boundary::ReturnToSync => {
                    (Fault::Reset(leader, other), Duration::ZERO)
                }
                Boundary::PeerTimeout if other == silent => {
                    (Fault::CutPair(leader, other), PEER_TIMEOUT * 2)
                }
                _ => continue,
            };
            let after = self.millis(0..200);
            self.schedule(after, Event::Apply(fault, lasts));
        }
    }

    /// Leave a bare majority to be healed. The others, those with a bad Raft
    /// store and then the leader first if the run is after leaders, are struck
    /// once more, half of them dead for good.
    fn pick_quorum(&mut self, at: Duration) {
        let mut quorum: Vec<NodeId> = self.members().collect();
        let mut without = self.victim();
        while 2 * quorum.len() > self.hosts.len() + 1 {
            let bad = self.spoilt();
            without = *quorum
                .iter()
                .find(|id| bad.contains(id))
                .unwrap_or(&without);
            quorum.retain(|id| *id != without);
            if self.rng.random_bool(0.5) {
                self.apply(at, Fault::Crash(without), RESTART);
            } else {
                self.strike(at, without);
            }
            without = quorum[self.rng.random_range(0..quorum.len())];
        }
        self.schedule.quorum = quorum;
    }

    /// Strike just after the cluster turned: what some nodes know by then and
    /// others do not is where a race would be.
    fn ambush(&mut self) {
        let Some(at_turn) = self.mix.as_ref().map(|mix| mix.at_turn) else {
            return;
        };
        if !self.rng.random_bool(at_turn) {
            return;
        }
        let after = self.millis(1..600);
        if let Some(mix) = &mut self.mix
            && mix.ambushes > 0
        {
            mix.ambushes -= 1;
            self.schedule(after, Event::Strike);
        }
    }

    /// Strike around the moment the timer this run aims at runs out.
    fn take_aim(&mut self) {
        let Some(aim) = self.mix.as_ref().and_then(|mix| mix.aim) else {
            return;
        };
        let near = |host: &Host| {
            let out = host.runs_out(aim.boundary, self.now);
            out.is_some_and(|out| Aim::is_near(out, self.now))
        };
        let Some(index) = self.hosts.iter().position(near) else {
            return;
        };
        if let Some(mix) = &mut self.mix {
            let left = aim.left - 1;
            mix.aim = (left > 0).then_some(Aim { left, ..aim });
        }
        let node = NodeId::try_from(index).unwrap() + 1;
        self.schedule(aim.side.wait(), Event::AimedStrike(aim, node));
    }

    pub(super) fn host(&mut self, node: NodeId) -> &mut Host {
        &mut self.hosts[usize::try_from(node).unwrap() - 1]
    }

    fn leader(&self) -> Option<NodeId> {
        let mut hosts = self.hosts.iter().zip(self.members());
        hosts.find(|(host, _)| host.leads()).map(|(_, node)| node)
    }

    /// The leader, whose loss is what failover is about, or anyone.
    fn victim(&mut self) -> NodeId {
        let at_leader = self.mix.as_ref().map_or(0.0, |mix| mix.at_leader);
        match self.leader() {
            Some(leader) if self.rng.random_bool(at_leader) => leader,
            _ => self.rng.random_range(1..=self.schedule.nodes),
        }
    }

    /// Whether what was drawn found something to break.
    fn strike(&mut self, at: Duration, node: NodeId) -> bool {
        let Some(mix) = self.mix.clone() else {
            return false;
        };
        let kind = &KINDS[self.pick(&mix.weights)];
        let fault = (kind.draw)(self, node);
        let lasts = self.millis(kind.lasts.clone().unwrap_or(mix.lasts));
        self.apply(at, fault, lasts)
    }

    /// Break the cluster at `at`, which is at most a step ago. False when the
    /// fault found nothing to break.
    fn apply(&mut self, at: Duration, fault: Fault, lasts: Duration) -> bool {
        if !self.begin(fault) {
            return false;
        }
        let (kind, reach) = fault.describe();
        self.history.reached(Claim::Fault(kind));
        let lasts = if reach == Reach::Moment {
            self.history.fault(self.now, format_args!("{fault:?}"));
            Duration::ZERO
        } else {
            self.history
                .fault(self.now, format_args!("{fault:?} for {lasts:?}"));
            self.schedule(lasts, Event::End(fault));
            lasts
        };
        if self.mix.is_some()
            && let Some(served) = self.served
        {
            let millis = |time: Duration| u64::try_from(time.as_millis()).unwrap();
            let strike = (millis(at.saturating_sub(served)), fault, millis(lasts));
            self.schedule.strikes.push(strike);
        }
        true
    }

    fn end_now(&mut self, fault: Fault) {
        if self.end(fault) {
            self.history.fault(self.now, format_args!("{fault:?} ends"));
        }
    }
}

/// How soon a quorum that can talk has to serve, from the timers it waits for.
fn service_bound(timings: Timings) -> Duration {
    // A connection the faults left dead is given up.
    PEER_TIMEOUT
        + leader_change(timings)
        // The standby that has to hold each write rewinds and streams.
        + PEER_TIMEOUT
        + RECEIVER_RETRY
}

fn leader_change(timings: Timings) -> Duration {
    let election = Duration::from_millis(timings.election_ms);
    // The lost leader's lease runs out, and the winner's hold-down after it.
    DEFAULT_LEASE_DURATION * 2
        // Openraft draws a timeout of one to two of these; two split votes.
        + election * 2 * 3
}
