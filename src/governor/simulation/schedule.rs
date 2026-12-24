//! One seed's run: form a cluster, break it in ways the seed chooses, heal
//! it, and hold what is left to its promises.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use parking_lot::Mutex;
use rand::rngs::SmallRng;
use rand::{Rng as _, RngExt as _, SeedableRng as _};

use super::history::{History, Observation};
use super::host::{Host, Seat};
use super::net::{Net, Weather};
use super::runtime::SimulationThread;
use super::{STEP, Sabotage, archiving};
use crate::config::constants::{
    DEFAULT_ELECTION_TIMEOUT_MS, DEFAULT_HEARTBEAT_INTERVAL_MS, REPLICA_DISCONNECT_TIMEOUT_MS,
};
use crate::governor::state_machine::NodeId;

const MEMBERS: [NodeId; 3] = [1, 2, 3];

/// How long the founding cluster may take to serve every member.
const FORMATION_BOUND: Duration = Duration::from_mins(1);
/// V1: a writable leader this soon after the last fault heals.
const RECOVERY_BOUND: Duration = Duration::from_secs(30);
/// V2: every member streaming again this soon after it.
const RESYNC_BOUND: Duration = Duration::from_mins(2);
/// Docker's restart of a process that exited.
const RESTART: Duration = Duration::from_secs(1);
/// How often [`Fault::HintBits`] writes.
const HINT_BITS_EVERY: Duration = Duration::from_millis(50);

/// What a fault does, and what ends it.
#[derive(Debug, Clone, Copy)]
pub(super) enum Fault {
    /// The link delivers nothing in these directions.
    Cut {
        node: NodeId,
        inbound: bool,
        outbound: bool,
    },
    CutPair(NodeId, NodeId),
    Crash(NodeId),
    /// A crash that is back at once, inside every lease it held or honoured.
    Bounce(NodeId),
    Suspend(NodeId),
    Reset(NodeId, NodeId),
    Storm,
    SlowDisk(NodeId),
    Transfer {
        to: NodeId,
    },
    /// Queries read a table for the first time since it was written, for as
    /// long as this lasts: that is WAL, on a fenced primary too.
    HintBits(NodeId),
    /// A crash that nothing ends.
    Lose(NodeId),
    /// An operator removes a lost node, and accepts to lose what only it holds.
    Remove(NodeId),
    /// The disk of a node that is down loses the end of its WAL, from the last
    /// write that both others have.
    LoseWal(NodeId),
}

#[derive(Debug, Clone, Copy)]
enum Event {
    /// Draw a fault and apply it to the cluster as it is then.
    Strike(u64),
    Apply(Fault, Duration),
    End(Fault),
}

/// What breaks the cluster.
pub(super) enum Plan {
    /// Faults and timings drawn from the seed, without the faults numbered.
    Drawn { except: BTreeSet<u64> },
    /// The seed decides only the delays. A drawn schedule is lost when the
    /// draw changes; one worth keeping is written down.
    Scripted(&'static Script),
}

pub(super) struct Script {
    pub timings: Timings,
    /// When after the cluster first serves, what, and for how long, in ms.
    pub faults: &'static [(u64, Fault, u64)],
    /// Whoever leads once those are over is lost for good.
    pub then_loses_leader: bool,
    /// Servers that archive their WAL.
    pub archiving: bool,
}

/// The configured timings schedules differ in.
#[derive(Debug, Clone, Copy)]
#[allow(
    clippy::struct_field_names,
    reason = "named for the config keys, whose unit is in the name"
)]
pub(super) struct Timings {
    pub election_ms: u64,
    pub heartbeat_ms: u64,
    /// How long without a standby before the leader falls back to async.
    pub disconnect_ms: u64,
}

impl Timings {
    fn draw(rng: &mut SmallRng) -> Self {
        // The default, whose election timeout makes voters wait out a whole
        // lease, and one so short that only the hold-down does.
        let (election_ms, heartbeat_ms) = [
            (DEFAULT_ELECTION_TIMEOUT_MS, DEFAULT_HEARTBEAT_INTERVAL_MS),
            (300, 100),
        ][rng.random_range(0..2)];
        Self {
            election_ms,
            heartbeat_ms,
            // The default, and two that reach the fallback inside a fault.
            disconnect_ms: [REPLICA_DISCONNECT_TIMEOUT_MS, 5_000, 2_000][rng.random_range(0..3)],
        }
    }
}

pub(super) struct World {
    now: Duration,
    rng: SmallRng,
    net: Net,
    hosts: Vec<Host>,
    history: History,
    /// By time, then in the order they were planned.
    events: BTreeMap<(Duration, u64), Event>,
    planned: u64,
    /// Strikes that wait for the cluster to turn, and land just after: what
    /// some nodes know by then and others do not is where a race would be.
    ambushes: std::ops::Range<u64>,
    plan: Plan,
    _thread: SimulationThread,
}

/// The most strikes one seed plans.
pub(super) const MAX_STRIKES: u64 = 8;

impl World {
    pub(super) fn new(seed: u64, plan: Plan, sabotage: Option<Sabotage>) -> Self {
        let mut rng = SmallRng::seed_from_u64(seed);
        let thread = SimulationThread::new(rng.next_u64());
        let history = History::default();
        let net = Net::new(rng.next_u64(), history.clone());
        let writes = Arc::new(AtomicU64::new(1));
        let (timings, archiving) = match &plan {
            Plan::Drawn { .. } => (Timings::draw(&mut rng), archiving()),
            Plan::Scripted(script) => (script.timings, script.archiving),
        };
        let hosts = MEMBERS
            .into_iter()
            .map(|node| {
                Host::new(Seat {
                    node,
                    members: MEMBERS.to_vec(),
                    net: net.clone(),
                    history: history.clone(),
                    rng: Arc::new(Mutex::new(SmallRng::seed_from_u64(rng.next_u64()))),
                    writes: Arc::clone(&writes),
                    timings,
                    archiving,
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
            events: BTreeMap::new(),
            planned: 0,
            ambushes: 0..0,
            plan,
            _thread: thread,
        }
    }

    pub(super) fn run(mut self) -> History {
        for host in &mut self.hosts {
            host.boot(Duration::ZERO);
        }
        self.live();
        for host in &mut self.hosts {
            host.crash(self.now);
        }
        self.history
    }

    fn live(&mut self) {
        if !self.runs_until(FORMATION_BOUND, Self::serves_everyone) {
            self.verdict("V1", "the founding cluster never served");
            return;
        }
        self.plan_strikes();
        while !self.events.is_empty() && self.history.violation().is_none() {
            self.step();
        }
        self.ambushes = 0..0;
        self.net.set_weather(Weather::CALM);
        self.net.heal_all(self.now);
        self.history.fault(self.now, "over");

        // Whoever a node replaces its directory from may have the last copy of
        // a write, and then two do not serve without it.
        let replacing = self.hosts.iter().any(|host| host.data().gave_up());
        if self.history.violation().is_none()
            && let Some(lost) = self.last_loss()
            && !replacing
        {
            self.lose_for_good(lost);
        }
        if !self.runs_until(RECOVERY_BOUND, |world| world.hosts.iter().any(Host::serves)) {
            self.verdict("V1", "no writable leader within 30 s of the last fault");
        }
        if !self.runs_until(RESYNC_BOUND, Self::serves_everyone) {
            self.verdict("V2", "a member is not streaming 2 min after the last fault");
        }
        if let Some((host, node)) = self.hosts.iter().zip(MEMBERS).find(|(h, _)| h.serves()) {
            self.history.settled(self.now, node, &host.data().writes());
        }
    }

    /// Which node the end of the schedule takes, if any.
    fn last_loss(&mut self) -> Option<NodeId> {
        match &self.plan {
            Plan::Drawn { .. } => self.rng.random_bool(0.5).then(|| self.victim()),
            Plan::Scripted(script) if script.then_loses_leader => self.leader(),
            Plan::Scripted(_) => None,
        }
    }

    /// The last fault takes a node that does not come back, at whatever point
    /// the two others are. One of them has to serve, whatever each holds that
    /// the other lacks.
    fn lose_for_good(&mut self, lost: NodeId) {
        let now = self.now;
        self.host(lost).crash(now);
        self.history.tally(|t| t.losses += 1);
        self.history
            .fault(now, format_args!("node{lost} is lost for good"));
        if !self.runs_until(RECOVERY_BOUND, |world| world.hosts.iter().any(Host::serves)) {
            let held = self.hosts.iter().map(Host::holds).collect::<Vec<_>>();
            self.verdict(
                "V1",
                &format!("two survivors do not serve, holding {held:?}"),
            );
            return;
        }
        let now = self.now;
        self.host(lost).boot(now);
        self.history.fault(now, format_args!("node{lost} returns"));
    }

    /// A liveness verdict, unless a safety one already ended the run.
    fn verdict(&self, contract: &str, what: &str) {
        if self.history.violation().is_none() {
            self.history.violate(self.now, contract, what);
        }
    }

    fn serves_everyone(&self) -> bool {
        self.hosts.iter().any(Host::serves_whole_cluster)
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

    fn step(&mut self) {
        while let Some(event) = self.events.first_entry() {
            if event.key().0 > self.now {
                break;
            }
            match event.remove() {
                Event::Strike(number) => self.strike(number),
                Event::Apply(fault, lasts) => self.apply(fault, lasts),
                Event::End(fault) => self.end(fault),
            }
        }
        self.now += STEP;
        let seen: Vec<Observation> = self
            .hosts
            .iter()
            .filter_map(|host| host.step(self.now))
            .collect();
        self.history.observe(self.now, &seen);
        self.notice_readers();
        self.history.hold_shown(self.now, || {
            let disks = MEMBERS.into_iter().zip(&self.hosts);
            disks
                .map(|(node, host)| (node, host.data().writes()))
                .collect()
        });
        if self.history.turned()
            && self.rng.random_bool(0.4)
            && let Some(number) = self.ambushes.next()
        {
            let after = self.millis(1..600);
            self.schedule(after, Event::Strike(number));
        }
        if let Some(panic) = SimulationThread::panic() {
            self.history.violate(self.now, "no panic", panic);
        }
        for (index, node) in (0..).zip(MEMBERS) {
            if self.hosts[index].has_exited() {
                self.history
                    .fault(self.now, format_args!("node{node} exited"));
                self.hosts[index].crash(self.now);
                self.schedule(RESTART, Event::End(Fault::Crash(node)));
            }
        }
    }

    /// Note what a leader shows whenever a gateway begins to relay to it, and
    /// whenever it releases commits while one does.
    fn notice_readers(&self) {
        let relayed_to: Vec<Option<NodeId>> = self.hosts.iter().map(Host::relays_to).collect();
        let released: Vec<bool> = self.hosts.iter().map(|h| h.data().has_released()).collect();
        for (reader, leader) in MEMBERS.into_iter().zip(&relayed_to) {
            let begins = self.history.begins_to_relay(reader, *leader);
            let shown = MEMBERS.into_iter().zip(&self.hosts).zip(&released);
            for ((node, host), released) in shown {
                if *leader == Some(node) && (begins || *released) {
                    self.history.showed(host.data().shows(node));
                }
            }
        }
    }

    fn schedule(&mut self, after: Duration, event: Event) {
        self.events.insert((self.now + after, self.planned), event);
        self.planned += 1;
    }

    fn millis(&mut self, range: std::ops::Range<u64>) -> Duration {
        Duration::from_millis(self.rng.random_range(range))
    }

    fn plan_strikes(&mut self) {
        if let Plan::Scripted(script) = self.plan {
            for (after, fault, lasts) in script.faults {
                let apply = Event::Apply(*fault, Duration::from_millis(*lasts));
                self.schedule(Duration::from_millis(*after), apply);
            }
            return;
        }
        let strikes = self.rng.random_range(3..=MAX_STRIKES);
        let timed = strikes - self.rng.random_range(0..=strikes / 2);
        self.ambushes = timed..strikes;
        let mut after = Duration::ZERO;
        for number in 0..timed {
            // Half land inside a lease of the one before: what one fault
            // leaves half done is what the next one can break.
            after += if self.rng.random_bool(0.5) {
                self.millis(1..2_000)
            } else {
                self.millis(2_000..6_000)
            };
            self.schedule(after, Event::Strike(number));
        }
    }

    fn host(&mut self, node: NodeId) -> &mut Host {
        let index = MEMBERS.iter().position(|member| *member == node).unwrap();
        &mut self.hosts[index]
    }

    fn leader(&self) -> Option<NodeId> {
        let mut hosts = self.hosts.iter().zip(MEMBERS);
        hosts.find(|(host, _)| host.leads()).map(|(_, node)| node)
    }

    /// Mostly the leader, whose loss is what failover is about.
    fn victim(&mut self) -> NodeId {
        match self.leader() {
            Some(leader) if self.rng.random_bool(0.6) => leader,
            _ => MEMBERS[self.rng.random_range(0..MEMBERS.len())],
        }
    }

    fn other_than(&mut self, node: NodeId) -> NodeId {
        let others: Vec<NodeId> = MEMBERS.into_iter().filter(|id| *id != node).collect();
        others[self.rng.random_range(0..others.len())]
    }

    fn draw(&mut self) -> Fault {
        let node = self.victim();
        match self.rng.random_range(0..16) {
            0..3 => Fault::Cut {
                node,
                inbound: true,
                outbound: true,
            },
            3 => Fault::Cut {
                node,
                inbound: true,
                outbound: false,
            },
            4 => Fault::Cut {
                node,
                inbound: false,
                outbound: true,
            },
            5 => Fault::CutPair(node, self.other_than(node)),
            6 | 7 => Fault::Crash(node),
            8 => Fault::Suspend(node),
            9 => Fault::Reset(node, self.other_than(node)),
            10 => Fault::Storm,
            // A follower's: its Raft falls behind while its WAL keeps up.
            11 | 12 => Fault::SlowDisk(self.other_than(node)),
            13 => Fault::Bounce(self.other_than(node)),
            _ => Fault::Transfer {
                to: self.other_than(node),
            },
        }
    }

    fn strike(&mut self, number: u64) {
        let fault = self.draw();
        // Around the constants that matter: a heartbeat, a lease, a timeout.
        let lasts = match self.rng.random_range(0..4) {
            _ if matches!(fault, Fault::Bounce(_)) => self.millis(5..100),
            0 => self.millis(50..1_000),
            1 | 2 => self.millis(1_000..4_000),
            _ => self.millis(4_000..14_000),
        };
        let skips = matches!(&self.plan, Plan::Drawn { except } if except.contains(&number));
        if !skips {
            self.apply(fault, lasts);
        }
    }

    fn apply(&mut self, fault: Fault, lasts: Duration) {
        let now = self.now;
        match fault {
            Fault::Cut { .. } | Fault::CutPair(..) => {
                for (from, to) in Self::links(fault) {
                    self.net.cut(from, to);
                }
                self.history.tally(|t| t.cuts += 1);
            }
            Fault::Crash(node) | Fault::Bounce(node) => {
                if !self.host(node).is_up() {
                    return;
                }
                self.host(node).crash(now);
                self.history.tally(|t| t.crashes += 1);
            }
            Fault::Suspend(node) => {
                if !self.host(node).is_running() {
                    return;
                }
                self.host(node).suspend(now);
                self.history.tally(|t| t.pauses += 1);
            }
            Fault::Reset(a, b) => {
                let broken = self.net.reset(a, b);
                self.history.tally(|t| t.resets += broken);
            }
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
                    return;
                };
                leader.transfer(to);
                self.history.tally(|t| t.transfers += 1);
            }
            Fault::HintBits(node) => {
                self.host(node).data().write_hint_bits();
                if let Some(left) = lasts.checked_sub(HINT_BITS_EVERY) {
                    self.schedule(HINT_BITS_EVERY, Event::Apply(fault, left));
                }
                return;
            }
            Fault::Lose(node) => self.host(node).crash(now),
            Fault::Remove(lost) => {
                let Some(leader) = self.hosts.iter().find(|host| host.leads()) else {
                    return;
                };
                leader.remove(lost);
                let others = MEMBERS.iter().zip(&self.hosts);
                let others = others.filter(|(node, _)| **node != lost);
                let kept = others.flat_map(|(_, host)| host.data().writes());
                self.history.let_go_of_all_but(&kept.collect());
            }
            Fault::LoseWal(node) => {
                let others = MEMBERS.iter().zip(&self.hosts);
                let others = others.filter(|(other, _)| **other != node);
                let held = others.map(|(_, host)| BTreeSet::from_iter(host.data().writes()));
                let both = held.reduce(|one, other| &one & &other).unwrap_or_default();
                self.host(node).data().lose_wal_from_the_last(&both);
            }
        }
        self.history
            .fault(now, format_args!("{fault:?} for {lasts:?}"));
        self.schedule(lasts, Event::End(fault));
    }

    fn end(&mut self, fault: Fault) {
        let now = self.now;
        match fault {
            Fault::Cut { .. } | Fault::CutPair(..) => {
                let held: usize = Self::links(fault)
                    .into_iter()
                    .map(|(from, to)| self.net.heal(from, to, now))
                    .sum();
                self.history.tally(|t| t.held_segments += held);
            }
            Fault::Crash(node) | Fault::Bounce(node) => {
                if self.host(node).is_up() {
                    return;
                }
                self.host(node).boot(now);
            }
            Fault::Suspend(node) => self.host(node).resume(now),
            Fault::Storm => self.net.set_weather(Weather::CALM),
            Fault::SlowDisk(node) => self.host(node).set_slowest_fsync(Host::ORDINARY_FSYNC),
            Fault::Reset(..)
            | Fault::Transfer { .. }
            | Fault::HintBits(_)
            | Fault::Lose(_)
            | Fault::Remove(_)
            | Fault::LoseWal(_) => return,
        }
        self.history.fault(now, format_args!("{fault:?} ends"));
    }

    fn links(fault: Fault) -> Vec<(NodeId, NodeId)> {
        match fault {
            Fault::Cut {
                node,
                inbound,
                outbound,
            } => MEMBERS
                .into_iter()
                .filter(|other| *other != node)
                .flat_map(|other| [(outbound, (node, other)), (inbound, (other, node))])
                .filter_map(|(cut, link)| cut.then_some(link))
                .collect(),
            Fault::CutPair(a, b) => vec![(a, b), (b, a)],
            _ => Vec::new(),
        }
    }
}
