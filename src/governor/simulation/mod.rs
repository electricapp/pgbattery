//! Deterministic simulation of a three-node cluster.
//!
//! Each host runs the production governor, reconciler, lease fence and RPC
//! framing on a runtime of its own with a paused clock. The network,
//! the disk under the Raft store and `PostgreSQL` are models, and one seed
//! decides everything they do: every delay, every fault and when it lands.
//!
//! Hosts run one at a time, a step each. No message arrives sooner than a step
//! is long, so none can be late for a host that has already run.
//!
//! Every step is held to the contracts of `docs/CONTRACTS.md`: L1 (one node
//! with a valid lease over a writable primary), L2 (a lapsed lease closes
//! writes), L3 (a primary that opens holds every acknowledged write), L4 (its
//! sync standbys hold all it shows), R2 (a standby holds what is acknowledged
//! under sync), and at the end W1, W2, V1 and V2.
//!
//! What a run reads from its environment:
//!
//! - `PGBATTERY_SIM_SEED`: the first seed, 0 by default.
//! - `PGBATTERY_SIM_RUNS`: how many seeds. A single one prints its history.
//! - `PGBATTERY_SIM_SKIP`: faults of a single seed to leave out, by number.
//!   A failure prints the ones its violation does without.
//! - `PGBATTERY_SIM_ARCHIVING`: 1 for servers that archive their WAL.
//!
//! ```text
//! PGBATTERY_SIM_SEED=7 PGBATTERY_SIM_RUNS=1 cargo test --lib simulation::no_seed -- --nocapture
//! ```

mod history;
mod host;
mod net;
mod postgres;
mod runtime;
mod schedule;
mod wal;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub use runtime::SeededRuntime as RaftRuntime;

use history::Tally;
use schedule::{Fault, MAX_STRIKES, Plan, Script, Timings, World};

/// How far every host runs before the next one does.
const STEP: Duration = net::Net::MIN_LATENCY;

/// A bug put in on purpose, at the seam nearest the code that prevents it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sabotage {
    /// A leader renews its lease without hearing from a quorum.
    LeaseIgnoresQuorum,
    /// A leader opens over whatever WAL it holds.
    OpensWithoutAsking,
    /// The fence reports writes closed and leaves them open.
    FenceClosesNothing,
    /// `PostgreSQL` acknowledges a commit before any standby has it.
    CommitWaitsForNobody,
    /// The sync list is reported set and never is.
    SyncListNeverLands,
    /// The sync list is set, and commits are taken to wait for it.
    ListTakenForItsEffect,
    /// Every sync standby is taken to hold what its primary shows.
    StandbysTakenAsLevel,
    /// A leader forgets how long it told a follower that its lease holds, and
    /// one that boots does not reckon with it.
    PromisesForgotten,
    /// A standby follows under its sync name without showing that its WAL is
    /// on the leader's history: from every start, and on a re-point if it is
    /// behind the leader's position.
    FollowsUnshown,
    /// A voter says where its WAL ends, and still confirms an older leader's
    /// commits.
    SettlesWhileStreaming,
    /// A rewind is judged by the distance to the fork, empty segments and all.
    PaddingTakenForWal,
    /// A voter that gave up its directory answers from what it has by now.
    ForgetsWhatItGaveUp,
    /// What a live voter has goes with the lost node an operator lets go of.
    LiveNodeTakenForLost,
    /// A crashed primary that recovers in place does not put on record where its
    /// WAL ended, and claims what it wrote since.
    RecoversUnsaid,
}

/// The leader returns to sync, and dies before its standby has heard.
///
/// Both standbys lose their streams, so the leader commits async. Node 3
/// streams again first and is the sync standby, but its Raft store is slow:
/// the leader commits sync with node 2, acknowledges writes only node 3 has,
/// and is gone. Node 3 has yet to hear that sync is back.
const SYNC_RESTORED_UNKNOWN_TO_ITS_STANDBY: Script = Script {
    timings: Timings {
        election_ms: 1_000,
        heartbeat_ms: 250,
        disconnect_ms: 2_000,
    },
    faults: &[
        (100, Fault::Reset(1, 3), 1),
        (2_500, Fault::Reset(1, 2), 1),
        (5_000, Fault::SlowDisk(3), 8_000),
        (5_400, Fault::Crash(1), 12_000),
    ],
    then_loses_leader: false,
    archiving: false,
};

/// Under async the leader dies with writes nobody else has, and is back just
/// as its successor is lost. It holds the most WAL and the shorter Raft log, so
/// the other survivor wins, brings its log up and hands it the leadership.
const OLD_PRIMARY_RETURNS_AS_ITS_SUCCESSOR_GOES: Script = Script {
    timings: Timings {
        election_ms: 1_000,
        heartbeat_ms: 250,
        disconnect_ms: 2_000,
    },
    faults: &[
        (100, Fault::Reset(1, 2), 1),
        (100, Fault::Reset(1, 3), 1),
        (4_000, Fault::Crash(1), 4_700),
    ],
    then_loses_leader: true,
    archiving: false,
};

/// The leader gives up on returning to sync, and the return commits.
///
/// Node 1 is away as node 3 is promoted and opens under async. Node 2 streams
/// from it, so it proposes sync, and node 2 dies before that commits. The
/// proposal misses its deadline and stays in the log. Once node 1 is back there
/// is a quorum and no standby, and async is still what was applied last. Every
/// disk is slow, so the old proposal commits some time after the quorum returns.
const AN_ABANDONED_RETURN_TO_SYNC_COMMITS: Script = Script {
    timings: Timings {
        election_ms: 1_000,
        heartbeat_ms: 250,
        disconnect_ms: 2_000,
    },
    faults: &[
        (
            390,
            Fault::Cut {
                node: 1,
                inbound: true,
                outbound: true,
            },
            11_485,
        ),
        (510, Fault::Crash(1), 600),
        (2_590, Fault::SlowDisk(3), 12_890),
        (2_590, Fault::SlowDisk(2), 5_600),
        (8_280, Fault::Crash(2), 9_440),
        (11_000, Fault::SlowDisk(1), 6_000),
    ],
    then_loses_leader: false,
    archiving: false,
};

/// Leadership moves from node 1 to node 2, which node 3 votes for and is then
/// cut off from. Still attached to node 1, it takes what that writes after the
/// fork: a query sets hint bits there. Node 1 follows node 2, and its stream
/// breaks. `PostgreSQL` opens it again only 5 s later, so commits wait on node
/// 2, which writes on past node 3's position unasked. Then node 3 finds its new
/// leader, and that one dies before anybody has what it told its clients.
const PAST_THE_FORK: Script = Script {
    timings: Timings {
        election_ms: 1_000,
        heartbeat_ms: 250,
        disconnect_ms: 60_000,
    },
    faults: &[
        (7_150, Fault::Transfer { to: 2 }, 1),
        (8_010, Fault::CutPair(2, 3), 6_090),
        (10_250, Fault::HintBits(1), 350),
        (13_500, Fault::Reset(1, 2), 1),
        (13_520, Fault::HintBits(2), 500),
        (16_000, Fault::Crash(2), 20_000),
    ],
    then_loses_leader: false,
    archiving: false,
};

/// Under async, node 1 is deposed and stays cut off for two minutes and a half.
/// It archives, so it switches segments every minute, and comes back two of
/// them past the fork.
const CUT_OFF_WHILE_IT_ARCHIVES: Script = Script {
    timings: Timings {
        election_ms: 1_000,
        heartbeat_ms: 250,
        disconnect_ms: 2_000,
    },
    faults: &[
        (100, Fault::Reset(1, 2), 1),
        (100, Fault::Reset(1, 3), 1),
        (
            4_000,
            Fault::Cut {
                node: 1,
                inbound: true,
                outbound: true,
            },
            150_000,
        ),
    ],
    then_loses_leader: false,
    archiving: true,
};

/// Node 3 is cut off, so only 1 and 2 have the last writes. Leadership moves to
/// 2, and node 1 dies while it rewinds onto that, and 2 with it. Node 1 had
/// those writes, and has them no more when it meets node 3 again.
const LOSES_ITS_SOURCE_IN_A_REWIND: Script = Script {
    timings: Timings {
        election_ms: 1_000,
        heartbeat_ms: 250,
        disconnect_ms: 60_000,
    },
    faults: &[
        (2_000, Fault::Reset(1, 3), 1),
        (
            2_000,
            Fault::Cut {
                node: 3,
                inbound: true,
                outbound: true,
            },
            8_000,
        ),
        (4_150, Fault::Transfer { to: 2 }, 1),
        (8_000, Fault::Crash(1), 1_000),
        (8_000, Fault::Crash(2), 25_000),
    ],
    then_loses_leader: false,
    archiving: false,
};

const CUT_OFF_NODE_3: Fault = Fault::Cut {
    node: 3,
    inbound: true,
    outbound: true,
};

/// The same, but node 2 is lost for good, and an operator lets go of it.
const LOST_WITH_WHAT_A_REWIND_GAVE_UP: Script = Script {
    faults: &[
        (2_000, Fault::Reset(1, 3), 1),
        (2_000, CUT_OFF_NODE_3, 8_000),
        (4_150, Fault::Transfer { to: 2 }, 1),
        (8_000, Fault::Crash(1), 1_000),
        (8_000, Fault::Lose(2), 1),
        (20_000, Fault::Remove(2), 1),
    ],
    ..LOSES_ITS_SOURCE_IN_A_REWIND
};

/// The leader, which is node 3, dies as it opens. The operator asks again: the
/// removal may not have been made.
const DIES_AS_IT_LETS_GO: Script = Script {
    faults: &[
        (2_000, Fault::Reset(1, 3), 1),
        (2_000, CUT_OFF_NODE_3, 8_000),
        (4_150, Fault::Transfer { to: 2 }, 1),
        (8_000, Fault::Crash(1), 1_000),
        (8_000, Fault::Lose(2), 1),
        (20_000, Fault::Remove(2), 1),
        (20_450, Fault::Crash(3), 1_000),
        (35_000, Fault::Remove(2), 1),
    ],
    ..LOSES_ITS_SOURCE_IN_A_REWIND
};

/// Node 3 is cut off, so only 1 and 2 have the last writes. Node 1 is lost, and
/// an operator lets go of it: as soon as there is a leader, and again.
const LOST_WITH_ITS_STANDBY_ALIVE: Script = Script {
    faults: &[
        (2_000, Fault::Reset(1, 3), 1),
        (2_000, CUT_OFF_NODE_3, 8_000),
        (5_000, Fault::Lose(1), 1),
        (11_500, Fault::Remove(1), 1),
        (25_000, Fault::Remove(1), 1),
    ],
    ..LOSES_ITS_SOURCE_IN_A_REWIND
};

/// The leader dies while a short cut holds back its last commits, and its node
/// is back at once: the network is well again and has yet to deliver them, and
/// the followers still relay to it on its promise.
const BACK_WITHIN_ITS_PROMISE: Script = Script {
    timings: Timings {
        election_ms: 1_000,
        heartbeat_ms: 250,
        disconnect_ms: 60_000,
    },
    faults: &[
        (
            8_000,
            Fault::Cut {
                node: 1,
                inbound: true,
                outbound: true,
            },
            200,
        ),
        (8_100, Fault::Crash(1), 5),
    ],
    then_loses_leader: false,
    archiving: false,
};

/// Every node loses power, and node 1 its last commits with it, which both
/// others have. Node 2 is the only one of those that is back soon.
const LOSES_THE_END_OF_ITS_WAL: Script = Script {
    faults: &[
        (8_000, Fault::Crash(1), 1_000),
        (8_000, Fault::Crash(2), 1_000),
        (8_000, Fault::Crash(3), 20_000),
        (8_001, Fault::LoseWal(1), 1),
    ],
    ..LOSES_ITS_SOURCE_IN_A_REWIND
};

/// What one seed came to.
struct Verdict {
    seed: u64,
    violation: Option<String>,
    history: String,
    summary: String,
    tally: Tally,
}

impl Verdict {
    /// Whether the first contract broken was `contract`; any, for "".
    fn breaks(&self, contract: &str) -> bool {
        let violation = self.violation.as_deref();
        violation.is_some_and(|violation| violation.contains(contract))
    }
}

/// A drawn schedule, without the faults in `skipped`.
fn run(seed: u64, skipped: &BTreeSet<u64>, sabotage: Option<Sabotage>) -> Verdict {
    let except = skipped.clone();
    verdict(seed, World::new(seed, Plan::Drawn { except }, sabotage))
}

fn verdict(seed: u64, world: World) -> Verdict {
    let history = world.run();
    Verdict {
        seed,
        violation: history.violation(),
        history: history.text(),
        summary: history.summary(),
        tally: history.counts(),
    }
}

/// Leave out every fault without which `failed` still breaks its contract.
fn minimise(failed: &Verdict) -> (BTreeSet<u64>, Verdict) {
    let contract = |verdict: &Verdict| {
        let violation = verdict.violation.as_deref()?;
        violation
            .split_once(':')
            .map(|(contract, _)| contract.to_string())
    };
    let mut skipped = BTreeSet::new();
    let mut shortest = run(failed.seed, &skipped, None);
    for number in 0..MAX_STRIKES {
        skipped.insert(number);
        let without = run(failed.seed, &skipped, None);
        if contract(&without) == contract(failed) {
            shortest = without;
        } else {
            skipped.remove(&number);
        }
    }
    (skipped, shortest)
}

fn replay_command(seed: u64, skipped: &BTreeSet<u64>) -> String {
    let mut variables = vec![format!("PGBATTERY_SIM_SEED={seed} PGBATTERY_SIM_RUNS=1")];
    if !skipped.is_empty() {
        let skipped: Vec<String> = skipped.iter().map(ToString::to_string).collect();
        variables.push(format!("PGBATTERY_SIM_SKIP={}", skipped.join(",")));
    }
    if archiving() {
        variables.push("PGBATTERY_SIM_ARCHIVING=1".to_string());
    }
    let variables = variables.join(" ");
    format!("{variables} cargo test --lib simulation::no_seed -- --nocapture")
}

fn archiving() -> bool {
    from_env("PGBATTERY_SIM_ARCHIVING", 0) == 1
}

fn from_env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name}={value} is not a number"))
    })
}

fn skipped_from_env() -> BTreeSet<u64> {
    let listed = std::env::var("PGBATTERY_SIM_SKIP").unwrap_or_default();
    let numbers = listed.split(',').filter(|number| !number.is_empty());
    numbers.map(|number| number.parse().unwrap()).collect()
}

/// Run `runs` seeds from `first` on every core, stopping at the first that
/// breaks `contract`. Returns the verdicts in seed order.
fn sweep(first: u64, runs: u64, contract: &str, sabotage: Option<Sabotage>) -> Vec<Verdict> {
    let next = AtomicU64::new(first);
    let stop = AtomicU64::new(first + runs);
    let workers = std::thread::available_parallelism().map_or(1, usize::from);
    let mut verdicts: Vec<Verdict> = std::thread::scope(|scope| {
        let worker = || {
            let mut verdicts = Vec::new();
            loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= stop.load(Ordering::Relaxed) {
                    return verdicts;
                }
                let verdict = run(seed, &BTreeSet::new(), sabotage);
                if verdict.breaks(contract) {
                    // Lower seeds still run, so the lowest failure is found.
                    stop.fetch_min(seed, Ordering::Relaxed);
                }
                verdicts.push(verdict);
            }
        };
        #[allow(
            clippy::needless_collect,
            reason = "every worker starts before the first is waited for"
        )]
        let handles: Vec<_> = (0..workers).map(|_| scope.spawn(worker)).collect();
        handles
            .into_iter()
            .flat_map(|handle| handle.join().unwrap())
            .collect()
    });
    verdicts.sort_by_key(|verdict| verdict.seed);
    verdicts
}

/// The lowest seed under which `sabotage` breaks `contract`.
fn first_caught(runs: u64, contract: &str, sabotage: Sabotage) -> Option<Verdict> {
    let mut verdicts = sweep(0, runs, contract, Some(sabotage)).into_iter();
    verdicts.find(|verdict| verdict.breaks(contract))
}

#[test]
fn no_seed_breaks_a_contract() {
    let first = from_env("PGBATTERY_SIM_SEED", 0);
    let runs = from_env("PGBATTERY_SIM_RUNS", 60);
    if runs == 1 {
        let skipped = skipped_from_env();
        let verdict = run(first, &skipped, None);
        println!("{}", verdict.history);
        assert_eq!(verdict.violation, None, "seed {first} without {skipped:?}");
        return;
    }
    let began = Instant::now();
    let verdicts = sweep(first, runs, "", None);
    let took = began.elapsed();
    if let Some(failed) = verdicts.iter().find(|verdict| verdict.violation.is_some()) {
        let (skipped, shortest) = minimise(failed);
        panic!(
            "seed {}: {}\n\n{}\nreplay with:\n  {}\nor, as shown, without the faults it does not \
             need:\n  {}",
            failed.seed,
            failed.violation.as_deref().unwrap_or_default(),
            shortest.summary,
            replay_command(failed.seed, &BTreeSet::new()),
            replay_command(failed.seed, &skipped),
        );
    }
    let per_minute = f64::from(u32::try_from(runs).unwrap()) * 60.0 / took.as_secs_f64();
    println!("{runs} schedules from seed {first} in {took:.1?}, {per_minute:.0} a minute");
    if runs >= 60 {
        assert_faults_bit(&verdicts);
    }
}

/// A sweep whose faults never landed proves nothing.
fn assert_faults_bit(verdicts: &[Verdict]) {
    let total = |count: fn(&Tally) -> usize| -> usize {
        verdicts.iter().map(|verdict| count(&verdict.tally)).sum()
    };
    let effects = [
        ("failovers", total(|t| t.promotions)),
        ("rewinds", total(|t| t.rewinds)),
        ("crashes", total(|t| t.crashes)),
        ("suspensions", total(|t| t.pauses)),
        ("cuts", total(|t| t.cuts)),
        ("segments held by a cut", total(|t| t.held_segments)),
        ("broken connections", total(|t| t.resets)),
        ("transfers", total(|t| t.transfers)),
        ("lapsed leases fenced", total(|t| t.fences)),
        ("writes acknowledged under sync", total(|t| t.acked)),
        ("writes acknowledged under async", total(|t| t.acked_async)),
        ("nodes lost for good", total(|t| t.losses)),
        ("recoveries in place", total(|t| t.recovered_in_place)),
    ];
    println!("{effects:?}");
    let lost = total(|t| t.lost_async);
    println!("{lost} async writes lost");
    for (effect, count) in effects {
        assert!(count > 0, "no seed produced any {effect}");
    }
}

/// The property every replay rests on: a seed run alone goes as it went in a
/// sweep, among other seeds on other threads.
#[test]
fn one_seed_is_one_history() {
    let swept = sweep(0, 12, "", None);
    for verdict in &swept {
        let (once, again) = (
            &verdict.history,
            run(verdict.seed, &BTreeSet::new(), None).history,
        );
        let parting = once.lines().zip(again.lines()).find(|(a, b)| a != b);
        assert_eq!(parting, None, "seed {} ran two ways", verdict.seed);
        assert_eq!(*once, again, "seed {} ran longer once", verdict.seed);
    }
    assert_ne!(swept[0].history, swept[1].history);
}

/// Every oracle can fail: each bug breaks the contract that forbids it.
#[test]
fn every_sabotage_is_caught() {
    for (sabotage, contract) in [
        (Sabotage::LeaseIgnoresQuorum, "L1"),
        (Sabotage::FenceClosesNothing, "L2"),
        (Sabotage::OpensWithoutAsking, "L3"),
        (Sabotage::SettlesWhileStreaming, "L3"),
        (Sabotage::CommitWaitsForNobody, "R2"),
        (Sabotage::SyncListNeverLands, "V1"),
        (Sabotage::StandbysTakenAsLevel, "L4"),
        (Sabotage::PromisesForgotten, "L4"),
    ] {
        let Some(caught) = first_caught(200, contract, sabotage) else {
            panic!("200 seeds of {sabotage:?} did not break {contract}");
        };
        let violation = caught.violation.unwrap_or_default();
        println!("{sabotage:?}: seed {}, {violation}", caught.seed);
    }
}

/// The log says sync again only once commits wait for the list, which is later
/// than the list is in place.
#[test]
fn a_write_acknowledged_as_sync_returns_survives_the_leader() {
    let run = |seed, sabotage| {
        let plan = Plan::Scripted(&SYNC_RESTORED_UNKNOWN_TO_ITS_STANDBY);
        verdict(seed, World::new(seed, plan, sabotage))
    };
    let taken = (0..20).map(|seed| run(seed, Some(Sabotage::ListTakenForItsEffect)));
    let alone = taken.filter(|verdict| verdict.breaks("R2")).count();
    println!("ListTakenForItsEffect: {alone} of 20 seeds");
    assert!(alone > 0, "no checkpointer was busy as sync returned");
    for seed in 0..20 {
        let verdict = run(seed, None);
        assert_eq!(verdict.violation, None, "seed {seed}\n{}", verdict.history);
    }
}

#[test]
fn a_leader_that_fell_back_to_async_is_not_overtaken_by_its_return_to_sync() {
    for seed in 0..25 {
        let plan = Plan::Scripted(&AN_ABANDONED_RETURN_TO_SYNC_COMMITS);
        let verdict = verdict(seed, World::new(seed, plan, None));
        assert_eq!(verdict.violation, None, "seed {seed}\n{}", verdict.history);
    }
}

/// `PostgreSQL` takes a standby past the fork for one that has every commit up
/// to its position, so pgbattery must not show it one by the sync name.
#[test]
fn a_standby_past_the_fork_confirms_nothing() {
    let run = |seed, sabotage| {
        let plan = Plan::Scripted(&PAST_THE_FORK);
        verdict(seed, World::new(seed, plan, sabotage))
    };
    let told = (0..20).map(|seed| run(seed, Some(Sabotage::FollowsUnshown)));
    let told: Vec<Verdict> = told.filter(|verdict| verdict.breaks("R2")).collect();
    let Some(caught) = told.first() else {
        panic!("the schedule gets nobody past the fork");
    };
    println!(
        "FollowsUnshown: {} of 20 seeds, the first {}, {:?}",
        told.len(),
        caught.seed,
        caught.violation
    );
    for seed in 0..20 {
        let verdict = run(seed, None);
        assert_eq!(verdict.violation, None, "seed {seed}\n{}", verdict.history);
    }
}

/// Two of three run, and what the third has nobody else does by now. They wait
/// for it rather than serve without.
#[test]
fn what_a_node_gave_up_still_counts() {
    let run = |seed, sabotage| {
        let plan = Plan::Scripted(&LOSES_ITS_SOURCE_IN_A_REWIND);
        verdict(seed, World::new(seed, plan, sabotage))
    };
    let forgets = (0..20).map(|seed| run(seed, Some(Sabotage::ForgetsWhatItGaveUp)));
    let lost: Vec<Verdict> = forgets.filter(|verdict| verdict.breaks("L3")).collect();
    let Some(caught) = lost.first() else {
        panic!("node 1 never dies in its rewind\n{}", run(0, None).history);
    };
    println!(
        "ForgetsWhatItGaveUp: {} of 20 seeds, the first {}, {:?}",
        lost.len(),
        caught.seed,
        caught.violation
    );
    for seed in 0..20 {
        let verdict = run(seed, None);
        assert_eq!(verdict.violation, None, "seed {seed}\n{}", verdict.history);
    }
}

/// Its own records are where the lost ones were, and may reach further.
#[test]
fn a_primary_that_recovers_in_place_claims_no_more_than_it_recovered() {
    let run = |seed, sabotage| {
        let plan = Plan::Scripted(&LOSES_THE_END_OF_ITS_WAL);
        verdict(seed, World::new(seed, plan, sabotage))
    };
    let unsaid = (0..40).map(|seed| run(seed, Some(Sabotage::RecoversUnsaid)));
    let lost: Vec<Verdict> = unsaid.filter(|verdict| verdict.breaks("L3")).collect();
    let Some(caught) = lost.first() else {
        panic!("node 1 never claims more\n{}", run(0, None).history);
    };
    println!(
        "RecoversUnsaid: {} of 40 seeds, the first {}, {:?}",
        lost.len(),
        caught.seed,
        caught.violation
    );
    for seed in 0..40 {
        let verdict = run(seed, None);
        assert_eq!(verdict.violation, None, "seed {seed}\n{}", verdict.history);
    }
}

/// The cluster opens with what the others have, and all of that.
#[test]
fn an_operator_lets_go_of_what_only_the_lost_node_has() {
    let run = |script, seed, sabotage| {
        let plan = Plan::Scripted(script);
        verdict(seed, World::new(seed, plan, sabotage))
    };
    let mut let_go = 0;
    for seed in 0..20 {
        let gave_up = run(&LOST_WITH_WHAT_A_REWIND_GAVE_UP, seed, None);
        let_go += gave_up.tally.let_go;
        let alive = run(&LOST_WITH_ITS_STANDBY_ALIVE, seed, None);
        let dies = run(&DIES_AS_IT_LETS_GO, seed, None);
        for verdict in [gave_up, alive, dies] {
            assert_eq!(verdict.violation, None, "seed {seed}\n{}", verdict.history);
        }
    }
    assert!(let_go > 0, "node 2 took nothing along");

    let sabotage = Some(Sabotage::LiveNodeTakenForLost);
    let dropped = (0..20).map(|seed| run(&LOST_WITH_ITS_STANDBY_ALIVE, seed, sabotage));
    let dropped: Vec<Verdict> = dropped.filter(|verdict| verdict.breaks("L3")).collect();
    let Some(caught) = dropped.first() else {
        panic!("node 3 never leads");
    };
    println!(
        "{let_go} writes let go of. LiveNodeTakenForLost: {} of 20 seeds, the first {}, {:?}",
        dropped.len(),
        caught.seed,
        caught.violation
    );
}

#[test]
fn a_node_is_not_kept_out_over_the_segments_it_left_empty() {
    let run = |seed, sabotage| {
        let plan = Plan::Scripted(&CUT_OFF_WHILE_IT_ARCHIVES);
        verdict(seed, World::new(seed, plan, sabotage))
    };
    for seed in 0..2 {
        let kept_out = run(seed, Some(Sabotage::PaddingTakenForWal));
        assert!(
            kept_out.breaks("V2"),
            "seed {seed}: {:?}",
            kept_out.violation
        );
        let verdict = run(seed, None);
        assert_eq!(verdict.violation, None, "seed {seed}\n{}", verdict.history);
    }
}

/// A server that starts shows every commit in its WAL, also those its last
/// clients still waited on.
#[test]
fn a_leader_back_at_once_shows_no_reader_what_only_it_has() {
    let run = |seed, sabotage| {
        let plan = Plan::Scripted(&BACK_WITHIN_ITS_PROMISE);
        verdict(seed, World::new(seed, plan, sabotage))
    };
    let forgets = (0..20).map(|seed| run(seed, Some(Sabotage::PromisesForgotten)));
    let read = forgets.filter(|verdict| verdict.breaks("L4")).count();
    println!("PromisesForgotten: {read} of 20 seeds");
    assert!(read > 0, "no follower still relayed to the leader");
    for seed in 0..20 {
        let verdict = run(seed, None);
        assert_eq!(verdict.violation, None, "seed {seed}\n{}", verdict.history);
    }
}

/// Two survivors serve whatever each holds that the other lacks.
#[test]
fn the_most_wal_and_the_longest_log_need_not_be_on_one_node() {
    for seed in 0..20 {
        let plan = Plan::Scripted(&OLD_PRIMARY_RETURNS_AS_ITS_SUCCESSOR_GOES);
        let verdict = verdict(seed, World::new(seed, plan, None));
        assert_eq!(verdict.violation, None, "seed {seed}\n{}", verdict.history);
        assert_eq!(verdict.tally.losses, 1, "seed {seed}\n{}", verdict.history);
    }
}
