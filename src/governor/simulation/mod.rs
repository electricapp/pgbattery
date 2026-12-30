//! Deterministic simulation of a cluster.
//!
//! Each host runs the production governor, reconciler, lease fence, Raft store
//! and RPC framing on a runtime of its own with a paused clock. The network,
//! the drive under the Raft store and `PostgreSQL` are models, and one seed
//! decides everything they do: every delay, which kinds of fault there are,
//! and when each lands.
//!
//! Hosts run one at a time, a step each. No message arrives sooner than a step
//! is long, so none can be late for a host that has already run.
//!
//! Every step is held to the contracts of `docs/CONTRACTS.md`: L1 (one node
//! with a valid lease over a writable primary), L2 (a lapsed lease closes
//! writes), L3 (a primary that opens holds every acknowledged write), L4 (its
//! sync standbys hold all it shows), R2 (a standby holds what is acknowledged
//! under sync) and R3 (a Raft store opens with what it acknowledged, or not at
//! all). When the faults stop, a quorum is healed and has to serve within its
//! timers, whatever is left of the rest (V1). Then all of it is (V2), but for a
//! node whose Raft store is bad for good, and everything its clients did and saw
//! is judged: T1, strict serializability, with a last read of every row, T2, what
//! standbys showed, and W1.
//!
//! What to run, from the environment:
//!
//! - `PGBATTERY_SIM_SEED=7`: that seed alone, printing its history. With one
//!   of the next two, the first of a sweep.
//! - `PGBATTERY_SIM_RUNS=5000`: this many seeds.
//! - `PGBATTERY_SIM_MINUTES=50`: seeds for as long as that, from a random one
//!   unless one is given.
//! - `PGBATTERY_SIM_SCHEDULE='{...}'`: this schedule under one seed's delays,
//!   instead of what the seed draws. A failure prints the smallest it found.
//! - `PGBATTERY_SIM_FAULTS=crash,cut`: only these kinds of fault, by their
//!   names in `faults.rs`.
//! - `PGBATTERY_SIM_CORES=4`: how many runs at once. All cores by default.
//!
//! ```text
//! PGBATTERY_SIM_SEED=7 cargo test --lib simulation::no_seed -- --nocapture
//! ```
//!
//! To extend it: a kind of fault goes into `faults.rs`, a situation a sweep has
//! to reach into `coverage.rs`, a setting a seed draws into `swarm.rs`, and a
//! failure that was found into `corpus/`.

mod boundary;
mod clients;
mod corpus;
mod coverage;
mod drive;
mod faults;
mod history;
mod host;
mod judgement;
mod net;
mod pg_disk;
mod postgres;
mod raft_disk;
mod raft_store;
mod runtime;
mod schedule;
mod serializability;
mod shrink;
mod storage_faults;
mod store_trials;
mod swarm;
mod sweep;
mod transcript;
mod truth;
mod wal;

use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;
use std::str::FromStr;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

pub use runtime::SeededRuntime as RaftRuntime;

use corpus::Kept;
use faults::{Fault, KINDS};
use schedule::Plan;
use swarm::{Schedule, Timings};
use sweep::{Sweep, Verdict, search, sweep};

/// How far every host runs before the next one does.
const STEP: Duration = net::Net::MIN_LATENCY;

/// A bug put in on purpose, at the seam nearest the code that prevents it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Sabotage {
    /// A leader renews its lease without hearing from a quorum.
    LeaseIgnoresQuorum,
    /// A new leader's hold-down runs from when its term began for it, before the
    /// votes were in.
    HoldDownFromTheCampaign,
    /// The hold-down keeps writes from opening, and gives a lease to a leader
    /// whose primary was never closed.
    HoldDownSparesTheOpen,
    /// A leader opens over whatever WAL it holds.
    OpensWithoutAsking,
    /// The fence reports writes closed and leaves them open.
    FenceClosesNothing,
    /// `PostgreSQL` acknowledges a commit before any standby has it.
    CommitWaitsForNobody,
    /// The sync list is reported set and never is.
    SyncListNeverLands,
    /// The sync list asks for every standby it names, not for one.
    CommitWaitsForEverybody,
    /// The primary never gives up on a standby that has gone quiet.
    SilentStandbyIsKept,
    /// A standby that has lost its primary never says where its WAL ends.
    OrphansDoNotSettle,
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
    /// A primary counts a standby by a name that does not say for which timeline
    /// it was placed.
    OneNameForAllTimelines,
    /// A voter says where its WAL ends, and still confirms an older leader's
    /// commits.
    SettlesWhileStreaming,
    /// A rewind is judged by the distance to the fork, empty segments and all.
    PaddingTakenForWal,
    /// A voter that gave up its directory answers from what it has by now.
    ForgetsWhatItGaveUp,
    /// A voter whose server holds less than it gave up says that it may hold all
    /// of it.
    ShortServerUnheard,
    /// What a live voter has goes with the lost node an operator lets go of.
    LiveNodeTakenForLost,
    /// A node past its leader's history gives its directory up to be rewound,
    /// whoever else has what is in there.
    RewindsInPlace,
    /// A clone goes on to the end though its source leads no longer, and the next
    /// leader waits for the node that is busy with it.
    ClonesADeposedLeader,
    /// A crashed primary that recovers in place does not put on record where its
    /// WAL ended, and claims what it wrote since.
    RecoversUnsaid,
    /// A lease that comes back vouches at once for all its primary shows.
    ReturnedLeaseServes,
    /// The gateway sends sessions to whoever its node last saw lead: stale
    /// reads.
    RouteIsNeverChecked,
    /// An update overwrites what was committed since its snapshot: lost
    /// updates.
    LastUpdaterWins,
    /// SERIALIZABLE forgets what a transaction read: write skew.
    ReadsTakeNoLocks,
    /// A standby replays a part of a transaction.
    ReplayTearsTransactions,
    /// The Raft store answers for a write it has not synced.
    AnswersBeforeSync,
    /// A voter that restarts before it hears of whom it elected votes in that
    /// term again.
    VotesAgain,
    /// `PostgreSQL` recovers from a lost backend in place, and its node leads
    /// on without the WAL that recovery did not reach.
    RecoversInPlace,
    /// `PostgreSQL` has no page checksums.
    PagesUnchecked,
    /// Nobody asks a server whether it has met a damaged page.
    DamageIsKept,
    /// A standby replays nothing for as long as a query is in the way.
    QueriesHoldReplay,
    /// A leader without standbys hands over to nobody but a standby of its own.
    OnlyStandbysTakeOver,
    /// A leader whose disk takes no writes leads on.
    HungDiskIsKept,
    /// The fence ends with the shutdown signal, before the server it fences.
    FenceEndsFirst,
    /// A node that exits kills no server that it could not stop.
    ServerOutlivesItsNode,
}

/// Those that drawn schedules catch. A kept failure names each of the others.
const SABOTAGES: [(Sabotage, &str); 21] = [
    (Sabotage::LeaseIgnoresQuorum, "L1"),
    (Sabotage::FenceClosesNothing, "L2"),
    (Sabotage::FenceEndsFirst, "L2"),
    (Sabotage::OpensWithoutAsking, "L3"),
    (Sabotage::SettlesWhileStreaming, "L3"),
    (Sabotage::RewindsInPlace, "W1"),
    (Sabotage::CommitWaitsForNobody, "R2"),
    (Sabotage::SyncListNeverLands, "V1"),
    (Sabotage::StandbysTakenAsLevel, "L4"),
    (Sabotage::PromisesForgotten, "L4"),
    (Sabotage::ReturnedLeaseServes, "L4"),
    (Sabotage::RouteIsNeverChecked, "T1"),
    (Sabotage::LastUpdaterWins, "T1"),
    (Sabotage::ReadsTakeNoLocks, "T1"),
    (Sabotage::ReplayTearsTransactions, "T2"),
    (Sabotage::AnswersBeforeSync, "R3"),
    (Sabotage::RecoversInPlace, "L3"),
    (Sabotage::PagesUnchecked, "T1"),
    // These three heal with the last fault: only a quorum left alone shows them.
    (Sabotage::CommitWaitsForEverybody, "V1"),
    (Sabotage::SilentStandbyIsKept, "V1"),
    (Sabotage::OrphansDoNotSettle, "V1"),
];

/// A sweep this long has been in every situation it claims to test.
const RUNS_THAT_REACH_ALL: u64 = 5_000;

fn from_env<T: FromStr>(name: &str) -> Option<T> {
    let value = std::env::var(name).ok()?;
    let parsed = value.parse();
    Some(parsed.unwrap_or_else(|_| panic!("{name}={value} does not read")))
}

/// The kinds of fault asked for by name.
fn switched_on() -> Option<Vec<String>> {
    let names: String = from_env("PGBATTERY_SIM_FAULTS")?;
    let names: Vec<String> = names.split(',').map(ToString::to_string).collect();
    for name in &names {
        let known = KINDS.iter().any(|kind| kind.name == name);
        assert!(known, "no kind of fault is called {name:?}");
    }
    Some(names)
}

/// What git says; nothing, where there is no repository to ask about.
fn git(args: &[&str]) -> String {
    let answer = Command::new("git").args(args).output();
    answer.map_or_default(|answer| String::from_utf8_lossy(&answer.stdout).trim().to_string())
}

/// The one line that runs this again, on the commit it ran on.
fn replay(seed: u64, schedule: Option<&Schedule>) -> String {
    let commit = git(&["rev-parse", "HEAD"]);
    let given = match (schedule, switched_on()) {
        (Some(schedule), _) => format!(" PGBATTERY_SIM_SCHEDULE='{schedule}'"),
        (None, Some(names)) => format!(" PGBATTERY_SIM_FAULTS={}", names.join(",")),
        (None, None) => String::new(),
    };
    format!(
        "Replay: git switch --detach {commit} && PGBATTERY_SIM_SEED={seed}{given} cargo test --lib \
         simulation::no_seed -- --nocapture"
    )
}

/// Everything there is to say about a run that broke a contract.
fn report(failed: Verdict) -> String {
    let (seed, as_found) = (failed.seed, failed.violation.clone().unwrap_or_default());
    let least = shrink::shrink(failed, None);
    let commit = git(&["rev-parse", "HEAD"]);
    let dirty = if git(&["status", "--porcelain"]).is_empty() {
        ""
    } else {
        ", with changes that are not committed"
    };
    let kept = Kept {
        broke: least.violation.clone().unwrap_or_default(),
        open: None,
        planted: None,
        commit: Some(commit.clone()),
        seed: Some(seed),
        schedule: least.schedule.clone(),
    };
    let contract = least.broken().unwrap_or_default().to_lowercase();
    format!(
        "seed {seed} breaks {as_found}\nat commit {commit}{dirty}\n\nThe shortest run found that \
         does:\n{}\n{}\n{}\n\nTo keep it, {}:\n{}",
        least.history.summary(),
        replay(seed, Some(&least.schedule)),
        replay(seed, None),
        corpus::directory()
            .join(format!("{contract}-{seed}.json"))
            .display(),
        kept.text(),
    )
}

fn print(swept: &Sweep, first: u64) {
    let (runs, took) = (swept.coverage.runs(), swept.took.as_secs_f64());
    let per_minute = u32::try_from(runs).map_or(f64::INFINITY, f64::from) * 60.0 / took;
    println!(
        "{runs} schedules from seed {first} in {took:.1} s, {per_minute:.0} a minute; {:.1} hours \
         simulated, digest {:016x}",
        swept.coverage.simulated.as_secs_f64() / 3_600.0,
        swept.digest,
    );
    println!(
        "slowest quorum to serve once healed: {:.1} s; {} waited for a node outside; {} \
         transactions judged",
        swept.coverage.slowest_service.as_secs_f64(),
        swept.coverage.stalemates,
        swept.coverage.transactions,
    );
    for (name, runs) in swept.coverage.counts() {
        println!("{runs:>9}  {name}");
    }
}

#[test]
fn no_seed_breaks_a_contract() {
    let seed: Option<u64> = from_env("PGBATTERY_SIM_SEED");
    let written: Option<String> = from_env("PGBATTERY_SIM_SCHEDULE");
    let runs: Option<u64> = from_env("PGBATTERY_SIM_RUNS");
    let minutes: Option<u64> = from_env("PGBATTERY_SIM_MINUTES");

    if written.is_some() || (seed.is_some() && runs.is_none() && minutes.is_none()) {
        let given = written.is_some();
        let plan = written.map_or(Plan::Drawn, |schedule| {
            Plan::Written(serde_json::from_str(&schedule).unwrap())
        });
        let verdict = Verdict::of(seed.unwrap_or_default(), plan, None);
        println!("{}\nran: {}", verdict.history.text(), verdict.schedule);
        assert!(
            !given || verdict.violation.is_none(),
            "{:?}",
            verdict.violation
        );
        assert!(verdict.violation.is_none(), "{}", report(verdict));
        return;
    }

    let first = match (seed, minutes) {
        (Some(seed), _) => seed,
        // Short enough to read out, and new each time.
        (None, Some(_)) => rand::random_range(0..1_000_000_000_000),
        (None, None) => 0,
    };
    let until = minutes.map(|minutes| Instant::now() + Duration::from_mins(minutes));
    let end = match (runs, minutes) {
        (Some(runs), _) => first + runs,
        (None, Some(_)) => u64::MAX,
        (None, None) => first + 60,
    };
    let swept = sweep(first..end, until, "", None);
    print(&swept, first);
    if let Some(failed) = swept.failed {
        panic!("{}", report(failed));
    }
    if swept.coverage.runs() >= RUNS_THAT_REACH_ALL && switched_on().is_none() {
        let missing = swept.coverage.missing();
        assert!(missing.is_empty(), "no run came to {missing:?}");
    }
}

/// The property every replay rests on. A seed run alone goes as it went in a
/// sweep, among other seeds on other threads, and what it drew, written down,
/// is that same run.
#[test]
fn one_seed_is_one_history() {
    let swept = Mutex::new(BTreeMap::new());
    let none = search(0..24, None, |seed| {
        let once = Verdict::of(seed, Plan::Drawn, None);
        swept.lock().insert(seed, once);
        None::<()>
    });
    assert_eq!(none, None);
    let swept = swept.into_inner();
    let parted = search(0..24, None, |seed| {
        let once = &swept[&seed];
        let written = Plan::Written(once.schedule.clone());
        [Plan::Drawn, written].into_iter().find_map(|plan| {
            let (once, again) = (once.history.text(), Verdict::of(seed, plan, None));
            let again = again.history.text();
            let parting = once.lines().zip(again.lines()).find(|(a, b)| a != b);
            (once != again).then(|| format!("seed {seed} ran two ways: {parting:?}"))
        })
    });
    assert_eq!(parted, None);
    let digests: BTreeSet<u64> = swept.values().map(|v| v.history.digest()).collect();
    assert_eq!(digests.len(), swept.len(), "two seeds ran alike");
}

/// Every oracle can fail: each bug breaks the contract that forbids it.
#[test]
fn every_sabotage_is_caught() {
    for (sabotage, contract) in SABOTAGES {
        let Some(caught) = sweep(0..400, None, contract, Some(sabotage)).failed else {
            panic!("400 seeds of {sabotage:?} did not break {contract}");
        };
        let violation = caught.violation.unwrap_or_default();
        println!("{sabotage:?}: seed {}, {violation}", caught.seed);
    }
}

/// A shrunk failure is the same failure, and is what its command says.
#[test]
fn a_failure_shrinks_to_a_schedule_that_still_fails() {
    let sabotage = Some(Sabotage::OpensWithoutAsking);
    // One with more faults than it takes: two do.
    let found = search(0..400, None, |seed| {
        let verdict = Verdict::of(seed, Plan::Drawn, sabotage);
        let fails = verdict.breaks("L3") && verdict.schedule.strikes.len() > 4;
        fails.then_some(verdict)
    });
    let found = found.unwrap();
    let (seed, drawn) = (found.seed, found.schedule.clone());
    let least = shrink::shrink(found, sabotage);
    println!("from {drawn}\nto   {}", least.schedule);
    assert!(least.schedule.strikes.len() < drawn.strikes.len());

    let line = least.schedule.to_string();
    let written: Schedule = serde_json::from_str(&line).unwrap();
    let again = Verdict::of(seed, Plan::Written(written.clone()), sabotage);
    assert_eq!(again.history.text(), least.history.text());
    let sound = Verdict::of(seed, Plan::Written(written), None);
    assert_eq!(sound.violation, None, "it fails without the bug too");
}

/// Under async the leader dies with writes nobody else has, and is back just as
/// its successor is lost. It holds the most WAL and the shorter Raft log, so
/// the other survivor wins, brings its log up and hands it the leadership.
#[test]
fn the_most_wal_and_the_longest_log_need_not_be_on_one_node() {
    for successor in [2, 3] {
        let schedule = Schedule {
            timings: Timings {
                disconnect_ms: Some(2_000),
                ..Timings::default()
            },
            strikes: vec![
                (100, Fault::Reset(1, 2), 0),
                (100, Fault::Reset(1, 3), 0),
                (4_000, Fault::Crash(1), 4_700),
                (8_700, Fault::Crash(successor), 1_000),
            ],
            over_ms: 8_700,
            quorum: vec![1, 5 - successor],
            ..Schedule::default()
        };
        let stuck = search(0..20, None, |seed| {
            let verdict = Verdict::of(seed, Plan::Written(schedule.clone()), None);
            let stuck = verdict.coverage.stalemates > 0 || verdict.violation.is_some();
            stuck.then(|| verdict.history.summary())
        });
        assert_eq!(stuck, None, "without node {successor}");
    }
}

/// Two of five are dead and node 1, which wrote on after it handed over, is
/// copying from node 2, so commits wait. Node 3 has no more standbys than node
/// 2, and to hand over to it would only cut the copy short.
#[test]
fn a_leader_that_nobody_can_better_stays_until_its_clone_is_done() {
    let schedule = Schedule {
        nodes: 5,
        timings: Timings {
            copy_ms: 60_000,
            ..Timings::default()
        },
        strikes: vec![
            (500, Fault::HintBits(1), 7_000),
            (500, Fault::Transfer { to: 2 }, 0),
            (8_000, Fault::Crash(4), 100_000),
            (8_000, Fault::Crash(5), 100_000),
        ],
        over_ms: 90_000,
        quorum: vec![1, 2, 3],
        ..Schedule::default()
    };
    for seed in 0..5 {
        let verdict = Verdict::of(seed, Plan::Written(schedule.clone()), None);
        assert_eq!(verdict.violation, None);
        let text = verdict.history.text();
        let from = text.find("FAULT Crash(4)").unwrap();
        let until = text.find("FAULT frozen").unwrap();
        let meanwhile = &text[from..until];
        assert!(!meanwhile.contains("lead term"), "seed {seed}:\n{text}");
        assert!(
            meanwhile.contains("node1 streams from node2"),
            "seed {seed}:\n{text}"
        );
    }
}

/// What a kept schedule is kept for: the leader that an operator told to let go
/// dies after that, and before it takes a write.
#[test]
fn a_leader_dies_as_it_lets_go() {
    let kept = corpus::all().into_iter();
    let mut kept = kept.filter(|(name, _)| name == "v1-dies-as-it-lets-go.json");
    let (_, kept) = kept.next().unwrap();
    let gets_there = |seed: &u64| {
        let verdict = Verdict::of(*seed, Plan::Written(kept.schedule.clone()), None);
        let text = verdict.history.text();
        let (_, told) = text.split_once("FAULT Remove(1)").unwrap();
        let (until, _) = told.split_once("FAULT Crash(2)").unwrap();
        let (before, _) = text.split_once("FAULT Remove(1)").unwrap();
        let (_, leader) = before.rsplit_once(" sees node").unwrap();
        leader.starts_with("2 lead") && !until.contains("writes open")
    };
    let runs = (0..20).filter(gets_there).count();
    assert!(runs >= 15, "only {runs} of 20 runs get there");
}

/// The cluster opens with what the others gave their word for, and all of that.
/// Node 1 gave it for all that node 2 had, in the first. In the second it was
/// lost with that, and the only other copy replaced by a backup.
#[test]
fn an_operator_lets_go_of_what_only_the_lost_node_has() {
    for (file, costs) in [
        ("v1-lost-with-what-a-rewind-gave-up.json", false),
        ("v2-lost-with-what-a-backup-lacks.json", true),
    ] {
        let kept = corpus::all().into_iter().find(|(name, _)| name == file);
        let (_, kept) = kept.unwrap();
        let let_go = (0..20).map(|seed| {
            let verdict = Verdict::of(seed, Plan::Written(kept.schedule.clone()), None);
            let closed = verdict.coverage.stalemates > 0;
            assert!(!closed, "seed {seed}:\n{}", verdict.history.summary());
            verdict.history.let_go()
        });
        assert_eq!(let_go.sum::<usize>() > 0, costs, "{file}");
    }
}

#[test]
fn no_kept_failure_comes_back() {
    for (name, kept) in corpus::all() {
        if let Some((sabotage, contract)) = &kept.planted {
            let Some(caught) = kept.again(contract, Some(*sabotage)) else {
                panic!("corpus/{name} does not catch {sabotage:?} any more");
            };
            let violation = caught.violation.unwrap_or_default();
            println!("{name}: {sabotage:?}, seed {}, {violation}", caught.seed);
        }
        let again = kept.again("", None);
        match (again, &kept.open) {
            (Some(failed), None) => panic!("corpus/{name} is back:\n{}", report(failed)),
            (None, Some(open)) => {
                panic!("corpus/{name} breaks nothing any more: is {open:?} fixed?")
            }
            (Some(_), Some(open)) => println!("{name}: open, {open}"),
            (None, None) => println!("{name}: stays fixed"),
        }
    }
}
