//! Many runs at once: every core takes the next one.

use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::coverage::Coverage;
use super::history::History;
use super::schedule::{Plan, World};
use super::swarm::Schedule;
use super::{Sabotage, from_env};

/// What one run came to.
pub(super) struct Verdict {
    pub seed: u64,
    /// What it was given, with the strikes as they landed.
    pub schedule: Schedule,
    pub violation: Option<String>,
    pub history: History,
    pub coverage: Coverage,
}

impl Verdict {
    pub(super) fn of(seed: u64, plan: Plan, sabotage: Option<Sabotage>) -> Self {
        let ran = World::new(seed, plan, sabotage).run();
        Self {
            seed,
            schedule: ran.schedule,
            violation: ran.history.violation(),
            history: ran.history,
            coverage: ran.coverage,
        }
    }

    /// The first contract broken.
    pub(super) fn broken(&self) -> Option<&str> {
        let (contract, _) = self.violation.as_ref()?.split_once(':')?;
        Some(contract)
    }

    /// Whether that was `contract`; whether there was any, for "".
    pub(super) fn breaks(&self, contract: &str) -> bool {
        let broken = self.broken();
        broken.is_some_and(|broken| contract.is_empty() || broken == contract)
    }
}

/// Call `job` with each number, in order, on every core, until one has an
/// answer or `until` has passed. The answer is the lowest number's.
pub(super) fn search<T: Send>(
    numbers: Range<u64>,
    until: Option<Instant>,
    job: impl Fn(u64) -> Option<T> + Sync,
) -> Option<T> {
    let next = AtomicU64::new(numbers.start);
    let end = AtomicU64::new(numbers.end);
    let found: Mutex<Option<(u64, T)>> = Mutex::new(None);
    let worker = || loop {
        let number = next.fetch_add(1, Ordering::Relaxed);
        let late = until.is_some_and(|until| Instant::now() >= until);
        if late || number >= end.load(Ordering::Relaxed) {
            return;
        }
        if let Some(answer) = job(number) {
            // Lower numbers still run: theirs may have an answer too.
            end.fetch_min(number, Ordering::Relaxed);
            let mut found = found.lock();
            if found.as_ref().is_none_or(|(lowest, _)| number < *lowest) {
                *found = Some((number, answer));
            }
        }
    };
    let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get() as u64);
    std::thread::scope(|scope| {
        for _ in 0..from_env("PGBATTERY_SIM_CORES").unwrap_or(cores) {
            scope.spawn(worker);
        }
    });
    found.into_inner().map(|(_, answer)| answer)
}

/// What a range of seeds came to.
pub(super) struct Sweep {
    /// The lowest seed that broke the contract asked for.
    pub failed: Option<Verdict>,
    pub coverage: Coverage,
    /// Every run's, folded: two machines that agree on it ran the same runs.
    pub digest: u64,
    pub took: Duration,
}

/// Draw a run from each seed until one breaks `contract`; any, for "".
pub(super) fn sweep(
    seeds: Range<u64>,
    until: Option<Instant>,
    contract: &str,
    sabotage: Option<Sabotage>,
) -> Sweep {
    let began = Instant::now();
    let coverage = Mutex::new(Coverage::default());
    let digest = AtomicU64::new(0);
    let failed = search(seeds, until, |seed| {
        let verdict = Verdict::of(seed, Plan::Drawn, sabotage);
        coverage.lock().add(&verdict.coverage);
        digest.fetch_xor(verdict.history.digest(), Ordering::Relaxed);
        verdict.breaks(contract).then_some(verdict)
    });
    Sweep {
        failed,
        coverage: coverage.into_inner(),
        digest: digest.into_inner(),
        took: began.elapsed(),
    }
}
