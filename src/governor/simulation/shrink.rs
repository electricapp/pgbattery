//! Make a failure small: the same seed and the same contract broken, by fewer
//! faults in a shorter run of a smaller and more ordinary cluster.

use std::time::{Duration, Instant};

use super::Sabotage;
use super::schedule::Plan;
use super::swarm::{Schedule, Timings};
use super::sweep::{Verdict, search};

/// How long to look for a smaller one.
const PATIENCE: Duration = Duration::from_mins(2);

/// The smallest schedule found under which `failed` still breaks the contract
/// it broke.
pub(super) fn shrink(failed: Verdict, sabotage: Option<Sabotage>) -> Verdict {
    let until = Instant::now() + PATIENCE;
    let mut least = failed;
    loop {
        let tries = smaller(&least.schedule);
        let smaller = search(0..tries.len() as u64, Some(until), |number| {
            let schedule = tries[usize::try_from(number).unwrap()].clone();
            let verdict = Verdict::of(least.seed, Plan::Written(schedule), sabotage);
            (verdict.broken() == least.broken()).then_some(verdict)
        });
        match smaller {
            Some(smaller) => least = smaller,
            None => return least,
        }
    }
}

/// Every way to take something from `schedule`, the most first. Each leaves
/// fewer strikes or nodes, one more setting at its default, or less time, so
/// that taking one after another ends.
fn smaller(schedule: &Schedule) -> Vec<Schedule> {
    let mut tries = Vec::new();
    let mut offer = |change: &dyn Fn(&mut Schedule)| {
        let mut changed = schedule.clone();
        change(&mut changed);
        if changed != *schedule {
            tries.push(changed);
        }
    };
    let strikes = schedule.strikes.len();
    let mut size = strikes;
    while size > 0 {
        for first in (0..strikes).step_by(size) {
            let past = strikes.min(first + size);
            offer(&|s| drop(s.strikes.drain(first..past)));
        }
        size /= 2;
    }

    let ordinary = Schedule::default();
    if schedule.nodes > ordinary.nodes {
        for quorum in [[1, 2], [1, 3], [2, 3]] {
            offer(&|s| {
                s.nodes = ordinary.nodes;
                s.quorum = quorum.to_vec();
                s.strikes
                    .retain(|(_, fault, _)| fault.highest() <= ordinary.nodes);
            });
        }
    } else {
        offer(&|s| s.quorum.clone_from(&ordinary.quorum));
    }
    let Timings { disconnect_ms, .. } = ordinary.timings;
    offer(&|s| s.timings = ordinary.timings);
    offer(&|s| s.timings.disconnect_ms = disconnect_ms);
    offer(&|s| s.timings.copy_ms = ordinary.timings.copy_ms);
    offer(&|s| {
        s.timings = Timings {
            disconnect_ms: s.timings.disconnect_ms,
            copy_ms: s.timings.copy_ms,
            ..ordinary.timings
        };
    });
    offer(&|s| s.archiving = ordinary.archiving);
    offer(&|s| s.shares_blocks = ordinary.shares_blocks);
    offer(&|s| s.clients = ordinary.clients);
    offer(&|s| s.pause_ms = ordinary.pause_ms);

    // The run ends no sooner than its last strike lands.
    let last = schedule.strikes.iter().map(|(at, ..)| *at).max();
    let spare = schedule.over_ms.saturating_sub(last.unwrap_or_default());
    for less in [spare, spare / 2, schedule.over_ms % 1_000] {
        offer(&|s| s.over_ms -= less.min(spare));
    }
    for index in 0..strikes {
        let (at, _, lasts) = schedule.strikes[index];
        let before = index
            .checked_sub(1)
            .map(|before| schedule.strikes[before].0);
        let gap = at.saturating_sub(before.unwrap_or_default());
        // Bring this strike and all after it forward.
        for less in [gap, gap / 2, at % 1_000, at % 100, at % 10] {
            offer(&|s| {
                for (at, ..) in &mut s.strikes[index..] {
                    *at -= less.min(gap);
                }
                s.over_ms -= less.min(gap).min(s.over_ms);
            });
        }
        let all_but_one = lasts.saturating_sub(1);
        for less in [
            all_but_one,
            lasts / 2,
            lasts % 1_000,
            lasts % 100,
            lasts % 10,
        ] {
            if less < lasts {
                offer(&|s| s.strikes[index].2 -= less);
            }
        }
    }
    tries
}

#[cfg(test)]
mod tests {
    use rand::SeedableRng as _;
    use rand::rngs::SmallRng;

    use super::super::faults::Fault;
    use super::super::swarm;
    use super::*;

    /// What a schedule has left to take: each try must take some.
    fn size(schedule: &Schedule) -> (usize, u64, usize, u64) {
        let ordinary = Schedule::default();
        let settings = [
            schedule.quorum != ordinary.quorum,
            schedule.timings.disconnect_ms != ordinary.timings.disconnect_ms,
            schedule.timings.copy_ms != ordinary.timings.copy_ms,
            schedule.timings.election_ms != ordinary.timings.election_ms,
            schedule.timings.heartbeat_ms != ordinary.timings.heartbeat_ms,
            schedule.archiving != ordinary.archiving,
            schedule.shares_blocks != ordinary.shares_blocks,
            schedule.clients != ordinary.clients,
            schedule.pause_ms != ordinary.pause_ms,
        ];
        let settings = settings.into_iter().filter(|unusual| *unusual).count();
        let strikes = schedule.strikes.iter();
        let time = strikes.map(|(at, _, lasts)| at + lasts).sum::<u64>() + schedule.over_ms;
        (schedule.strikes.len(), schedule.nodes, settings, time)
    }

    #[test]
    fn every_try_is_smaller() {
        for seed in 0..200 {
            let (mut schedule, _) = swarm::draw(&mut SmallRng::seed_from_u64(seed));
            schedule.strikes = vec![
                (103, Fault::Crash(1), 2_345),
                (103, Fault::Storm, 1),
                (3_999, Fault::CutPair(1, 2), 77),
                (3_999, Fault::Reset(1, schedule.nodes), 0),
            ];
            for smaller in smaller(&schedule) {
                let (from, to) = (size(&schedule), size(&smaller));
                assert!(to < from, "{smaller} is no smaller than {schedule}");
                let mut named = smaller.strikes.iter().map(|(_, fault, _)| fault.highest());
                assert!(named.all(|node| node <= smaller.nodes), "{smaller}");
            }
        }
    }
}
