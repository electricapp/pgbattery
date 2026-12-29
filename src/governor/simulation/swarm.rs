//! What a run is given: a schedule, drawn whole from its seed or written down.
//!
//! A seed draws more than when faults land. It draws which kinds are switched
//! on, how often they come and how long they last, whom they prefer, the
//! timers, the workload and the size of the cluster, so that mixes no fixed
//! setting has come up by themselves. What it drew is written down as it
//! lands, and the written schedule under the same seed is the same run.

use std::fmt::{Display, Formatter};
use std::ops::Range;

use rand::RngExt as _;
use rand::rngs::SmallRng;
use serde::{Deserialize, Serialize};
use serde_json::{Value, to_value};

use super::boundary::{Aim, Boundary, Side};
use super::faults::{Fault, KINDS};
use super::switched_on;
use crate::config::constants::{DEFAULT_ELECTION_TIMEOUT_MS, DEFAULT_HEARTBEAT_INTERVAL_MS};
use crate::governor::state_machine::NodeId;

/// Everything that decides a run, but for the delays its seed draws.
///
/// Its text is JSON without what is as by default, and is what a replay
/// command carries and the corpus keeps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Schedule {
    pub nodes: NodeId,
    pub timings: Timings,
    /// Whether the servers archive their WAL.
    pub archiving: bool,
    /// Whether copies of a file share its blocks, so that a rewind copies next
    /// to nothing. Without that it takes as long as a clone.
    pub shares_blocks: bool,
    /// Client sessions on each node.
    pub clients: usize,
    /// The longest a client waits before its next write.
    pub pause_ms: u64,
    /// When after the cluster first serves, what, and for how long, in ms.
    pub strikes: Vec<(u64, Fault, u64)>,
    /// When the faults stop: `quorum` is healed, and what is still broken
    /// outside it stays so.
    pub over_ms: u64,
    pub quorum: Vec<NodeId>,
}

/// The configured timings schedules differ in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[allow(
    clippy::struct_field_names,
    reason = "named for the config keys, whose unit is in the name"
)]
pub(super) struct Timings {
    pub election_ms: u64,
    pub heartbeat_ms: u64,
    /// How long without a standby before the leader falls back to async, where
    /// that was asked for.
    pub disconnect_ms: Option<u64>,
    /// The longest that a rewind or a clone takes to copy a directory: no
    /// config, but the size of the database.
    pub copy_ms: u64,
}

impl Default for Timings {
    fn default() -> Self {
        Self {
            election_ms: DEFAULT_ELECTION_TIMEOUT_MS,
            heartbeat_ms: DEFAULT_HEARTBEAT_INTERVAL_MS,
            disconnect_ms: None,
            copy_ms: 1_500,
        }
    }
}

impl Default for Schedule {
    fn default() -> Self {
        Self {
            nodes: 3,
            timings: Timings::default(),
            archiving: false,
            shares_blocks: false,
            clients: 2,
            pause_ms: 150,
            strikes: Vec::new(),
            over_ms: 0,
            quorum: vec![1, 2],
        }
    }
}

impl Display for Schedule {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let value = |schedule: &Self| to_value(schedule).map_err(|_| std::fmt::Error);
        let (mut drawn, ordinary) = (value(self)?, value(&Self::default())?);
        if let Value::Object(fields) = &mut drawn {
            fields.retain(|field, value| ordinary.get(field) != Some(value));
        }
        write!(f, "{drawn}")
    }
}

/// How a run's faults are drawn as it goes.
#[derive(Debug, Clone)]
pub(super) struct Mix {
    /// The weight of each of [`KINDS`]: none, for one that is off.
    pub weights: Vec<u32>,
    /// The longest wait from one strike to the next.
    pub gap_ms: u64,
    /// How long a strike lasts, unless its kind has a length of its own.
    pub lasts: Range<u64>,
    /// How often the victim is whoever leads.
    pub at_leader: f64,
    /// How often a turn of the cluster is struck at, as often as `ambushes`
    /// lasts.
    pub at_turn: f64,
    pub ambushes: u64,
    pub aim: Option<Aim>,
    /// How many Raft stores may be bad at once.
    pub bad_stores: usize,
}

/// The most strikes planned by the clock.
pub(super) const MAX_TIMED: usize = 30;

/// Around the constants that matter: a heartbeat, a lease, a timeout.
const LENGTHS: [Range<u64>; 4] = [50..1_000, 1_000..4_000, 4_000..14_000, 50..14_000];

/// What `rng` gives a run before it begins. The strikes are drawn as it goes.
pub(super) fn draw(rng: &mut SmallRng) -> (Schedule, Mix) {
    let nodes = one_of(rng, &[3, 3, 3, 5]);
    let heartbeat_ms = rng.random_range(50..=DEFAULT_HEARTBEAT_INTERVAL_MS);
    let ordinary = Timings::default();
    // The default makes voters wait out a whole lease; short ones leave that
    // to the hold-down alone.
    let election_ms = heartbeat_ms * rng.random_range(3..=6);
    let (election_ms, heartbeat_ms) = one_of(
        rng,
        &[
            (ordinary.election_ms, ordinary.heartbeat_ms),
            (300, 100),
            (election_ms, heartbeat_ms),
        ],
    );
    let mut schedule = Schedule {
        nodes,
        timings: Timings {
            election_ms,
            heartbeat_ms,
            // Not at all, and so that a fault lasts until it.
            disconnect_ms: one_of(
                rng,
                &[
                    None,
                    None,
                    Some(30_000),
                    Some(10_000),
                    Some(5_000),
                    Some(2_000),
                ],
            ),
            // Some outlast what a leader waits for its standbys.
            copy_ms: one_of(rng, &[ordinary.copy_ms, ordinary.copy_ms, 30_000]),
        },
        archiving: rng.random_bool(0.25),
        shares_blocks: rng.random_bool(0.5),
        clients: rng.random_range(1..=3),
        pause_ms: one_of(rng, &[30, 150, 1_000]),
        strikes: Vec::new(),
        over_ms: one_of(rng, &[4_000, 12_000, 30_000]) + rng.random_range(0..4_000),
        // Picked anew when the faults stop.
        quorum: (1..=nodes / 2 + 1).collect(),
    };
    let mix = Mix {
        weights: weights(rng),
        gap_ms: one_of(rng, &[600, 2_000, 6_000]),
        lasts: one_of(rng, &LENGTHS),
        at_leader: one_of(rng, &[0.0, 0.6, 1.0]),
        at_turn: one_of(rng, &[0.0, 0.4, 1.0]),
        ambushes: rng.random_range(1..=6),
        aim: rng.random_bool(0.5).then(|| Aim {
            boundary: one_of(rng, &Boundary::ALL),
            side: one_of(rng, &Side::ALL),
            left: rng.random_range(1..=3),
        }),
        // Most runs keep a quorum's good, where every promise holds.
        bad_stores: if rng.random_bool(0.85) {
            schedule.quorum.len() - 1
        } else {
            MAX_TIMED
        },
    };
    // A run has to last until the timer it aims at runs out.
    match mix.aim.map(|aim| aim.boundary) {
        Some(Boundary::AsyncFallback | Boundary::ReturnToSync) => {
            schedule.timings.disconnect_ms = Some(2_000);
            schedule.over_ms = schedule.over_ms.max(8_000);
        }
        Some(Boundary::PeerTimeout) => schedule.over_ms = schedule.over_ms.max(14_000),
        _ => {}
    }
    (schedule, mix)
}

fn one_of<T: Clone>(rng: &mut SmallRng, of: &[T]) -> T {
    of[rng.random_range(0..of.len())].clone()
}

/// Which kinds of fault a run has, each on in half of them: two kinds alone
/// meet far more often than two of nine.
fn weights(rng: &mut SmallRng) -> Vec<u32> {
    let only = switched_on();
    loop {
        let drawn = KINDS.iter().map(|kind| {
            let on = only.as_ref().map_or_else(
                || rng.random_bool(0.5),
                |names| names.iter().any(|name| name == kind.name),
            );
            if on { kind.weight } else { 0 }
        });
        let drawn: Vec<u32> = drawn.collect();
        if drawn.iter().any(|weight| *weight > 0) {
            return drawn;
        }
    }
}

#[cfg(test)]
mod tests {
    use rand::SeedableRng as _;

    use super::super::storage_faults::StorageFault;
    use super::*;

    #[test]
    fn a_schedule_reads_back_as_it_was_written() {
        for seed in 0..100 {
            let (mut schedule, _) = draw(&mut SmallRng::seed_from_u64(seed));
            schedule.strikes = vec![
                (5, Fault::CutPair(1, 3), 70),
                (9, Fault::Storm, 1),
                (9, Fault::Transfer { to: 2 }, 1),
                (9, Fault::Storage(1, StorageFault::SpoiltWal { lost: 3 }), 1),
            ];
            let text = schedule.to_string();
            assert_eq!(serde_json::from_str::<Schedule>(&text).unwrap(), schedule);
        }
        assert_eq!(Schedule::default().to_string(), "{}");
    }
}
