//! The moments at which a timer decides something, and faults that land right
//! there: a step before it runs out, as it does, and a step after.
//!
//! Drawn at random, a fault lands inside one given step once in thousands. A
//! run that aims watches the timer itself, from whatever last renewed it, and
//! strikes when it is a step from running out.

use std::time::Duration;

use super::STEP;

/// A timer that runs out, by what follows. `Host::runs_out` reads each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Boundary {
    /// No quorum has acknowledged the leader for `QUORUM_TIMEOUT_MS`.
    LeaseGivenUp,
    /// A follower has not heard its leader for a lease, the longest that
    /// leader can still have had authority.
    LeaderForgotten,
    /// A follower may campaign: openraft's lease for the leader it last heard,
    /// and the shortest election timeout.
    CampaignOpens,
    /// It has campaigned: the same lease, and the longest timeout.
    CampaignCloses,
    /// A new leader may promote: a lease after it saw the term advance.
    HoldDownEnds,
    /// The primary gives up on a standby that has gone quiet.
    PeerTimeout,
    /// The leader has had no standby for the disconnect timeout.
    AsyncFallback,
    /// A standby streams again under async, and the leader's next pass sees it.
    ReturnToSync,
}

impl Boundary {
    pub(super) const ALL: [Self; 8] = [
        Self::LeaseGivenUp,
        Self::LeaderForgotten,
        Self::CampaignOpens,
        Self::CampaignCloses,
        Self::HoldDownEnds,
        Self::PeerTimeout,
        Self::AsyncFallback,
        Self::ReturnToSync,
    ];
}

/// Where a strike lands: against the first step by which the timer is out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Side {
    Before,
    At,
    After,
}

impl Side {
    pub(super) const ALL: [Self; 3] = [Self::Before, Self::At, Self::After];

    /// How long after the step before the boundary.
    pub(super) const fn wait(self) -> Duration {
        match self {
            Self::Before => Duration::ZERO,
            Self::At => STEP,
            Self::After => STEP.saturating_mul(2),
        }
    }
}

/// What a run aims at, for as many strikes as `left`.
#[derive(Debug, Clone, Copy)]
pub(super) struct Aim {
    pub boundary: Boundary,
    pub side: Side,
    pub left: u64,
}

impl Aim {
    /// Whether a timer that runs out at `out` has one step left at `now`.
    pub(super) fn is_near(out: Duration, now: Duration) -> bool {
        now < out && out <= now + STEP
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_timer_is_near_in_the_last_step_before_it_runs_out() {
        let ms = Duration::from_millis;
        assert!(!Aim::is_near(ms(1_006), ms(1_000)));
        assert!(Aim::is_near(ms(1_005), ms(1_000)));
        assert!(Aim::is_near(ms(1_001), ms(1_000)));
        assert!(!Aim::is_near(ms(1_000), ms(1_000)));
    }
}
