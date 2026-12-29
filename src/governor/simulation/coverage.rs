//! Which situations a sweep reached: what it went through, not what lines it
//! ran. A sweep that never got into one it claims to test proves nothing of
//! it, and fails.

use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::time::Duration;

use super::boundary::{Boundary, Side};
use super::drive::Harm;
use super::faults::KINDS;

/// What a sweep claims to test. It has to come to each of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Claim {
    /// A fault of this kind found something to break.
    Fault(&'static str),
    /// A drive did this to the bytes of a Raft store.
    Harm(Harm),
    /// A fault landed on this side of the moment a timer ran out.
    Landing(Boundary, Side),
    Situation(Situation),
}

/// The situations a cluster gets into. One line each, and a call of
/// `History::reached` where it comes about.
macro_rules! situations {
    ($($(#[$doc:meta])* $name:ident,)*) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        pub(super) enum Situation {
            $($(#[$doc])* $name,)*
        }

        impl Situation {
            const ALL: &[Self] = &[$(Self::$name,)*];
        }
    };
}

situations! {
    /// A node won an election after the founding one.
    Failover,
    /// Two nodes led at once, each in a term of its own.
    TwoLeaders,
    /// A leader was deposed before it had opened writes.
    DeposedBeforeOpening,
    /// The fence closed writes on a lapsed lease.
    LapsedLeaseFenced,
    /// A clone of the leader's directory took the place of a node's own.
    Clone,
    /// The old one had a client's write that the leader does not have.
    WriteDiscarded,
    AckUnderSync,
    AckUnderAsync,
    AsyncFallback,
    ReturnToSync,
    /// What the fallback costs: the final primary lacks a write acknowledged
    /// under async.
    AsyncWriteLost,
    /// A hand-over ended with its target leading.
    HandOver,
    /// One ended with anyone else, or nobody.
    HandOverMissed,
    /// The leader died in the middle of one.
    HandOverCutShort,
    /// The host died while its server was being promoted.
    PromotionCutShort,
    /// The host died while it cloned the leader's directory.
    CloneCutShort,
    /// The leader was deposed while a node cloned it.
    CloneGivenUp,
    /// A client's session was severed while its commit waited.
    OutcomeUnknown,
    /// A commit whose client had no answer took effect all the same.
    UnansweredAndKept,
    /// One reached a primary's log, and the final one lacks it.
    UnansweredAndLost,
    /// 40001: a concurrent transaction was in the way.
    RefusedToSerialize,
    Deadlock,
    /// A standby showed a commit that a failover then lost.
    StandbyAhead,
    /// One standby was listed twice, by its dead connection and its new one.
    StandbyListedTwice,
    /// A cut link held something back until it healed.
    SegmentsHeld,
    /// The recovery of a crashed primary wrote past the end of its WAL.
    RecoveredInPlace,
    /// A quorum had to serve while the rest stayed broken.
    QuorumLeftAlone,
    /// A node did not start, for what had been done to its Raft store.
    StoreRefused,
    /// Recovery ended short of a write its node had acknowledged or confirmed.
    ConfirmedWalLost,
    /// XX001: a client's row was on a damaged page.
    PageRefused,
    /// A standby's replay ended a query that was in its way.
    QueryCancelled,
    /// A write waited for a disk that had stalled.
    WriteStalled,
    /// A write failed for want of room.
    WriteFoundNoRoom,
    /// More Raft stores went bad than a quorum does without.
    QuorumsStoresBad,
    /// A server was still there as the fence of its node ended.
    ServerKilled,
}

impl Claim {
    fn all() -> impl Iterator<Item = Self> {
        let landings = Boundary::ALL
            .into_iter()
            .flat_map(|boundary| Side::ALL.map(|side| Self::Landing(boundary, side)));
        let faults = KINDS.iter().map(|kind| Self::Fault(kind.name));
        let harms = Harm::ALL.into_iter().map(Self::Harm);
        let situations = Situation::ALL.iter().copied().map(Self::Situation);
        faults.chain(harms).chain(landings).chain(situations)
    }
}

impl From<Harm> for Claim {
    fn from(harm: Harm) -> Self {
        Self::Harm(harm)
    }
}

impl From<Situation> for Claim {
    fn from(situation: Situation) -> Self {
        Self::Situation(situation)
    }
}

impl Display for Claim {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fault(kind) => write!(f, "{kind}"),
            Self::Harm(harm) => write!(f, "{harm:?}"),
            Self::Landing(boundary, side) => write!(f, "{side:?} {boundary:?}"),
            Self::Situation(situation) => write!(f, "{situation:?}"),
        }
    }
}

/// Where one run got, or how many runs of a sweep got there.
#[derive(Debug, Default, Clone)]
pub(super) struct Coverage {
    runs: u64,
    reached: BTreeMap<Claim, u64>,
    /// How much was simulated.
    pub simulated: Duration,
    /// How many answered transactions were held to T1 or T2.
    pub transactions: usize,
    /// The longest a healed quorum took to serve.
    pub slowest_service: Duration,
    /// How many healed quorums waited instead: one of each was replacing its
    /// directory, and the last copy of a write may have been outside. Too rare
    /// for a sweep to claim it.
    pub stalemates: u64,
}

impl Coverage {
    pub(super) fn reached(&mut self, claim: impl Into<Claim>) {
        self.reached.insert(claim.into(), 1);
    }

    /// Count one more run.
    pub(super) fn add(&mut self, run: &Self) {
        self.runs += 1;
        for claim in run.reached.keys() {
            *self.reached.entry(*claim).or_default() += 1;
        }
        self.simulated += run.simulated;
        self.transactions += run.transactions;
        self.slowest_service = self.slowest_service.max(run.slowest_service);
        self.stalemates += run.stalemates;
    }

    pub(super) const fn runs(&self) -> u64 {
        self.runs
    }

    /// In how many runs each claim came about.
    pub(super) fn counts(&self) -> impl Iterator<Item = (Claim, u64)> {
        Claim::all().map(|claim| (claim, self.reached.get(&claim).copied().unwrap_or_default()))
    }

    /// What the runs never came to.
    pub(super) fn missing(&self) -> Vec<String> {
        let never = self.counts().filter(|(_, runs)| *runs == 0);
        never.map(|(claim, _)| claim.to_string()).collect()
    }
}
