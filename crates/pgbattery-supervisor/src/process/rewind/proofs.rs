//! What a rewind may discard.

use super::*;
use std::mem::ManuallyDrop;

const RPO: u64 = PG_REWIND_DIVERGENCE_THRESHOLD_BYTES;

fn any_wal_end() -> WalEnd {
    WalEnd {
        timeline: kani::any(),
        lsn: kani::any(),
    }
}

/// The bytes a decision lets go, `None` when it refuses.
const fn discarded(decision: RewindDecision) -> Option<u64> {
    match decision {
        RewindDecision::Safe => Some(0),
        RewindDecision::WithinTolerance { divergence_bytes } => Some(divergence_bytes),
        RewindDecision::Refuse { .. } => None,
    }
}

/// What a rewind discards is what this node holds past the fork, all of it
/// and nothing else: the operator reads this number.
#[kani::proof]
fn a_rewind_reports_exactly_what_it_discards() {
    let (local_end, fork): (u64, _) = (kani::any(), any_wal_end());
    let past_the_fork = local_end.saturating_sub(fork.lsn);
    let decision = rewind_divergence_decision(local_end, fork, kani::any());
    let reported = match decision {
        RewindDecision::Safe => 0,
        RewindDecision::WithinTolerance { divergence_bytes }
        | RewindDecision::Refuse { divergence_bytes } => divergence_bytes,
    };
    assert_eq!(reported, past_the_fork);
    assert_eq!(decision == RewindDecision::Safe, past_the_fork == 0);
}

/// A timeline up to `async_through` may hold commits only this node has. No
/// more of it than the published RPO is ever discarded.
#[kani::proof]
fn a_rewind_never_discards_more_than_the_rpo_of_an_async_timeline() {
    let (local_end, fork, async_through): (u64, _, u32) = (kani::any(), any_wal_end(), kani::any());
    kani::assume(fork.timeline <= async_through);
    let gone = discarded(rewind_divergence_decision(local_end, fork, async_through));
    assert!(gone.is_none_or(|bytes| bytes <= RPO));
    kani::cover!(gone == Some(RPO), "the bound itself is allowed");
    kani::cover!(gone.is_none(), "a tail past it is refused");
}

/// The gate cannot strand a node that holds nothing to lose: a tail written
/// under sync, or one within the RPO, is let go.
#[kani::proof]
fn a_rewind_is_refused_only_for_what_may_be_acknowledged() {
    let (local_end, fork, async_through): (u64, _, u32) = (kani::any(), any_wal_end(), kani::any());
    if discarded(rewind_divergence_decision(local_end, fork, async_through)).is_none() {
        assert!(fork.timeline <= async_through);
        assert!(local_end - fork.lsn > RPO);
    }
}

/// Control: a gate told that no timeline ran async lets any tail go.
#[kani::proof]
#[kani::should_panic]
fn must_fail_a_forgotten_async_timeline_is_discarded() {
    let (local_end, fork): (u64, _) = (kani::any(), any_wal_end());
    let gone = discarded(rewind_divergence_decision(local_end, fork, 0));
    assert!(
        gone.is_none_or(|bytes| bytes <= RPO),
        "acknowledged commits discarded"
    );
}

/// A failure that left the directory whole never costs the directory, and one
/// that did not is never started from.
#[kani::proof]
#[kani::unwind(3)]
fn a_failed_rewind_discards_only_a_directory_it_broke() {
    // Never dropped: the destructor of an error that can own anything is all
    // the solver would do.
    let recovery = |error| rewind_recovery(&ManuallyDrop::new(error));
    let intact: bool = kani::any();
    let failed = recovery(Error::RewindFailed {
        target_intact: intact,
        detail: String::new(),
    });
    assert!((failed == RewindRecovery::RestartInPlace) == intact);
    let refused = recovery(Error::RewindDataLossRisk {
        local_lsn_bytes: kani::any(),
        fork_lsn_bytes: kani::any(),
        divergence_bytes: kani::any(),
        threshold_bytes: kani::any(),
    });
    assert!(refused == RewindRecovery::RestartInPlace);
}
