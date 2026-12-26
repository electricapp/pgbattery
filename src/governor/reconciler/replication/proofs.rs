//! What one acknowledgement is on, and when it may be given.

use super::*;

const fn majority(voters: usize) -> usize {
    voters / 2 + 1
}

/// For a cluster of any size: the leader and the standbys it waits for meet
/// every majority, and with one standby fewer they would not.
#[kani::proof]
fn a_write_set_meets_every_majority_and_no_smaller_one_does() {
    let others = kani::any_where(|others: &usize| *others < usize::MAX / 2);
    let voters = others + 1;
    let required = required_sync_standbys(others);
    assert!(required <= others);
    assert!(1 + required + majority(voters) > voters);
    assert!(required == 0 || required + majority(voters) <= voters);
}

/// Control: one acknowledgement fewer leaves a majority that saw no write.
#[kani::proof]
#[kani::should_panic]
fn must_fail_one_standby_fewer_is_enough() {
    let others = kani::any_where(|others: &usize| (2..usize::MAX / 2).contains(others));
    let voters = others + 1;
    assert!(
        required_sync_standbys(others) + majority(voters) > voters,
        "a majority holds nothing"
    );
}

/// Writes open only over as many designated standbys as an acknowledgement
/// needs, unless none is needed or async is committed.
#[kani::proof]
fn writes_open_only_over_the_durability_promised() {
    let (list_empty, standbys, required, committed_async): (bool, usize, usize, bool) =
        (kani::any(), kani::any(), kani::any(), kani::any());
    let durable = if list_empty {
        required == 0 || committed_async
    } else {
        standbys >= required
    };
    assert!(writes_may_open(list_empty, standbys, required, committed_async) == durable);
}

/// The sync list is given up only by a leader with its quorum, no replica
/// streaming, and its grace spent; it is called degraded only when a standby's
/// acknowledgement is what was given up.
#[kani::proof]
fn sync_is_given_up_only_when_nobody_streams() {
    let (peers, streaming, quorum, grace): (usize, usize, bool, bool) =
        (kani::any(), kani::any(), kani::any(), kani::any());
    let (plan, degraded) = plan_sync_replication(peers, streaming, quorum, grace);
    let gives_up = streaming == 0 && quorum && !grace;
    assert!((plan == SyncPlan::AsyncFallback) == gives_up);
    assert!(degraded == (gives_up && peers > 0));
}
