//! Whether a list made for some voters serves others.

use super::*;

/// Whoever of a list acknowledges, a commit that waited for it is in every
/// majority of any voters the list is said to serve. The leader is one of them:
/// no change takes it out.
#[kani::proof]
fn a_list_serves_only_voters_that_meet_its_commits() {
    let others = kani::any_where(|others: &usize| *others < usize::MAX / 2);
    let (required, strangers): (usize, usize) = (kani::any(), kani::any());
    kani::assume(still_required(required, strangers) >= required_sync_standbys(others));

    // Of those that acknowledged, no more than all the strangers are no voters.
    let with_it = kani::any_where(|with_it: &usize| *with_it <= others);
    kani::assume(required <= strangers || with_it >= required - strangers);
    let voters = others + 1;
    let majority = voters / 2 + 1;
    assert!(1 + with_it + majority > voters);
    kani::cover!(
        strangers > 0 && others > 2,
        "a list with strangers serves more than three"
    );
}
