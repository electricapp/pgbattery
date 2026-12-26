//! When a closed primary has the durability it promises.

use super::*;
use crate::supervisor::ReadOnlyGuc;

/// Unless async is committed or a commit waits for nobody, a primary opens only
/// once commits were shown to wait, and as many standbys as they wait for hold
/// every commit readable here. With that it does open.
#[kani::proof]
fn a_primary_opens_only_over_commits_its_standbys_hold() {
    let state = PgWriteState {
        in_recovery: kani::any(),
        read_only: ReadOnlyGuc {
            live: kani::any(),
            on_reload: kani::any(),
        },
        sync_list_empty: kani::any(),
        sync_standbys: kani::any(),
    };
    let (waits, holders): (bool, usize) = (kani::any(), kani::any());
    let (required, committed_async): (usize, bool) = (kani::any(), kani::any());
    let opens = undelivered(state, waits, holders, required, committed_async).is_none();

    let listed = !state.sync_list_empty && state.sync_standbys >= required;
    let held = listed && waits && holders >= required;
    let promises_nothing = committed_async || (state.sync_list_empty && required == 0);
    assert!(!opens || held || promises_nothing);
    assert!(opens || !held);
}
