//! When a closed primary has the durability it promises.

use super::*;
use crate::supervisor::ReadOnlyGuc;

/// A primary with a sync list opens only once commits were shown to wait, and as
/// many standbys as they wait for hold every commit readable here, whatever mode
/// is committed. With that it does open. Without a list it opens only if async
/// is committed or a commit waits for nobody.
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
    let promises_nothing = state.sync_list_empty && (committed_async || required == 0);
    assert!(!opens || held || promises_nothing);
    assert!(opens || !held);
}
