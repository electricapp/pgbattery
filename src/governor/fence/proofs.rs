//! What the fence does once a lease has lapsed (contract L2).

use super::*;
use crate::supervisor::{PgWriteState, ReadOnlyGuc};

/// Any state the probe can read. On a lapsed lease a server a client could
/// write to, now or after a reload, is closed; a primary already closed still
/// loses the sessions that set themselves read-write; and only a standby is
/// left alone. On a valid lease the fence does nothing.
#[kani::proof]
fn a_lapsed_lease_leaves_no_primary_alone() {
    let state = PgWriteState {
        in_recovery: kani::any(),
        read_only: ReadOnlyGuc {
            live: kani::any(),
            on_reload: kani::any(),
        },
        sync_list_empty: kani::any(),
        sync_standbys: kani::any(),
    };
    let lease_valid: bool = kani::any();
    let writes = !state.in_recovery && !(state.read_only.live && state.read_only.on_reload);
    let expected = if lease_valid || state.in_recovery {
        FenceAction::None
    } else if writes {
        FenceAction::Close
    } else {
        FenceAction::TerminateBypassers
    };
    assert!(
        action(
            lease_valid,
            state.client_writable(),
            Some(state.in_recovery)
        ) == expected
    );
}

/// A server that could not be read is closed: `writable` is then taken as
/// true.
#[kani::proof]
fn an_unread_server_is_closed() {
    assert!(action(false, true, None) == FenceAction::Close);
}
