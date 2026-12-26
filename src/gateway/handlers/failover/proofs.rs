//! Where a session's queries may go.

use super::*;

fn any_address(host: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, host], kani::any()))
}

/// A session reaches the local leader only while this cluster holds client
/// write authority and that leader has opened its primary in this term. While
/// another cluster holds it, a session goes to that cluster or nowhere.
#[kani::proof]
fn a_session_is_routed_only_to_whoever_may_write() {
    let relay = kani::any::<bool>().then(|| any_address(2));
    let leader = kani::any::<bool>().then(|| any_address(1));
    let fence = FenceState {
        fenced: kani::any(),
        has_quorum: kani::any(),
        upgrade_frozen: kani::any(),
        client_write_authority: kani::any(),
        authority_pg_addr: relay,
        primary_open: kani::any(),
    };
    let target = route(&fence, leader);
    if target.is_some() && target == leader {
        assert!(fence.client_write_authority && fence.primary_open && relay.is_none());
    } else {
        assert!(target.is_none() || target == relay);
    }
    assert!(relay.is_none() || target == relay);
}
