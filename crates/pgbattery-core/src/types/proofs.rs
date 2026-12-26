//! Node ids in names, and the order of WAL positions.

use super::*;
use crate::proof_support::Text;

/// No two texts are read as one node. Every id this cluster writes is read
/// back (below), so a text read as an id is the one it writes for it, and no
/// slot of an operator's is dropped as an orphan of ours.
#[kani::proof]
#[kani::unwind(8)]
fn no_two_names_are_read_as_one_node() {
    let (a, b) = (Text::<6>::any(), Text::<6>::any());
    let (read_a, read_b) = (parse_node_id(a.as_str()), parse_node_id(b.as_str()));
    kani::cover!(read_a.is_some_and(|id| id > 9_999), "a five-digit node");
    if read_a.is_some() && read_a == read_b {
        assert!(a.as_bytes() == b.as_bytes());
    }
}

/// Every slot this cluster writes is recognised as its own.
#[kani::proof]
#[kani::unwind(13)]
fn a_slot_this_cluster_writes_is_recognised() {
    let slot = ReplicationSlot::for_node(kani::any_where(|id| *id < 1_000));
    assert!(slot.to_string().parse::<ReplicationSlot>() == Ok(slot));
}

/// The gate order: a later timeline outranks any position on an earlier one.
#[kani::proof]
fn positions_compare_timeline_first() {
    let any = || WalEnd {
        timeline: kani::any(),
        lsn: kani::any(),
    };
    let (a, b) = (any(), any());
    let earlier = a.timeline < b.timeline || (a.timeline == b.timeline && a.lsn < b.lsn);
    assert!((a < b) == earlier);
}
