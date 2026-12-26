//! What a node following a leader may do to its own data directory.
#![allow(unsafe_code, reason = "calls PostgreSQL's C, vendored in proofs/c")]

use super::*;
use pgbattery_core::WalEnd;
use pgbattery_core::proof_support::{ascii, hex8};

unsafe extern "C" {
    fn pgproof_segment_timeline(name: *const u8) -> i64;
}

/// A gap costs the directory only on the answer that replay has nowhere left to
/// go, and an unanswered probe changes nothing.
#[kani::proof]
fn a_gap_costs_the_directory_only_on_an_answer() {
    let can_continue: Option<bool> = kani::any();
    let action = streaming_gap_action(can_continue);
    let given_up = action == StandbyAction::Reprovision;
    assert!(given_up == (can_continue == Some(false)));
    assert!(given_up || action == StandbyAction::Defer);
}

/// A standby follows a leader by the name a sync list counts only where all of
/// its WAL was found on that leader's history. Only WAL past that is rewound,
/// and only a node that lost some is cloned.
#[kani::proof]
fn a_standby_follows_by_name_only_on_the_leaders_history() {
    let any_wal_end = || WalEnd {
        timeline: kani::any(),
        lsn: kani::any(),
    };
    let standing = match kani::any_where(|kind: &u8| *kind < 5) {
        0 => WalStanding::On,
        1 => WalStanding::Past(Divergence {
            held: any_wal_end(),
            fork: any_wal_end(),
        }),
        2 => WalStanding::Short,
        3 => WalStanding::Unplaced,
        _ => WalStanding::Unknown,
    };
    match action_to_follow(standing) {
        StandbyAction::Repoint => assert!(standing == WalStanding::On),
        StandbyAction::Rewind(divergence) => assert!(standing == WalStanding::Past(divergence)),
        StandbyAction::Reprovision => assert!(standing == WalStanding::Short),
        StandbyAction::Attach => assert!(standing == WalStanding::Unplaced),
        action => assert!(action == StandbyAction::Defer && standing == WalStanding::Unknown),
    }
}

/// A former primary stays up, holding what it holds, while the leader's
/// address does not answer or answers with data not proven to be the cluster's.
#[kani::proof]
fn a_former_primary_stops_for_no_leader_it_cannot_place() {
    let unplaced = if kani::any() {
        TimelineCheck::Unknown
    } else {
        TimelineCheck::Foreign
    };
    assert_eq!(former_primary_action(unplaced), FormerPrimaryAction::Defer);
}

/// Only a source that names the committed lineage is followed or cloned: an
/// unread lineage, or one not committed yet, proves nothing.
#[kani::proof]
fn only_the_committed_lineage_is_followed() {
    let (committed, source): (Option<u64>, Option<u64>) = (kani::any(), kani::any());
    let serves = serves_cluster_lineage(LineageTerm::Committed(committed), source);
    assert_eq!(serves, committed.is_some() && committed == source);
}

/// Control: comparing the two unknowns as equal would follow anything.
#[kani::proof]
#[kani::should_panic]
fn must_fail_two_unknown_lineages_match() {
    let (committed, source): (Option<u64>, Option<u64>) = (kani::any(), kani::any());
    let serves = serves_cluster_lineage(LineageTerm::Committed(committed), source);
    assert!(
        serves == (committed == source),
        "two unknowns are not a match"
    );
}

/// Whatever timeline a leader writes on, the one read off its WAL file name is
/// that one, and the one `PostgreSQL` reads.
#[kani::proof]
#[kani::unwind(28)]
fn the_leaders_timeline_is_the_one_postgres_reads() {
    let timeline: u32 = kani::any();
    let mut name = *b"000000000000000000000004\0";
    name[..8].copy_from_slice(&hex8(timeline));
    // SAFETY: `name` is NUL-terminated and outlives the call.
    let postgres = unsafe { pgproof_segment_timeline(name.as_ptr()) };
    assert!(postgres == i64::from(timeline));
    assert!(segment_timeline(ascii(&name[..24])) == Some(timeline));
}
