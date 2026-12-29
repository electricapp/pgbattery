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

fn any_standing() -> WalStanding {
    let any_wal_end = || WalEnd {
        timeline: kani::any(),
        lsn: kani::any(),
    };
    match kani::any_where(|kind: &u8| *kind < 6) {
        0 => WalStanding::On(kani::any()),
        1 => WalStanding::Past(Divergence {
            held: any_wal_end(),
            fork: any_wal_end(),
        }),
        2 => WalStanding::Short,
        3 => WalStanding::Unplaced,
        4 => WalStanding::Unreplayed,
        _ => WalStanding::Unknown,
    }
}

/// A standby follows a leader by the name a sync list counts only where all of
/// its WAL was found on that leader's history, and for that leader's timeline.
/// Only WAL past that is rewound, and only a node that lost some is cloned.
#[kani::proof]
fn a_standby_follows_by_name_only_on_the_leaders_history() {
    let standing = any_standing();
    match action_to_follow(standing) {
        StandbyAction::Repoint(timeline) => assert!(standing == WalStanding::On(timeline)),
        StandbyAction::Rewind(divergence) => assert!(standing == WalStanding::Past(divergence)),
        StandbyAction::Reprovision => assert!(standing == WalStanding::Short),
        StandbyAction::TurnBack => assert!(standing == WalStanding::Unreplayed),
        action => {
            assert!(action == StandbyAction::Defer);
            assert!(matches!(
                standing,
                WalStanding::Unplaced | WalStanding::Unknown
            ));
        }
    }
}

/// One that is configured for its leader and does not stream loses its directory
/// for the same two reasons, and is restarted at most for any other. It is named
/// again exactly when it is on the history of another timeline than its name
/// says.
#[kani::proof]
fn a_standby_that_follows_is_replaced_only_past_or_short_of_the_history() {
    let (standing, named_on) = (any_standing(), kani::any());
    match action_to_go_on(standing, named_on) {
        StandbyAction::Repoint(timeline) => {
            assert!(timeline != named_on && standing == WalStanding::On(timeline));
        }
        StandbyAction::Rewind(divergence) => assert!(standing == WalStanding::Past(divergence)),
        StandbyAction::Reprovision => assert!(standing == WalStanding::Short),
        StandbyAction::TurnBack => assert!(standing == WalStanding::Unreplayed),
        action => {
            assert!(action == StandbyAction::Defer);
            assert!(standing != WalStanding::Short && !matches!(standing, WalStanding::Past(_)));
            assert!(!matches!(standing, WalStanding::On(timeline) if timeline != named_on));
        }
    }
}

/// A former primary leaves its own history only when shown to be past the
/// leader's, and stops for no leader whose history it could not hold its WAL
/// against.
#[kani::proof]
fn a_former_primary_steps_down_only_where_it_stands_is_known() {
    let standing = any_standing();
    match action_to_step_down(standing) {
        FormerPrimaryAction::Rewind(divergence) => {
            assert!(standing == WalStanding::Past(divergence));
        }
        FormerPrimaryAction::Stop => {
            assert!(matches!(
                standing,
                WalStanding::On(_) | WalStanding::Short | WalStanding::Unreplayed
            ));
        }
        FormerPrimaryAction::Defer => {
            assert!(matches!(
                standing,
                WalStanding::Unplaced | WalStanding::Unknown
            ));
        }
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
