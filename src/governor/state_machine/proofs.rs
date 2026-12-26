//! Which of two clusters may take client writes (`tla/cutover_authority.tla`),
//! and what the log lets a rewind assume of a timeline.

use super::*;
use crate::governor::Governor;
use pgbattery_core::proof_support::no_hash_keys;
use std::mem::ManuallyDrop;

const BLUE: &str = "b";
const GREEN: &str = "g";

fn any_name() -> &'static str {
    if kani::any() { BLUE } else { GREEN }
}

fn any_phase() -> CutoverPhase {
    match kani::any_where(|phase: &u8| *phase < 7) {
        0 => CutoverPhase::Idle,
        1 => CutoverPhase::Armed,
        2 => CutoverPhase::Sealing,
        3 => CutoverPhase::Sealed,
        4 => CutoverPhase::Draining,
        5 => CutoverPhase::Transferred,
        _ => CutoverPhase::Aborted,
    }
}

/// Any record a cluster that has committed its name can hold.
fn any_record(name: &str) -> CutoverAuthorityState {
    CutoverAuthorityState {
        epoch: kani::any(),
        authority_cluster_id: kani::any::<bool>().then(|| any_name().to_string()),
        phase: any_phase(),
        cluster_id: Some(name.to_string()),
        ..Default::default()
    }
}

fn any_cutover_command() -> ClusterCommand {
    match kani::any_where(|kind: &u8| *kind < 8) {
        0 => ClusterCommand::CutoverArmed {
            target_cluster_id: any_name().to_string(),
            local_cluster_id: any_name().to_string(),
        },
        1 => ClusterCommand::CutoverSealing { app_roles: vec![] },
        2 => ClusterCommand::CutoverSeal {
            final_lsn: kani::any(),
        },
        3 => ClusterCommand::CutoverDrainObserved,
        4 => ClusterCommand::CutoverTransfer {
            target_cluster_id: any_name().to_string(),
            target_pg_addr: String::new(),
            forced: kani::any(),
        },
        5 => ClusterCommand::CutoverAbortUnseal {
            local_cluster_id: any_name().to_string(),
        },
        6 => ClusterCommand::CutoverAuthorityReceived {
            epoch: kani::any(),
            from_cluster_id: any_name().to_string(),
            local_cluster_id: any_name().to_string(),
        },
        _ => ClusterCommand::NameCluster {
            cluster_id: any_name().to_string(),
            awaits_authority_from: kani::any::<bool>().then(|| any_name().to_string()),
        },
    }
}

/// Whether this cluster holds authority or has begun to give it away.
fn owns(record: &CutoverAuthorityState, name: &str) -> bool {
    let giving_away = matches!(
        record.phase,
        CutoverPhase::Armed | CutoverPhase::Sealing | CutoverPhase::Sealed | CutoverPhase::Draining
    );
    giving_away || record.holds_client_write_authority(name)
}

/// One cluster owns authority, or none while it is in transit, and the owner's
/// epoch is the newest.
fn sound(blue: &CutoverAuthorityState, green: &CutoverAuthorityState) -> bool {
    let (blue_owns, green_owns) = (owns(blue, BLUE), owns(green, GREEN));
    !(blue_owns && green_owns)
        && (!blue_owns || blue.epoch >= green.epoch)
        && (!green_owns || green.epoch >= blue.epoch)
}

/// Whatever either log commits next, one cluster at most takes client writes,
/// and no epoch goes back. An attestation is the donor's word that its log
/// gave authority away in that epoch; the management API reads it from a
/// quorum of the donor's nodes, and the step assumes only that it is true or
/// stale.
#[kani::proof]
#[kani::unwind(4)]
fn one_cluster_at_a_time_takes_client_writes() {
    let (blue, mut green) = (any_record(BLUE), any_record(GREEN));
    kani::assume(sound(&blue, &green));
    let command = any_cutover_command();
    if let ClusterCommand::CutoverAuthorityReceived { epoch, .. } = &command {
        let given = blue.phase == CutoverPhase::Transferred
            && blue.authority_cluster_id.as_deref() == Some(GREEN)
            && blue.epoch == *epoch;
        kani::assume(given || *epoch <= green.epoch);
    }
    let before = green.epoch;
    let outcome = green.apply(command);
    assert!(sound(&blue, &green), "two clusters own authority");
    assert!(green.epoch >= before, "an epoch went back");
    kani::cover!(
        outcome.applied() && green.holds_client_write_authority(GREEN),
        "a command leaves the cluster writable"
    );
}

/// Where the induction starts: blue has authority, green's committed name says
/// so.
#[kani::proof]
#[kani::unwind(4)]
fn a_new_pair_of_clusters_starts_with_one_owner() {
    let mut green = CutoverAuthorityState::default();
    green.name(GREEN.to_string(), Some(BLUE.to_string()));
    assert!(sound(&CutoverAuthorityState::default(), &green));
}

/// Control, and `cutover_authority.inv-green-self-arm.cfg`: a recipient whose
/// log never named its donor arms itself into a second owner.
#[kani::proof]
#[kani::unwind(4)]
#[kani::should_panic]
fn must_fail_an_unnamed_recipient_owns_nothing() {
    let mut green = CutoverAuthorityState::default();
    green.apply(any_cutover_command());
    assert!(
        sound(&CutoverAuthorityState::default(), &green),
        "two clusters own authority"
    );
}

/// Nobody takes writes while authority is in transit, a node named for another
/// cluster never does, and one that awaits authority does not until its log
/// has recorded some.
#[kani::proof]
#[kani::unwind(4)]
fn a_node_takes_writes_only_on_its_own_clusters_authority() {
    let record = any_record(any_name());
    let name = any_name();
    let awaits = kani::any::<bool>().then(any_name);
    let (holds, relay) = Governor::cutover_authority_projection(&record, name, awaits);
    if holds {
        assert!(record.cluster_id.as_deref() == Some(name));
        assert!(!matches!(
            record.phase,
            CutoverPhase::Sealing | CutoverPhase::Sealed | CutoverPhase::Draining
        ));
        assert!(match record.authority_cluster_id.as_deref() {
            Some(authority) => authority == name,
            None => awaits.is_none(),
        });
    }
    assert!(!(holds && relay.is_some()));
}

/// The part of a log that is not applied yet: for each entry the mode it sets,
/// `None` when it is about something else.
const UNAPPLIED: usize = 3;

/// A leader goes by async only while nothing it has yet to apply returns to
/// sync: such an entry can commit at any moment.
#[kani::proof]
#[kani::unwind(5)]
#[kani::stub(std::hash::RandomState::new, no_hash_keys)]
fn async_ends_with_the_entry_that_returns_to_sync() {
    let (applied, modes): (_, [Option<bool>; UNAPPLIED]) = (kani::any(), kani::any());
    let len = kani::any_where(|len| *len <= UNAPPLIED);
    let state = ManuallyDrop::new(ClusterState {
        sync_replication_active: applied,
        ..Default::default()
    });
    let entries = ManuallyDrop::new(modes.map(|mode| LogEntry {
        index: kani::any(),
        term: kani::any(),
        leader_node_id: kani::any(),
        payload: mode.map_or(LogEntryPayload::Blank, |active| {
            LogEntryPayload::Normal(ClusterCommand::SetSyncMode { active })
        }),
    }));
    let returns = modes[..len].contains(&Some(true));
    let in_force = state.async_in_force(&entries[..len]);
    assert!(in_force == (applied == Some(false) && !returns));
    kani::cover!(in_force && len == UNAPPLIED, "other entries end nothing");
}

/// Which timelines may end in commits that only their leader has: the one being
/// `written`, unless sync is committed, and of those before it none newer than
/// `alone`.
///
/// Sync is committed by a primary on the newest claimed timeline, and only once
/// the standbys have all that it acknowledged alone (`hold_to_list` in
/// `reconciler/mod.rs`). So a return to it leaves nothing alone on `written`.
struct History {
    state: ClusterState,
    written: u32,
    alone: u32,
}

impl History {
    fn any_sound() -> Self {
        let mut history = Self {
            state: ClusterState {
                feature_level: FEATURE_LEVEL,
                sync_replication_active: kani::any(),
                timeline_claim: kani::any::<bool>().then(|| TimelineClaim {
                    term: kani::any(),
                    timeline: kani::any(),
                }),
                async_through: kani::any(),
                ..Default::default()
            },
            written: kani::any(),
            alone: kani::any(),
        };
        history.state.pg_upgrade.frozen = kani::any();
        kani::assume(history.sound());
        history
    }

    fn sound(&self) -> bool {
        let claim = self.state.timeline_claim;
        self.alone <= self.state.async_through
            && self.state.async_through < self.written
            && claim.is_none_or(|claim| claim.timeline == self.written)
    }

    fn may_end_alone(&self, timeline: u32) -> bool {
        let sync = self.state.sync_replication_active == Some(true);
        timeline <= self.alone || (timeline == self.written && !sync)
    }

    /// Whether a rewind counts what `timeline` ends in as acknowledged.
    fn counts(&self, timeline: u32) -> bool {
        timeline <= self.state.follow_terms().async_through
    }
}

/// Stands in for the one arm of `apply` that logs, which cannot be compiled
/// here. Reaching it fails the proof.
fn not_reached(_: &mut ClusterState, _: u32) -> CommandOutcome {
    panic!("a feature level was raised")
}

/// Whatever the log commits next, a rewind counts every timeline that may end in
/// commits only its leader has, and never the one being written under sync,
/// whose tail nobody was told of. The step of an induction over the log.
#[kani::proof]
#[kani::unwind(4)]
#[kani::stub(std::hash::RandomState::new, no_hash_keys)]
#[kani::stub(ClusterState::raise_feature_level, not_reached)]
fn a_timeline_that_may_end_alone_is_counted() {
    let mut history = History::any_sound();
    match kani::any::<Option<bool>>() {
        Some(true) => {
            let active = kani::any();
            history.state.apply(ClusterCommand::SetSyncMode { active });
        }
        Some(false) => {
            // A promotion claims past what it writes (`a_claim_is_a_new_timeline`).
            let timeline = kani::any_where(|timeline| *timeline > history.written);
            let term = kani::any();
            let claim = ClusterCommand::ClaimTimeline { term, timeline };
            let ends_alone = history.may_end_alone(history.written);
            assert!(history.state.apply(claim).applied());
            if ends_alone {
                history.alone = history.written;
            }
            history.written = timeline;
        }
        // A major upgrade swaps in a directory that starts over at timeline 1.
        None => {
            let swap = ClusterCommand::PgUpgradeServe {
                lineage: Some(kani::any()),
            };
            if history.state.pg_upgrade.frozen && history.state.apply(swap).applied() {
                (history.written, history.alone) = (1, 0);
            }
        }
    }
    assert!(history.sound(), "the record lags the timelines");
    let timeline: u32 = kani::any();
    assert!(!history.may_end_alone(timeline) || history.counts(timeline));
    let sync = history.state.sync_replication_active == Some(true);
    assert!(!sync || !history.counts(history.written));
}

/// Control: a return to sync clears the timeline being written, so one that is
/// committed before the standbys have what was acknowledged alone loses it.
#[kani::proof]
#[kani::unwind(4)]
#[kani::should_panic]
#[kani::stub(std::hash::RandomState::new, no_hash_keys)]
#[kani::stub(ClusterState::raise_feature_level, not_reached)]
fn must_fail_sync_may_return_before_the_standbys_have_it() {
    let mut history = History::any_sound();
    let ended_alone = history.may_end_alone(history.written);
    let active = true;
    history.state.apply(ClusterCommand::SetSyncMode { active });
    assert!(
        !ended_alone || history.counts(history.written),
        "commits only the leader has are not counted"
    );
}
