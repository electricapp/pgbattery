//! The production Raft store against every way a drive can fail it, one at a
//! time and without a cluster around it.

use rand::rngs::SmallRng;
use rand::{RngExt as _, SeedableRng as _};

use super::drive::{Damage, Drive, Ending, Glitch, Harm};
use super::history::History;
use super::raft_store::{Contents, Owed};
use crate::error::Result;
use crate::governor::storage::{
    Disk, LastAppliedState, LocalStoredMembership, LogEntry, LogEntryPayload, PurgedLogId,
    RedbLogStorage, SnapshotMeta, Transaction, Vote,
};

/// Runs a transaction where it is called: these tests have no runtime.
#[derive(Debug)]
struct Inline;

impl Disk for Inline {
    fn run(&self, transaction: Transaction) {
        transaction();
    }
}

fn open(drive: &Drive) -> Result<RedbLogStorage> {
    RedbLogStorage::on(Inline, &RedbLogStorage::builder(), drive.open())
}

/// One write of the kinds Raft makes, drawn against what the store holds.
fn write(store: &RedbLogStorage, rng: &mut SmallRng, term: u64) -> Result<()> {
    let last = store.last_entry()?.map_or(term, |entry| entry.index);
    let purged = store.load_last_purged()?;
    let first = purged.map_or(0, |purged| purged.index).min(last);
    let applied = LastAppliedState {
        last_applied_term: Some(term),
        last_applied_index: Some(last),
        last_applied_leader_node_id: 1,
    };
    match rng.random_range(0..10) {
        0..3 => store.save_vote(&Vote {
            term,
            voted_for: Some(rng.random_range(1..=3)),
            committed: rng.random_bool(0.5),
        }),
        3..6 => {
            let entries = (1..=rng.random_range(1..6)).map(|step| LogEntry {
                index: last + step,
                term,
                leader_node_id: 1,
                payload: LogEntryPayload::Blank,
            });
            store.append_entries(&entries.collect::<Vec<_>>())
        }
        6 => store.delete_from(rng.random_range(first..=last)),
        7 => store.delete_up_to(&PurgedLogId {
            term,
            leader_node_id: 1,
            index: rng.random_range(first..=last),
        }),
        8 => store.save_last_applied(&applied),
        _ => {
            let membership = LocalStoredMembership {
                log_id_index: Some(1),
                log_id_term: Some(1),
                log_id_leader_node_id: 1,
                configs: vec![vec![1, 2, 3]],
                nodes: vec![(1, "10.0.0.1:5433".to_string())],
            };
            let meta = SnapshotMeta {
                last_applied: applied,
                membership,
            };
            let size = rng.random_range(100..20_000);
            let data: Vec<u8> = (0..size).map(|_| rng.random()).collect();
            store.save_installed_snapshot(&meta, &data)
        }
    }
}

const ENDINGS: [Ending; 3] = [Ending::PowerLoss, Ending::Killed, Ending::CleanStop];

/// A drive whose store took some writes and ended, and what it owes.
fn ended(rng: &mut SmallRng, ending: Ending) -> (Drive, Owed) {
    let drive = Drive::new(rng.random(), History::default());
    let store = open(&drive).unwrap();
    for term in 1..rng.random_range(3..40) {
        write(&store, rng, term).unwrap();
    }
    let mut allowed = vec![Contents::of(&store).unwrap()];
    match ending {
        Ending::PowerLoss => {
            drive.watch();
            write(&store, rng, 100).unwrap();
            allowed.push(Contents::of(&store).unwrap());
            if drive.lose_power() {
                allowed.remove(0);
            }
        }
        Ending::Killed => drive.abandon(),
        Ending::CleanStop => {}
    }
    drop(store);
    drive.lose_power();
    (drive, Owed::OneOf(allowed))
}

/// Whether the store opens and answers. Panics on an answer it does not owe.
fn answers(drive: &Drive, owed: &Owed, what: &str) -> bool {
    let read = open(drive).and_then(|store| Contents::of(&store));
    let broken = read.as_ref().map_or(None, |read| owed.broken_by(read));
    assert_eq!(broken, None, "{what}");
    read.is_ok()
}

/// Every harm, after every ending: the store refuses or tells the truth. One
/// that refuses what passes opens the next time, and one that refuses damage
/// refuses it every time. A glitch lands in the open, or in the reads after it.
#[test]
fn a_store_that_opens_answers_with_what_it_acknowledged() {
    for harm in Harm::ALL {
        let (mut bitten, mut refused) = (0, 0);
        for (seed, ending) in (0..90).zip(ENDINGS.into_iter().cycle()) {
            let what = format!("{harm:?} after {ending:?}, seed {seed}");
            let mut rng = SmallRng::seed_from_u64(seed);
            let (drive, owed) = ended(&mut rng, ending);
            let damaged = match harm {
                Harm::Damage(damage) => drive.damage(damage),
                Harm::Glitch(glitch) => {
                    drive.arm(glitch, rng.random_range(0..12));
                    false
                }
            };
            let answered = answers(&drive, &owed, &what);
            if !damaged && drive.errors() == 0 {
                continue;
            }
            bitten += 1;
            refused += usize::from(!answered);
            drive.disarm();
            assert_eq!(
                answers(&drive, &owed, &what),
                answered || !damaged,
                "{what}, opened once more"
            );
        }
        println!("{harm:?}: bit {bitten} times, refused {refused}");
        assert!(bitten > 30, "{harm:?} bit {bitten} times");
        assert!(refused > 0, "no store ever refused {harm:?}");
    }
}

/// A store on whose drive a sync failed in the middle of a write, and what it
/// held before that. The first of a write's two commits may have landed by then,
/// or be in the page cache only, and the store answers with it.
fn half_written(rng: &mut SmallRng) -> (Drive, RedbLogStorage, Contents) {
    let drive = Drive::new(rng.random(), History::default());
    let store = open(&drive).unwrap();
    for term in 1..rng.random_range(3..20) {
        write(&store, rng, term).unwrap();
    }
    drive.arm(Glitch::FailedSync, rng.random_range(0..12));
    let mut term = 20;
    loop {
        let before = Contents::of(&store).unwrap();
        if write(&store, rng, term).is_err() {
            return (drive, store, before);
        }
        term += 1;
    }
}

/// The process ends, or its server does cleanly, and the power goes, over damage
/// or none. Says whether there was any.
fn goes_dark(drive: &Drive, store: RedbLogStorage, rng: &mut SmallRng) -> String {
    if rng.random_bool(0.5) {
        drive.abandon();
    }
    drop(store);
    let damage = Damage::ALL.get(rng.random_range(0..=Damage::ALL.len()));
    let damaged = damage.is_some_and(|damage| drive.damage(*damage));
    drive.lose_power();
    format!("{damage:?}, {damaged}")
}

/// A write that failed was acknowledged to nobody. What the store answers of it
/// is in one commit slot, and damage takes it back. So nobody may act on what a
/// store answers after an error, and none does before the node has restarted.
#[test]
fn a_write_that_failed_is_owed_to_nobody() {
    let mut taken_back = 0;
    for seed in 0..1_500 {
        let mut rng = SmallRng::seed_from_u64(seed);
        let (drive, store, before) = half_written(&mut rng);
        let answered = Contents::of(&store).unwrap();
        let what = format!("{}, seed {seed}", goes_dark(&drive, store, &mut rng));
        let owed = Owed::About(before);
        if answers(&drive, &owed, &what) {
            let read = Contents::of(&open(&drive).unwrap()).unwrap();
            taken_back += usize::from(read != answered);
        }
    }
    println!("{taken_back} taken back");
    assert!(taken_back > 0, "nothing took back what a failed write left");
}

/// The check this rests on, taken away: a store that does not hear of a failed
/// sync acknowledges half a write.
#[test]
fn a_failed_sync_that_goes_unseen_is_caught() {
    let caught = (0..1_500).find_map(|seed| {
        let mut rng = SmallRng::seed_from_u64(seed);
        let drive = Drive::new(rng.random(), History::default());
        drive.hide_failed_syncs();
        let store = open(&drive).unwrap();
        drive.arm(Glitch::FailedSync, rng.random_range(0..40));
        for term in 1..40 {
            if drive.errors() == 0 {
                write(&store, &mut rng, term).unwrap();
            }
        }
        let acknowledged = Contents::of(&store).unwrap();
        goes_dark(&drive, store, &mut rng);
        let read = open(&drive).and_then(|store| Contents::of(&store)).ok()?;
        Some((seed, Owed::OneOf(vec![acknowledged]).broken_by(&read)?))
    });
    println!("{caught:?}");
    assert!(caught.is_some(), "no store answered without half a write");
}

/// The next process finds that half write, and may find it in the page cache
/// only, where a kernel holds for clean what never reached the platter. Raft
/// goes by it at once, and writes a vote no second time that it has already. So
/// a store owes what it answers as it opens, though nothing is written after.
///
/// An open makes two commits of its own. So both slots name what it found, and
/// none what was there before. If the platter lacks some of that, neither passes
/// its checksums, and the store refuses.
#[test]
fn a_store_owes_what_it_answers_as_it_opens() {
    let (mut found, mut kept, mut refused) = (0, 0, 0);
    for seed in 0..6_000 {
        let mut rng = SmallRng::seed_from_u64(seed);
        let (drive, store, before) = half_written(&mut rng);
        drive.abandon();
        drop(store);
        let newest = drive.slots().into_iter().max();
        let store = open(&drive).unwrap();
        let slots = drive.slots();
        assert!(
            slots.into_iter().min() > newest,
            "{slots:?} after {newest:?}"
        );
        let mut held = Contents::of(&store).unwrap();
        let (is_found, writes) = (held != before, rng.random_range(0..=2));
        for term in 40..40 + writes {
            write(&store, &mut rng, term).unwrap();
            held = Contents::of(&store).unwrap();
        }
        let what = goes_dark(&drive, store, &mut rng);
        let what = format!("{writes} writes, {what}, seed {seed}");
        let answered = answers(&drive, &Owed::OneOf(vec![held]), &what);
        if is_found && writes == 0 {
            found += 1;
            kept += usize::from(answered);
            refused += usize::from(!answered);
        }
    }
    println!("{found} found half a write and wrote nothing: {kept} kept it, {refused} refused");
    assert!(kept > 0 && refused > 0);
}

/// The check this rests on, taken away: redb opens a store that was closed
/// cleanly as it finds it. Not a bug planted in the cluster, since redb aborts
/// the process on some of what a node would go on to do with such a store.
#[test]
fn a_store_that_opens_unchecked_is_caught() {
    let caught = (0..90).find_map(|seed| {
        let mut rng = SmallRng::seed_from_u64(seed);
        let (drive, owed) = ended(&mut rng, Ending::CleanStop);
        drive.damage(Damage::LostWrite);
        let store = RedbLogStorage::on(Inline, &redb::Builder::new(), drive.open()).ok()?;
        let read = Contents::of(&store).ok()?;
        Some((seed, owed.broken_by(&read)?))
    });
    println!("{caught:?}");
    assert!(caught.is_some(), "no store answered with a lost write");
}

/// The commit header by the bit: which of two commits is the newest is there,
/// and no checksum covers it.
#[test]
fn no_flipped_bit_of_the_header_brings_back_an_older_store() {
    const HEADER: usize = 320;
    for ending in ENDINGS {
        let (drive, owed) = ended(&mut SmallRng::seed_from_u64(7), ending);
        for bit in 0..HEADER * 8 {
            let what = format!("bit {} of byte {} after {ending:?}", bit % 8, bit / 8);
            answers(&drive.flipped(bit), &owed, &what);
        }
    }
}

/// Raft waits for these: one for the write, one to have it in both of redb's
/// commit slots.
#[test]
fn a_vote_and_an_append_cost_two_syncs_each() {
    let drive = Drive::new(0, History::default());
    let store = open(&drive).unwrap();
    drive.watch();
    store.save_vote(&Vote::default()).unwrap();
    assert_eq!(drive.syncs(), 2);
    let entry = LogEntry {
        index: 1,
        term: 1,
        leader_node_id: 1,
        payload: LogEntryPayload::Blank,
    };
    store.append_entries(&[entry]).unwrap();
    assert_eq!(drive.syncs(), 4);
}

/// A first start that loses power leaves a file the next start makes a store
/// of, or refuses: never one that passes for a store with something in it.
#[test]
fn a_power_loss_while_the_store_is_made_leaves_none_or_an_empty_one() {
    let mut refused = 0;
    for seed in 0..100 {
        let drive = Drive::new(seed, History::default());
        drive.watch();
        let store = open(&drive).unwrap();
        let empty = Contents::of(&store).unwrap();
        drive.lose_power();
        drop(store);
        match open(&drive) {
            Ok(store) => assert_eq!(Contents::of(&store).unwrap(), empty, "seed {seed}"),
            Err(_) => refused += 1,
        }
    }
    println!("{refused} of 100 first starts cut short were refused");
}

/// Without a fault, a power loss at any sync of any write costs nothing.
#[test]
fn a_power_loss_costs_the_store_nothing() {
    for seed in 0..200 {
        let mut rng = SmallRng::seed_from_u64(seed);
        let (drive, owed) = ended(&mut rng, Ending::PowerLoss);
        assert!(answers(&drive, &owed, &format!("seed {seed}")), "{seed}");
    }
}
