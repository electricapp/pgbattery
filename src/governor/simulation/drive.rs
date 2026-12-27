//! The drive under one node's Raft store, byte by byte.
//!
//! redb runs on it unchanged. What the machine reads is kept apart from what
//! the platter holds: a write reaches the platter at the next sync, and a power
//! loss keeps any part of the writes since, sector by sector. Damage goes to
//! the platter alone, as it does under a page cache, so it shows once the power
//! has been off. Every choice comes from the seed.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use parking_lot::{Mutex, MutexGuard};
use rand::rngs::SmallRng;
use rand::{RngExt as _, SeedableRng as _};
use redb::{BackendError, StorageBackend};
use serde::{Deserialize, Serialize};

use super::history::History;

/// What a drive writes whole or not at all.
const SECTOR: usize = 512;
const PAGE: usize = 4_096;
/// How many syncs back a write can turn out never to have landed: past those a
/// clean stop makes, to what Raft wrote.
const REMEMBERED_SYNCS: usize = 12;

/// Damage to bytes that were synced, found when they are next read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) enum Damage {
    /// One bit changed at rest.
    Rot,
    /// A page the drive took and never wrote.
    LostWrite,
    /// A page it wrote the first sectors of.
    TornWrite,
    /// A page written in another's place; its own keeps what it held.
    MisdirectedWrite,
}

impl Damage {
    pub(super) const ALL: [Self; 4] = [
        Self::Rot,
        Self::LostWrite,
        Self::TornWrite,
        Self::MisdirectedWrite,
    ];
}

/// What the drive does wrong while it is used, once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) enum Glitch {
    /// A bit changes between the platter and the reader.
    FlippedRead,
    /// Another page answers.
    MisdirectedRead,
    FailedRead,
    /// The sync fails and what it covered is gone, though it still reads back.
    FailedSync,
}

/// One way in which a drive fails the store on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Harm {
    Damage(Damage),
    Glitch(Glitch),
}

impl Harm {
    pub(super) const ALL: [Self; 8] = [
        Self::Damage(Damage::Rot),
        Self::Damage(Damage::LostWrite),
        Self::Damage(Damage::TornWrite),
        Self::Damage(Damage::MisdirectedWrite),
        Self::Glitch(Glitch::FlippedRead),
        Self::Glitch(Glitch::MisdirectedRead),
        Self::Glitch(Glitch::FailedRead),
        Self::Glitch(Glitch::FailedSync),
    ];
}

/// How the process that has the file open ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Ending {
    /// It goes with the machine, in the middle of a write if it had one.
    PowerLoss,
    /// The page cache outlives it.
    Killed,
    CleanStop,
}

/// One page a sync wrote.
#[derive(Clone)]
struct Landed {
    at: usize,
    before: Vec<u8>,
    after: Vec<u8>,
}

impl Landed {
    /// The last sector the write changed.
    fn last_sector(&self) -> usize {
        let bytes = self.before.iter().zip(&self.after);
        let changed = bytes
            .enumerate()
            .filter(|(_, (before, after))| before != after);
        changed.map(|(at, _)| at / SECTOR).max().unwrap_or(0)
    }
}

/// The file's bytes, in the page cache and on the platter.
#[derive(Clone, Default)]
struct Bytes {
    /// What the running machine reads.
    cached: Vec<u8>,
    durable: Vec<u8>,
    /// Writes since the last sync, oldest first.
    unsynced: Vec<(usize, Vec<u8>)>,
    /// What the last syncs wrote, oldest first.
    landed: Vec<Vec<Landed>>,
}

struct Platter {
    rng: SmallRng,
    bytes: Bytes,
    /// The boot whose file works. One from before fails, so that dropping it
    /// writes nothing.
    boot: u64,
    /// The bytes as each sync since [`Drive::watch`] began.
    watched: Option<Vec<Bytes>>,
    /// Goes off after this many more operations it could.
    glitch: Option<(Glitch, u32)>,
    full: bool,
    /// Syncs return, and leave what they cover to the page cache.
    holds_syncs: bool,
    /// Nobody hears of a sync that failed.
    hides_failed_syncs: bool,
    /// Operations that went wrong.
    errors: usize,
    history: History,
}

/// A drive, which outlives every boot of its host.
#[derive(Clone)]
pub(super) struct Drive(Arc<Mutex<Platter>>);

/// The store's file as one boot has it open.
pub(super) struct OpenFile {
    drive: Drive,
    boot: u64,
}

impl std::fmt::Debug for OpenFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenFile")
            .field("boot", &self.boot)
            .finish_non_exhaustive()
    }
}

impl Drive {
    pub(super) fn new(seed: u64, history: History) -> Self {
        Self(Arc::new(Mutex::new(Platter {
            rng: SmallRng::seed_from_u64(seed),
            bytes: Bytes::default(),
            boot: 0,
            watched: None,
            glitch: None,
            full: false,
            holds_syncs: false,
            hides_failed_syncs: false,
            errors: 0,
            history,
        })))
    }

    /// Open the file. One opened before stops working.
    pub(super) fn open(&self) -> OpenFile {
        let mut platter = self.0.lock();
        platter.boot += 1;
        platter.holds_syncs = false;
        OpenFile {
            drive: self.clone(),
            boot: platter.boot,
        }
    }

    /// The process is killed: its file stops working, and the page cache stays.
    pub(super) fn abandon(&self) {
        self.0.lock().boot += 1;
    }

    /// From here on a power loss may turn out to have come sooner.
    pub(super) fn watch(&self) {
        self.0.lock().watched = Some(Vec::new());
    }

    /// The power is gone, and with it the page cache. If the drive was watched
    /// it went at any of the syncs since; true when it went after the last.
    pub(super) fn lose_power(&self) -> bool {
        let mut platter = self.0.lock();
        platter.boot += 1;
        let mut syncs = platter.watched.take().unwrap_or_default();
        let at = platter.rng.random_range(0..=syncs.len());
        let caught = at < syncs.len();
        if caught {
            platter.bytes = syncs.swap_remove(at);
        }
        platter.settle_unsynced();
        !caught
    }

    /// Damage bytes that were synced. False when nothing changed.
    pub(super) fn damage(&self, damage: Damage) -> bool {
        let mut platter = self.0.lock();
        let changed = platter.damage(damage);
        if changed {
            platter.history.reached(Harm::Damage(damage));
        }
        changed
    }

    /// `glitch` on the operation after the next `after`.
    pub(super) fn arm(&self, glitch: Glitch, after: u32) {
        self.0.lock().glitch = Some((glitch, after));
    }

    pub(super) fn disarm(&self) {
        self.0.lock().glitch = None;
    }

    /// Whether the next write may go wrong.
    pub(super) fn may_fail(&self) -> bool {
        let platter = self.0.lock();
        platter.full || platter.glitch.is_some()
    }

    pub(super) fn set_full(&self, full: bool) {
        self.0.lock().full = full;
    }

    /// Let syncs return without syncing, or make up for them now.
    pub(super) fn hold_syncs(&self, hold: bool) {
        let mut platter = self.0.lock();
        platter.holds_syncs = hold;
        if !hold {
            platter.sync();
        }
    }

    pub(super) fn hide_failed_syncs(&self) {
        self.0.lock().hides_failed_syncs = true;
    }

    /// How many syncs there were since [`Self::watch`].
    pub(super) fn syncs(&self) -> usize {
        self.0.lock().watched.as_ref().map_or(0, Vec::len)
    }

    /// How many operations went wrong.
    pub(super) fn errors(&self) -> usize {
        self.0.lock().errors
    }

    /// The transactions that redb's two commit slots are of, as a machine that
    /// runs reads them.
    pub(super) fn slots(&self) -> [u64; 2] {
        let header = &self.0.lock().bytes.cached;
        [168, 296].map(|at| u64::from_le_bytes(header[at..at + 8].try_into().unwrap()))
    }

    /// The same bytes on another drive, with the bit `bit` places in changed.
    pub(super) fn flipped(&self, bit: usize) -> Self {
        let flipped = Self::new(0, History::default());
        let mut bytes = self.0.lock().bytes.durable.clone();
        bytes[bit / 8] ^= 1 << (bit % 8);
        flipped.0.lock().bytes = Bytes {
            cached: bytes.clone(),
            durable: bytes,
            ..Bytes::default()
        };
        flipped
    }
}

impl Platter {
    /// What the platter holds of the writes since the last sync: of each
    /// sector, any version it was given or the one it had.
    fn settle_unsynced(&mut self) {
        let Bytes {
            cached,
            durable,
            unsynced,
            ..
        } = &mut self.bytes;
        let mut versions: BTreeMap<usize, Vec<Vec<u8>>> = BTreeMap::new();
        let mut written = durable.clone();
        for (at, data) in std::mem::take(unsynced) {
            let end = at + data.len();
            written.resize(written.len().max(end), 0);
            written[at..end].copy_from_slice(&data);
            for sector in at / SECTOR..end.div_ceil(SECTOR) {
                let at = sector * SECTOR;
                let version = written[at..written.len().min(at + SECTOR)].to_vec();
                versions.entry(at).or_default().push(version);
            }
        }
        // The length is metadata of its own, and lands or does not.
        if cached.len() != durable.len() && self.rng.random_bool(0.5) {
            durable.resize(cached.len(), 0);
        }
        for (at, versions) in versions {
            let landed = self.rng.random_range(0..=versions.len());
            if let Some(version) = landed.checked_sub(1).map(|landed| &versions[landed])
                && let Some(place) = durable.get_mut(at..at + version.len())
            {
                place.copy_from_slice(version);
            }
        }
        cached.clone_from(durable);
    }

    fn sync(&mut self) {
        if let Some(watched) = &mut self.watched {
            watched.push(self.bytes.clone());
        }
        let Bytes {
            cached,
            durable,
            unsynced,
            landed,
        } = &mut self.bytes;
        durable.resize(cached.len(), 0);
        let mut before: BTreeMap<usize, Vec<u8>> = BTreeMap::new();
        for (at, data) in std::mem::take(unsynced) {
            let end = at + data.len();
            for page in at / PAGE..end.div_ceil(PAGE) {
                let at = page * PAGE;
                before
                    .entry(at)
                    .or_insert_with(|| durable[at..durable.len().min(at + PAGE)].to_vec());
            }
            durable[at..end].copy_from_slice(&data);
        }
        let pages = before.into_iter().map(|(at, before)| Landed {
            at,
            after: durable[at..at + before.len()].to_vec(),
            before,
        });
        landed.push(pages.filter(|page| page.before != page.after).collect());
        if landed.len() > REMEMBERED_SYNCS {
            landed.remove(0);
        }
    }

    fn damage(&mut self, damage: Damage) -> bool {
        let Bytes {
            cached,
            durable,
            landed,
            ..
        } = &mut self.bytes;
        // A page written again since is as good as new, and one whose first
        // sector says it all cannot be torn.
        let standing: Vec<&Landed> = landed
            .iter()
            .flatten()
            .filter(|page| durable.get(page.at..page.at + page.after.len()) == Some(&*page.after))
            .filter(|page| damage != Damage::TornWrite || page.last_sector() > 0)
            .collect();
        if standing.is_empty() {
            return false;
        }
        let was = durable.clone();
        let page = standing[self.rng.random_range(0..standing.len())];
        let place = page.at..page.at + page.after.len();
        match damage {
            Damage::Rot => {
                // In what the write said: a page is mostly what it was.
                let said: Vec<usize> = place
                    .filter(|at| page.before[at - page.at] != was[*at])
                    .collect();
                let at = said[self.rng.random_range(0..said.len())];
                durable[at] ^= 1 << self.rng.random_range(0..8);
            }
            Damage::LostWrite => durable[place].copy_from_slice(&page.before),
            Damage::TornWrite => {
                let torn = SECTOR * self.rng.random_range(1..=page.last_sector());
                durable[page.at + torn..place.end].copy_from_slice(&page.before[torn..]);
            }
            Damage::MisdirectedWrite => {
                durable[place].copy_from_slice(&page.before);
                let pages = durable.len() / PAGE;
                let elsewhere = PAGE * self.rng.random_range(0..pages);
                durable[elsewhere..elsewhere + page.after.len()].copy_from_slice(&page.after);
            }
        }
        cached.clone_from(durable);
        *durable != was
    }

    /// The armed glitch, if it is one of `these` and goes off now.
    fn goes_wrong(&mut self, these: &[Glitch]) -> Option<Glitch> {
        let (glitch, left) = self.glitch.filter(|(glitch, _)| these.contains(glitch))?;
        self.glitch = left.checked_sub(1).map(|left| (glitch, left));
        if self.glitch.is_some() {
            return None;
        }
        self.errors += 1;
        self.history.reached(Harm::Glitch(glitch));
        Some(glitch)
    }
}

fn index(offset: u64) -> usize {
    usize::try_from(offset).unwrap()
}

fn failed(what: &str) -> BackendError {
    io::Error::other(format!("simulated: {what}")).into()
}

fn out_of_space() -> BackendError {
    io::Error::from(io::ErrorKind::StorageFull).into()
}

fn past_the_end() -> BackendError {
    io::Error::from(io::ErrorKind::UnexpectedEof).into()
}

impl OpenFile {
    fn platter(&self) -> Result<MutexGuard<'_, Platter>, BackendError> {
        let platter = self.drive.0.lock();
        if platter.boot == self.boot {
            Ok(platter)
        } else {
            Err(failed("a file of another boot"))
        }
    }
}

impl StorageBackend for OpenFile {
    fn len(&self) -> Result<u64, BackendError> {
        Ok(self.platter()?.bytes.cached.len() as u64)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        let mut platter = self.platter()?;
        for (page, out) in out.chunks_mut(PAGE).enumerate() {
            let glitch = platter.goes_wrong(&[
                Glitch::FlippedRead,
                Glitch::MisdirectedRead,
                Glitch::FailedRead,
            ]);
            if glitch == Some(Glitch::FailedRead) {
                return Err(failed("read error"));
            }
            let at = if glitch == Some(Glitch::MisdirectedRead) {
                let places = (platter.bytes.cached.len() - out.len()) / PAGE;
                PAGE * platter.rng.random_range(0..=places)
            } else {
                index(offset) + page * PAGE
            };
            let bytes = platter.bytes.cached.get(at..at + out.len());
            out.copy_from_slice(bytes.ok_or_else(past_the_end)?);
            if glitch == Some(Glitch::FlippedRead) {
                let bit = platter.rng.random_range(0..out.len() * 8);
                out[bit / 8] ^= 1 << (bit % 8);
            }
        }
        Ok(())
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        let mut platter = self.platter()?;
        let len = index(len);
        if platter.full && len > platter.bytes.cached.len() {
            platter.errors += 1;
            return Err(out_of_space());
        }
        let bytes = &mut platter.bytes;
        bytes.cached.resize(len, 0);
        bytes.unsynced.retain(|(at, data)| at + data.len() <= len);
        Ok(())
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        let mut platter = self.platter()?;
        if platter.goes_wrong(&[Glitch::FailedSync]).is_some() {
            platter.bytes.unsynced.clear();
            let unseen = platter.hides_failed_syncs.then_some(());
            return unseen.ok_or_else(|| failed("sync error"));
        }
        if !platter.holds_syncs {
            platter.sync();
        }
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        let mut platter = self.platter()?;
        if platter.full {
            platter.errors += 1;
            return Err(out_of_space());
        }
        let at = index(offset);
        let place = platter.bytes.cached.get_mut(at..at + data.len());
        place.ok_or_else(past_the_end)?.copy_from_slice(data);
        platter.bytes.unsynced.push((at, data.to_vec()));
        Ok(())
    }
}
