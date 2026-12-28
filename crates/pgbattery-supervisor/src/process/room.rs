//! What a clone takes, and whether each disk has room for it.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::os::unix::ffi::OsStringExt as _;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use pgbattery_core::{Error, Result};
use rustix::fs::{StatVfs, statvfs};

use super::disk::existing;
use super::spaces::{self, Space};
use super::{Supervisor, data_dir};

/// Each tablespace's number, its size, and in hex where it is, or nothing of one
/// that is within the data directory. The WAL is there too.
const SIZES_SQL: &str = "SELECT s.oid, pg_tablespace_size(s.oid) + CASE s.spcname \
     WHEN 'pg_default' THEN (SELECT sum(size) FROM pg_ls_waldir()) ELSE 0 END, \
     CASE WHEN place LIKE '/%' THEN encode(convert_to(place, getdatabaseencoding()), 'hex') END \
     FROM pg_tablespace AS s, pg_tablespace_location(s.oid) AS place;";

/// How long a server may take to say it: it asks the disk about every file.
const SIZES_BUDGET: Duration = Duration::from_mins(10);

/// The bytes in the data directory, and each tablespace elsewhere with its own.
fn parse_sizes(reply: &str) -> Option<(u64, Vec<(Space, u64)>)> {
    let (mut data, mut spaces) = (0_u64, Vec::new());
    for line in reply.lines() {
        let mut fields = line.split('|');
        let (oid, size, at) = (fields.next()?, fields.next()?, fields.next()?);
        let size: u64 = size.parse().ok()?;
        if at.is_empty() {
            data = data.saturating_add(size);
        } else {
            let at = PathBuf::from(OsString::from_vec(from_hex(at)?));
            let oid = oid.to_owned();
            spaces.push((Space { oid, at }, size));
        }
    }
    // No database is empty, so nothing was said.
    (data > 0).then_some((data, spaces))
}

pub(super) fn from_hex(hex: &str) -> Option<Vec<u8>> {
    let byte = |at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok();
    (0..hex.len()).step_by(2).map(byte).collect()
}

/// How many bytes `disk` has left; `None` if it does not say. Not every file
/// system in user space or on a network counts its blocks: it says that it has
/// none at all.
fn room_on(disk: &StatVfs) -> Option<u64> {
    (disk.f_blocks > 0).then(|| disk.f_bavail.saturating_mul(disk.f_frsize))
}

impl Supervisor {
    /// The tablespaces of `source`'s database, if there is room for a clone of
    /// it beside what is here.
    ///
    /// # Errors
    /// There is none, or `source` does not say how much it takes.
    pub(super) async fn spaces_with_room(&self, source: SocketAddr) -> Result<Vec<Space>> {
        let dir = &self.config.pg_data_dir;
        let says = self.query_peer_within(source, SIZES_SQL, SIZES_BUDGET);
        let says = says.await.as_deref().and_then(parse_sizes);
        let (data, elsewhere) =
            says.ok_or_else(|| Error::Postgres(format!("{source} does not say how large it is")))?;
        let (spaces, sizes): (Vec<_>, Vec<_>) = elsewhere.into_iter().unzip();
        if data_dir::holds_database(dir)? {
            let homes = spaces::homes(dir, &spaces)?;
            let mut places = vec![(dir.as_path(), data)];
            places.extend(homes.iter().map(PathBuf::as_path).zip(sizes));
            self.refuse_without_room(source, &places)?;
        }
        Ok(spaces)
    }

    /// Refuse what takes so many bytes in each of `places`, if the disk that some
    /// of them are on has fewer.
    fn refuse_without_room(&self, source: SocketAddr, places: &[(&Path, u64)]) -> Result<()> {
        let mut disks = BTreeMap::new();
        for (place, bytes) in places {
            let place = existing(place);
            let disk = std::fs::metadata(place)?.dev();
            let (_, needed) = disks.entry(disk).or_insert((place, 0_u64));
            *needed = needed.saturating_add(*bytes);
        }
        for (place, needed) in disks.into_values() {
            let disk = statvfs(place).map_err(std::io::Error::from)?;
            // Without an answer the clone finds out. What is here stays either way.
            if let Some(free) = room_on(&disk).filter(|free| *free <= needed) {
                metrics::counter!("pgbattery_clone_refused_no_room").increment(1);
                return Err(Error::Postgres(format!(
                    "NO ROOM to replace {}: a clone of {source} takes {needed} bytes on the disk \
                     of {}, and {free} are free. What is there stays, because it may be the last \
                     copy of an acknowledged write, and this node follows nobody until there is \
                     room",
                    self.config.pg_data_dir.display(),
                    place.display()
                )));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::super::fakes::supervisor_running;
    use super::*;

    #[test]
    fn a_tablespace_is_told_from_what_the_data_directory_holds() {
        // "/a b", and one within `pg_tblspc`, which has no place of its own.
        let reply = "1663|1000|\n1664|10|\n16384|300|2f612062\n16385|1|";
        let space = Space {
            oid: "16384".to_string(),
            at: "/a b".into(),
        };
        assert_eq!(parse_sizes(reply), Some((1_011, vec![(space, 300)])));
        for nothing in ["", "1663|", "1663||", "1663|1|2f6", "ERROR"] {
            assert_eq!(parse_sizes(nothing), None, "{nothing}");
        }
    }

    /// A node on such a disk could never be cloned.
    #[test]
    fn a_disk_that_counts_no_blocks_is_not_a_full_one() {
        let disk = |f_blocks, f_bavail| StatVfs {
            f_blocks,
            f_bavail,
            f_frsize: 4_096,
            ..statvfs("/").unwrap()
        };
        assert_eq!(room_on(&disk(0, 0)), None);
        assert_eq!(room_on(&disk(10, 0)), Some(0));
        assert_eq!(room_on(&disk(10, 3)), Some(12_288));
    }

    /// Each fits by itself, on the one disk that both are on.
    #[test]
    fn places_on_one_disk_share_its_room() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = supervisor_running(dir.path(), &[]);
        let source = "127.0.0.1:5434".parse().unwrap();
        let disk = statvfs(dir.path()).unwrap();
        // Others may write there meanwhile, but not half of it.
        let most = disk.f_bavail * disk.f_frsize / 4 * 3;
        let data = supervisor.config.pg_data_dir.as_path();
        let space = dir.path().join("not/there/yet");
        for alone in [data, &space] {
            let fits = supervisor.refuse_without_room(source, &[(alone, most)]);
            fits.unwrap();
        }
        let both = [(data, most), (space.as_path(), most)];
        let refused = supervisor.refuse_without_room(source, &both);
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("NO ROOM"), "{refused}");
    }
}
