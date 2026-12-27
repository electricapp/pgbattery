//! Whether PGDATA holds a database, and putting another in its place.
//!
//! The one that is there may be the last copy of an acknowledged write but the
//! leader's. So the new one is written beside it, and one rename says that it is
//! whole. Until then the old one is as it was, and from then on every start goes
//! on putting the new one in place, however often it is cut short.
//!
//! `initdb` works file by file, and so does a recursive delete. A directory
//! without `PG_VERSION` holds no database, whatever else is in it.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use pgbattery_core::{Error, Result};

use super::disk::{entries, make_dir, remove, rename, sync};
use super::spaces::{self, Space};

pub(super) const VERSION: &str = "PG_VERSION";
/// `PG_VERSION` of a database that a rewind left half done.
pub(super) const VERSION_ASIDE: &str = ".pgbattery-version-aside";
/// How the directory a new database is written in begins: inside PGDATA, which
/// is often a mount of its own, so that moving it into place is a rename. No
/// two are called the same, since a program that outlived its process may
/// still write to the last one.
const INCOMING: &str = ".pgbattery-incoming-";
/// The new database once it is whole, with the old one still around it.
const WHOLE: &str = ".pgbattery-whole";
/// What is yet to be moved of it, once the old one is gone.
const PLACING: &str = ".pgbattery-placing";

/// Whether `dir` holds a database, be it one that has yet to be put in place.
///
/// # Errors
/// The directory could not be read. That is no evidence of an empty one, which
/// a clone would replace.
pub fn holds_database(dir: &Path) -> io::Result<bool> {
    Ok(dir.join(VERSION).try_exists()? || is_committed(dir)?)
}

/// Whether a new database is whole in `dir` and has yet to be put in place.
///
/// # Errors
/// The directory could not be read.
pub(super) fn is_committed(dir: &Path) -> io::Result<bool> {
    Ok(dir.join(WHOLE).try_exists()? || dir.join(PLACING).try_exists()?)
}

/// Where the control file is of the database that `dir` holds, or is to hold
/// once [`complete`] is through; `None` without one.
pub(super) fn with_control_file(dir: &Path) -> Option<PathBuf> {
    let places = [dir.join(WHOLE), dir.join(PLACING), dir.to_path_buf()];
    let mut places = places.into_iter();
    places.find(|place| place.join("global/pg_control").exists())
}

/// Whether there is nothing in `dir`, or no `dir`. One with a new database on
/// its way is not empty.
pub(crate) fn is_empty(dir: &Path) -> bool {
    match fs::read_dir(dir) {
        Ok(mut entries) => entries.next().is_none(),
        Err(e) => e.kind() == io::ErrorKind::NotFound,
    }
}

/// Say that what is in `dir` is no database any more. Its files stay until
/// another is in place.
///
/// # Errors
/// It could not be said, and the directory may still pass for one.
pub fn give_up(dir: &Path) -> io::Result<()> {
    if dir.join(VERSION).try_exists()? {
        fs::rename(dir.join(VERSION), dir.join(VERSION_ASIDE))?;
        sync(dir)?;
    }
    Ok(())
}

/// The empty directories that a new database is written in.
#[derive(Debug)]
pub(super) struct Incoming {
    pub(super) dir: PathBuf,
    /// Where the source has each tablespace, and the directory for it here.
    pub(super) spaces: Vec<(PathBuf, PathBuf)>,
}

/// Make empty directories to write a new database with `spaces` in, whole and
/// synced. What `dir` holds stays, and so does what it has elsewhere.
///
/// # Errors
/// They could not be made.
pub(super) async fn begin(dir: &Path, spaces: Vec<Space>) -> Result<Incoming> {
    on_disk(dir, move |dir| make(dir, &spaces)).await
}

fn make(dir: &Path, spaces: &[Space]) -> io::Result<Incoming> {
    make_dir(dir)?;
    place(dir)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.map_err(io::Error::other)?.as_nanos();
    let spaces = spaces::make(dir, spaces, now)?;
    let dir = dir.join(format!("{INCOMING}{now}"));
    make_dir(&dir)?;
    Ok(Incoming { dir, spaces })
}

/// Remove what is there of a database that never was whole: it takes the room
/// of the one that stays, and of whatever else is on its disk.
///
/// # Errors
/// Some of it could not be removed. The next clone tries again.
pub async fn abandon(dir: &Path) -> Result<()> {
    on_disk(dir, unmake).await
}

fn unmake(dir: &Path) -> io::Result<()> {
    // Once it is whole, nothing of it is to go.
    if dir.try_exists()? && !is_committed(dir)? {
        remove_incoming(dir)?;
    }
    Ok(())
}

/// The database in `incoming`, which [`begin`] named, is whole, and replaces
/// what `dir` holds.
///
/// # Errors
/// It may not have been said. The next [`complete`] goes by what is there.
pub(super) async fn commit(dir: &Path, incoming: &Path) -> Result<()> {
    let incoming = incoming.to_path_buf();
    on_disk(dir, move |dir| say_whole(dir, &incoming)).await
}

fn say_whole(dir: &Path, incoming: &Path) -> io::Result<()> {
    sync(incoming)?;
    rename(incoming, &dir.join(WHOLE))?;
    sync(dir)
}

/// Put a committed database in place, going on from wherever that was cut
/// short, and remove what is left of one that never was whole. No server may
/// run in `dir`.
///
/// # Errors
/// It is still not done.
pub(super) async fn complete(dir: &Path) -> Result<()> {
    on_disk(dir, |dir| {
        if dir.try_exists()? {
            place(dir)?;
        }
        Ok(())
    })
    .await
}

/// `dir` itself stays, since a volume may be mounted there. Each step may be
/// the last before a power cut, and is taken again after one: whatever is
/// around [`WHOLE`] is old, and whatever is around [`PLACING`] is new.
fn place(dir: &Path) -> io::Result<()> {
    let (whole, placing) = (dir.join(WHOLE), dir.join(PLACING));
    if whole.try_exists()? {
        spaces::remove_old(dir)?;
        for entry in entries(dir)? {
            if entry != whole && !spaces::is_beside(&entry) {
                remove(&entry)?;
            }
        }
        sync(dir)?;
        rename(&whole, &placing)?;
        sync(dir)?;
    }
    if placing.try_exists()? {
        for entry in entries(&placing)? {
            let name = entry.strip_prefix(&placing).map_err(io::Error::other)?;
            rename(&entry, &dir.join(name))?;
        }
        sync(dir)?;
        spaces::place(dir)?;
        remove(&placing)?;
        sync(dir)?;
    }
    remove_incoming(dir)
}

/// Remove what [`begin`] made, with no new database committed or all of it in
/// place.
fn remove_incoming(dir: &Path) -> io::Result<()> {
    spaces::collect(dir)?;
    for entry in entries(dir)? {
        let name = entry.file_name().unwrap_or_default();
        if name.to_string_lossy().starts_with(INCOMING) {
            remove(&entry)?;
        }
    }
    Ok(())
}

/// Off the runtime's threads: a PGDATA can hold gigabytes, and unlinking them
/// there would stall the lease tick.
async fn on_disk<T: Send + 'static>(
    dir: &Path,
    work: impl FnOnce(&Path) -> io::Result<T> + Send + 'static,
) -> Result<T> {
    let owned = dir.to_path_buf();
    tokio::task::spawn_blocking(move || work(&owned))
        .await
        .map_err(|e| Error::Postgres(format!("data directory task failed: {e}")))?
        .map_err(|e| Error::Postgres(format!("could not replace {}: {e}", dir.display())))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::cell::Cell;
    use std::collections::BTreeMap;

    use super::super::disk::cuts::cut;
    use super::super::disk::symlink;
    use super::*;

    /// A database whose one table holds `rows`.
    fn write_database(dir: &Path, rows: &str) {
        fs::write(dir.join(VERSION), "18\n").unwrap();
        fs::create_dir(dir.join("base")).unwrap();
        fs::write(dir.join("base/1"), rows).unwrap();
    }

    /// `dir` holds one database and nothing else; its rows.
    fn rows(dir: &Path) -> String {
        assert!(holds_database(dir).unwrap());
        let mut there = entries(dir).unwrap();
        there.sort();
        assert_eq!(there, [dir.join(VERSION), dir.join("base")]);
        fs::read_to_string(dir.join("base/1")).unwrap()
    }

    #[tokio::test]
    async fn a_new_database_replaces_the_old_one_and_all_that_was_there() {
        let dir = tempfile::tempdir().unwrap();
        write_database(dir.path(), "old");
        fs::write(dir.path().join("stray"), "").unwrap();
        let incoming = begin(dir.path(), Vec::new()).await.unwrap().dir;
        write_database(&incoming, "new");
        commit(dir.path(), &incoming).await.unwrap();
        complete(dir.path()).await.unwrap();
        assert_eq!(rows(dir.path()), "new");
    }

    /// Whether the copy failed, or the process died in it.
    #[tokio::test]
    async fn a_new_database_that_never_was_whole_leaves_the_old_one() {
        for died in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            write_database(dir.path(), "old");
            let incoming = begin(dir.path(), Vec::new()).await.unwrap().dir;
            write_database(&incoming, "half");
            assert_eq!(entries(dir.path()).unwrap().len(), 3);
            if died {
                complete(dir.path()).await.unwrap();
            } else {
                abandon(dir.path()).await.unwrap();
            }
            assert_eq!(rows(dir.path()), "old");
        }
    }

    /// A machine whose data directory is reached by a link, on a volume of its
    /// own, and holds a database with tablespaces.
    struct Machine {
        root: tempfile::TempDir,
        dir: PathBuf,
        /// Whether the new database was whole.
        whole: Cell<bool>,
    }

    impl Machine {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("data");
            fs::create_dir_all(root.path().join("volume/data")).unwrap();
            symlink(&root.path().join("volume/data"), &dir).unwrap();
            let machine = Self {
                root,
                dir,
                whole: Cell::new(false),
            };
            let old = [
                ("1", "disk/space"),
                ("2", "moved"),
                ("3", "dropped"),
                ("4", "volume/data/within"),
                ("7", "busy/.pgbattery-space-5-7"),
            ];
            let old = old.map(|(oid, at)| (oid, machine.at(at)));
            Self::write(&machine.dir, &old, "old").unwrap();
            for others in ["disk/space/PG_17_5", "taken/PG_18_7", "busy/PG_18_7"] {
                fs::create_dir_all(machine.at(others)).unwrap();
                fs::write(machine.at(others).join("1"), "another").unwrap();
            }
            machine
        }

        fn at(&self, path: &str) -> PathBuf {
            self.root.path().join(path)
        }

        /// What `pg_basebackup` writes, the links last.
        fn write(dir: &Path, spaces: &[(&str, PathBuf)], rows: &str) -> io::Result<()> {
            for (_, at) in spaces {
                fs::create_dir_all(at.join("PG_18_7"))?;
                fs::write(at.join("PG_18_7/1"), rows)?;
            }
            write_database(dir, rows);
            // The source has a tablespace there, of which the main part of a
            // clone has the directory alone.
            fs::create_dir_all(dir.join("within"))?;
            let mut control = vec![0; 12];
            control.extend(7_u32.to_ne_bytes());
            fs::create_dir(dir.join("global"))?;
            fs::write(dir.join("global/pg_control"), control)?;
            fs::create_dir(dir.join("pg_tblspc"))?;
            for (oid, at) in spaces {
                symlink(at, &dir.join("pg_tblspc").join(oid))?;
            }
            Ok(())
        }

        fn replace(&self) -> io::Result<()> {
            // The third is gone there, the fifth is new, and the second is on
            // another disk than here. Others use the last two places.
            let places = [
                ("1", "disk/space"),
                ("2", "elsewhere"),
                ("4", "volume/data/within"),
                ("5", "not/there/yet"),
                ("6", "taken"),
                ("7", "busy"),
            ];
            let spaces = places.map(|(oid, at)| Space {
                oid: oid.to_string(),
                at: self.at(at),
            });
            let incoming = make(&self.dir, &spaces)?;
            let places = places.iter().zip(&incoming.spaces);
            let places: Vec<_> = places
                .map(|((oid, _), (_, at))| (*oid, at.clone()))
                .collect();
            Self::write(&incoming.dir, &places, "new")?;
            say_whole(&self.dir, &incoming.dir)?;
            self.whole.set(true);
            place(&self.dir)
        }

        /// What a node does with the directory when it starts.
        fn start(&self) -> io::Result<()> {
            unmake(&self.dir)?;
            place(&self.dir)
        }

        /// Every file, and every link with where it leads. When a clone began is
        /// left out.
        fn holds(&self) -> BTreeMap<String, String> {
            let root = self.root.path().to_str().unwrap();
            let name = |path: &Path| {
                let path = path.to_str().unwrap().replace(root, "");
                match path.split_once(".pgbattery-space-") {
                    Some((before, after)) => {
                        let (_, after) = after.split_once('-').unwrap();
                        format!("{before}beside-{after}")
                    }
                    None => path,
                }
            };
            let mut files = BTreeMap::new();
            let mut left = vec![self.root.path().to_path_buf()];
            while let Some(entry) = left.pop() {
                let kind = fs::symlink_metadata(&entry).unwrap();
                if kind.is_dir() {
                    left.extend(entries(&entry).unwrap());
                } else if kind.is_symlink() {
                    files.insert(name(&entry), name(&fs::read_link(&entry).unwrap()));
                } else {
                    let holds = String::from_utf8_lossy(&fs::read(&entry).unwrap()).into_owned();
                    files.insert(name(&entry), holds);
                }
            }
            files
        }
    }

    #[test]
    fn every_tablespace_is_replaced_and_nothing_else_is_touched() {
        let machine = Machine::new();
        machine.replace().unwrap();
        let mut holds = machine.holds();
        holds.retain(|file, _| !file.ends_with("pg_control"));
        let expected = [
            ("/busy/PG_18_7/1", "another"),
            ("/busy/beside-7/PG_18_7/1", "new"),
            ("/data", "/volume/data"),
            ("/disk/space/PG_17_5/1", "another"),
            ("/disk/space/PG_18_7/1", "new"),
            ("/moved/PG_18_7/1", "new"),
            ("/not/there/yet/PG_18_7/1", "new"),
            ("/taken/PG_18_7/1", "another"),
            ("/taken/beside-6/PG_18_7/1", "new"),
            ("/volume/data/PG_VERSION", "18\n"),
            ("/volume/data/base/1", "new"),
            ("/volume/data/pg_tblspc/1", "/disk/space"),
            ("/volume/data/pg_tblspc/2", "/moved"),
            ("/volume/data/pg_tblspc/4", "/data/within"),
            ("/volume/data/pg_tblspc/5", "/not/there/yet"),
            ("/volume/data/pg_tblspc/6", "/taken/beside-6"),
            ("/volume/data/pg_tblspc/7", "/busy/beside-7"),
            ("/volume/data/within/PG_18_7/1", "new"),
        ];
        let expected = expected.map(|(file, holds)| (file.to_string(), holds.to_string()));
        assert_eq!(holds, BTreeMap::from(expected));
    }

    /// After every change that it makes. The starts that go on from there each
    /// make so many changes and are cut short too. All of the old database is
    /// there in the end, or all of the new one from the moment that is whole.
    #[test]
    fn a_replacement_cut_short_anywhere_leaves_one_whole_database() {
        let machine = Machine::new();
        let old = machine.holds();
        machine.replace().unwrap();
        let new = machine.holds();
        for after in 0.. {
            let mut all = true;
            for each in [1, 2, 3, usize::MAX] {
                let machine = Machine::new();
                all &= cut(after, || machine.replace()).is_some();
                let there = || assert!(holds_database(&machine.dir).unwrap(), "{after} {each}");
                there();
                let mut starts = 1;
                while cut(each, || machine.start()).is_none() {
                    there();
                    starts += 1;
                    assert!(starts < 1_000, "{after} {each}: it gets nowhere");
                }
                let whole = if machine.whole.get() { &new } else { &old };
                assert_eq!(&machine.holds(), whole, "{after} {each}");
            }
            if all {
                return;
            }
        }
    }

    /// One that a rewind left half done is there still, and holds no database.
    /// Nor does it read as empty: a voter would grant every candidate, for
    /// writes that it has just lost.
    #[tokio::test]
    async fn what_is_given_up_is_no_database_and_no_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        assert!(is_empty(dir.path()));
        write_database(dir.path(), "half old, half new");
        give_up(dir.path()).unwrap();
        assert!(!holds_database(dir.path()).unwrap());
        assert!(!is_empty(dir.path()));

        let incoming = begin(dir.path(), Vec::new()).await.unwrap().dir;
        write_database(&incoming, "new");
        assert!(!holds_database(dir.path()).unwrap());
        commit(dir.path(), &incoming).await.unwrap();
        complete(dir.path()).await.unwrap();
        assert_eq!(rows(dir.path()), "new");
    }

    /// A node asks to join by the lineage of what it holds, before anything puts
    /// that in place.
    #[test]
    fn the_control_file_is_the_new_databases_from_the_commit_on() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(with_control_file(dir.path()), None);
        for place in ["", PLACING, WHOLE] {
            let place = dir.path().join(place);
            fs::create_dir_all(place.join("global")).unwrap();
            fs::write(place.join("global/pg_control"), "").unwrap();
            assert_eq!(with_control_file(dir.path()), Some(place));
        }
    }

    #[test]
    fn a_directory_that_cannot_be_read_is_not_an_empty_one() {
        let dir = tempfile::tempdir().unwrap();
        let not_a_dir = dir.path().join("file");
        fs::write(&not_a_dir, "").unwrap();
        holds_database(&not_a_dir).unwrap_err();
    }
}
