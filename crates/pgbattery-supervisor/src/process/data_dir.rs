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

const VERSION: &str = "PG_VERSION";
/// `PG_VERSION` of a database that a rewind left half done.
const VERSION_ASIDE: &str = ".pgbattery-version-aside";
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

/// Name an empty directory to write a new database in, whole and synced. What
/// `dir` holds stays.
///
/// # Errors
/// The directory could not be made.
pub async fn begin(dir: &Path) -> Result<PathBuf> {
    on_disk(dir, |dir| {
        fs::create_dir_all(dir)?;
        place(dir)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let now = now.map_err(io::Error::other)?.as_nanos();
        let incoming = dir.join(format!("{INCOMING}{now}"));
        fs::create_dir(&incoming)?;
        sync(dir)?;
        Ok(incoming)
    })
    .await
}

/// Remove what was written since [`begin`]: it takes the room of the database
/// that stays, and of whatever else is on its disk.
///
/// # Errors
/// Some of it could not be removed. The next [`begin`] tries again.
pub async fn abandon(dir: &Path) -> Result<()> {
    on_disk(dir, |dir| {
        if dir.try_exists()? {
            remove_incoming(dir)?;
        }
        Ok(())
    })
    .await
}

/// The database in `incoming`, which [`begin`] named, is whole, and replaces
/// what `dir` holds.
///
/// # Errors
/// It may not have been said. The next [`complete`] goes by what is there.
pub(super) async fn commit(dir: &Path, incoming: &Path) -> Result<()> {
    let incoming = incoming.to_path_buf();
    on_disk(dir, move |dir| {
        sync(&incoming)?;
        fs::rename(&incoming, dir.join(WHOLE))?;
        sync(dir)
    })
    .await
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
        for entry in entries(dir)? {
            if entry != whole {
                remove(&entry)?;
            }
        }
        sync(dir)?;
        fs::rename(&whole, &placing)?;
        sync(dir)?;
    }
    if placing.try_exists()? {
        for entry in entries(&placing)? {
            let name = entry.strip_prefix(&placing).map_err(io::Error::other)?;
            fs::rename(&entry, dir.join(name))?;
        }
        sync(dir)?;
        fs::remove_dir(&placing)?;
        sync(dir)?;
    }
    remove_incoming(dir)
}

fn remove_incoming(dir: &Path) -> io::Result<()> {
    for entry in entries(dir)? {
        let name = entry.file_name().unwrap_or_default();
        if name.to_string_lossy().starts_with(INCOMING) {
            remove(&entry)?;
        }
    }
    Ok(())
}

fn entries(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let entries = fs::read_dir(dir)?;
    entries.map(|entry| Ok(entry?.path())).collect()
}

fn remove(entry: &Path) -> io::Result<()> {
    if fs::symlink_metadata(entry)?.is_dir() {
        fs::remove_dir_all(entry)
    } else {
        fs::remove_file(entry)
    }
}

fn sync(dir: &Path) -> io::Result<()> {
    fs::File::open(dir)?.sync_all()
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
    use std::os::unix::fs::PermissionsExt;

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
        let incoming = begin(dir.path()).await.unwrap();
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
            write_database(&begin(dir.path()).await.unwrap(), "half");
            assert_eq!(entries(dir.path()).unwrap().len(), 3);
            if died {
                complete(dir.path()).await.unwrap();
            } else {
                abandon(dir.path()).await.unwrap();
            }
            assert_eq!(rows(dir.path()), "old");
        }
    }

    /// What a power cut can leave from the rename that commits on: how much of
    /// the old database is gone, or how much of the new one is moved.
    #[tokio::test]
    async fn a_replacement_cut_short_is_completed_from_the_new_database() {
        let cuts: [(&str, &[&str]); 9] = [
            (WHOLE, &[]),
            (WHOLE, &[VERSION]),
            (WHOLE, &["base/1"]),
            (WHOLE, &["base/1", "base"]),
            (WHOLE, &[VERSION, "base/1", "base"]),
            (PLACING, &[]),
            (PLACING, &[VERSION]),
            (PLACING, &["base"]),
            (PLACING, &[VERSION, "base"]),
        ];
        for (stage, done) in cuts {
            let dir = tempfile::tempdir().unwrap();
            let new = dir.path().join(stage);
            fs::create_dir(&new).unwrap();
            write_database(&new, "new");
            if stage == WHOLE {
                write_database(dir.path(), "old");
            }
            for name in done {
                if stage == WHOLE {
                    match dir.path().join(name) {
                        file if file.is_file() => fs::remove_file(file).unwrap(),
                        empty => fs::remove_dir(empty).unwrap(),
                    }
                } else {
                    fs::rename(new.join(name), dir.path().join(name)).unwrap();
                }
            }
            assert!(holds_database(dir.path()).unwrap(), "{stage} {done:?}");
            // Cut short again, by a disk that takes no change, and then not.
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o500)).unwrap();
            complete(dir.path()).await.unwrap_err();
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
            assert!(holds_database(dir.path()).unwrap(), "{stage} {done:?}");
            complete(dir.path()).await.unwrap();
            assert_eq!(rows(dir.path()), "new", "{stage} {done:?}");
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

        let incoming = begin(dir.path()).await.unwrap();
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
