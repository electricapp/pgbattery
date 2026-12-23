//! Whether PGDATA holds a database, and replacing what it holds.
//!
//! `initdb`, `pg_basebackup` and a recursive delete each work file by file, so
//! one cut short leaves a directory `PostgreSQL` will not open. Here
//! `PG_VERSION` is the last file to arrive and the first to go: a directory
//! without it holds no database, whatever else is in it, and is free to fill.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use pgbattery_core::{Error, Result};

const VERSION: &str = "PG_VERSION";
/// `PG_VERSION` while the directory is between two databases.
const VERSION_ASIDE: &str = ".pgbattery-version-aside";
/// Where a new database is written: inside PGDATA, which is often a mount of
/// its own, so that moving it into place is a rename.
const INCOMING: &str = ".pgbattery-incoming";

/// Whether `dir` holds a database.
///
/// # Errors
/// The directory could not be read. That is no evidence of an empty one, which
/// a clone would replace.
pub fn holds_database(dir: &Path) -> io::Result<bool> {
    dir.join(VERSION).try_exists()
}

/// Whether there is nothing in `dir`, or no `dir`. One between two databases
/// is not empty: it may have held the last copy of an acknowledged write, and
/// a voter must not answer as if it never had.
pub(crate) fn is_empty(dir: &Path) -> bool {
    match fs::read_dir(dir) {
        Ok(mut entries) => entries.next().is_none(),
        Err(e) => e.kind() == io::ErrorKind::NotFound,
    }
}

/// Give up the database in `dir`, if it holds one. Its files stay until
/// [`begin`].
///
/// # Errors
/// It could not be given up, and the directory may still hold it.
pub fn give_up(dir: &Path) -> io::Result<()> {
    if holds_database(dir)? {
        fs::rename(dir.join(VERSION), dir.join(VERSION_ASIDE))?;
        sync(dir)?;
    }
    Ok(())
}

/// Clear `dir` for a new database, and name the empty directory to write it
/// in, whole and synced. It is in place once [`finish`] returns.
///
/// # Errors
/// Something could not be removed; what is left holds no database.
pub async fn begin(dir: &Path) -> Result<PathBuf> {
    on_disk(dir, make_room).await?;
    Ok(dir.join(INCOMING))
}

/// Move the database written since [`begin`] into place.
///
/// # Errors
/// It could not be moved; the directory holds no database.
pub async fn finish(dir: &Path) -> Result<()> {
    on_disk(dir, publish).await
}

/// `dir` itself stays, since a volume may be mounted there, and is never empty
/// on the way.
fn make_room(dir: &Path) -> io::Result<()> {
    let incoming = dir.join(INCOMING);
    fs::create_dir_all(dir)?;
    give_up(dir)?;
    fs::create_dir_all(&incoming)?;
    sync(dir)?;
    remove_entries(dir, Some(INCOMING))?;
    remove_entries(&incoming, None)
}

fn remove_entries(dir: &Path, except: Option<&str>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if except.is_some_and(|kept| entry.file_name() == kept) {
            continue;
        }
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// Each rename may be the last before a power cut.
fn publish(dir: &Path) -> io::Result<()> {
    let incoming = dir.join(INCOMING);
    let version = dir.join(VERSION_ASIDE);
    fs::rename(incoming.join(VERSION), &version)?;
    let rest = fs::read_dir(&incoming)?.collect::<io::Result<Vec<_>>>()?;
    for entry in rest {
        fs::rename(entry.path(), dir.join(entry.file_name()))?;
    }
    fs::remove_dir(&incoming)?;
    sync(dir)?;
    fs::rename(version, dir.join(VERSION))?;
    sync(dir)
}

fn sync(dir: &Path) -> io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

/// Off the runtime's threads: a PGDATA can hold gigabytes, and unlinking them
/// there would stall the lease tick.
async fn on_disk(
    dir: &Path,
    work: impl FnOnce(&Path) -> io::Result<()> + Send + 'static,
) -> Result<()> {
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

    fn write_database(dir: &Path) {
        fs::write(dir.join(VERSION), "18\n").unwrap();
        fs::create_dir(dir.join("base")).unwrap();
        fs::write(dir.join("base/1"), "rows").unwrap();
    }

    #[tokio::test]
    async fn a_replaced_directory_holds_the_new_database_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        write_database(dir.path());
        fs::write(dir.path().join("old"), "").unwrap();
        write_database(&begin(dir.path()).await.unwrap());
        finish(dir.path()).await.unwrap();
        let mut names: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, [VERSION, "base"]);
    }

    /// A move that stops at any file, here at one it cannot make, must not
    /// leave what is there looking whole.
    #[test]
    fn a_move_into_place_cut_short_leaves_no_database() {
        let dir = tempfile::tempdir().unwrap();
        let incoming = dir.path().join(INCOMING);
        fs::create_dir(&incoming).unwrap();
        write_database(&incoming);
        fs::create_dir_all(dir.path().join("base/in-the-way")).unwrap();
        publish(dir.path()).unwrap_err();
        assert!(!holds_database(dir.path()).unwrap());
        assert!(!is_empty(dir.path()));
    }

    /// Nor may it read as empty: a voter would grant every candidate, for
    /// writes that it has just deleted.
    #[test]
    fn an_emptying_cut_short_leaves_no_database_and_no_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        assert!(is_empty(dir.path()));
        write_database(dir.path());
        let base = dir.path().join("base");
        fs::set_permissions(&base, fs::Permissions::from_mode(0o500)).unwrap();
        make_room(dir.path()).unwrap_err();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(base.join("1").exists());
        assert!(!holds_database(dir.path()).unwrap());
        assert!(!is_empty(dir.path()));

        make_room(dir.path()).unwrap();
        assert!(!is_empty(dir.path()));
    }

    #[test]
    fn a_directory_that_cannot_be_read_is_not_an_empty_one() {
        let dir = tempfile::tempdir().unwrap();
        let not_a_dir = dir.path().join("file");
        fs::write(&not_a_dir, "").unwrap();
        holds_database(&not_a_dir).unwrap_err();
    }
}
