//! The tablespaces of a database that is to replace another.
//!
//! A tablespace is wherever its link in `pg_tblspc` leads, often on a disk of
//! its own. A clone writes each one there too, in a directory beside the old
//! files, and a rename moves it to its place once those are gone. If that is
//! taken by files that are not this database's, it stays where it is.

use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::data_dir::{VERSION, VERSION_ASIDE};
use super::disk::{entries, existing, make_dir, remove, rename, symlink, sync};

const LINKS: &str = "pg_tblspc";
/// How the directory begins that a clone writes a tablespace in.
const BESIDE: &str = ".pgbattery-space-";
/// How the directory in PGDATA begins that has a link to each of those. A clone
/// makes its own links last, so one cut short leaves no other trace of them.
const RECORD: &str = ".pgbattery-spaces-";

/// A tablespace of the database that is cloned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Space {
    /// Its number, which is the name of its link.
    pub(super) oid: String,
    /// Where the source of the clone has it.
    pub(super) at: PathBuf,
}

/// Whether `entry` of a PGDATA belongs to a clone's tablespaces.
pub(super) fn is_beside(entry: &Path) -> bool {
    has_prefix(entry.file_name(), BESIDE) || has_prefix(entry.file_name(), RECORD)
}

fn has_prefix(name: Option<&OsStr>, prefix: &str) -> bool {
    name.is_some_and(|name| name.to_string_lossy().starts_with(prefix))
}

/// The number of each tablespace of the database in `dir`, and where it is. One
/// within `pg_tblspc` itself is a directory there, and no link.
fn links(dir: &Path) -> io::Result<Vec<(String, PathBuf)>> {
    let all = dir.join(LINKS);
    if !all.try_exists()? {
        return Ok(Vec::new());
    }
    let mut links = Vec::new();
    for link in entries(&all)? {
        let name = link.file_name().unwrap_or_default().to_string_lossy();
        let numbered = name.bytes().all(|digit| digit.is_ascii_digit());
        if numbered && fs::symlink_metadata(&link)?.is_symlink() {
            links.push((name.into_owned(), fs::read_link(&link)?));
        }
    }
    links.sort();
    Ok(links)
}

/// Where each of `spaces` is to be on this node: where the database in `dir` has
/// the one with that number, since an operator may have moved it to another disk
/// here, and otherwise where the source has it.
pub(super) fn homes(dir: &Path, spaces: &[Space]) -> io::Result<Vec<PathBuf>> {
    let own = links(dir)?;
    let home = |space: &Space| {
        let here = own.iter().find(|(oid, _)| *oid == space.oid);
        let at = here.map_or(&space.at, |(_, at)| at);
        belongs(at).map_or_else(|| at.clone(), |(home, _)| home)
    };
    Ok(spaces.iter().map(home).collect())
}

/// `path` with no link in it, as far as it is there.
fn real(path: &Path) -> io::Result<PathBuf> {
    let there = existing(path);
    let rest = path.strip_prefix(there).map_err(io::Error::other)?;
    Ok(fs::canonicalize(there)?.join(rest))
}

/// Where a clone writes the tablespace that belongs at `home`: on the same disk,
/// and in nothing of `dir` that is removed before it is moved.
fn beside(dir: &Path, home: &Path, name: &str) -> io::Result<PathBuf> {
    let (data, home_is) = (real(dir)?, real(home)?);
    let within = home_is.strip_prefix(&data);
    Ok(within.map_or_else(|_| home.join(name), |within| dir.join(name).join(within)))
}

/// Where the tablespace that a clone wrote at `at` belongs, and the directory
/// that was made for it. `None` of one that is in its place.
fn belongs(at: &Path) -> Option<(PathBuf, PathBuf)> {
    let mut parents = at.ancestors();
    let made = parents.find(|at| has_prefix(at.file_name(), BESIDE))?;
    let home = made.parent()?.join(at.strip_prefix(made).ok()?);
    // Joined with nothing, a path ends in a slash.
    Some((home.components().collect(), made.to_path_buf()))
}

/// Make an empty directory for a clone to write each of `spaces` in, with
/// `stamp` in its name: where the source has it, and that directory.
pub(super) fn make(
    dir: &Path,
    spaces: &[Space],
    stamp: u128,
) -> io::Result<Vec<(PathBuf, PathBuf)>> {
    if spaces.is_empty() {
        return Ok(Vec::new());
    }
    let record = dir.join(format!("{RECORD}{stamp}"));
    make_dir(&record)?;
    let mut made = Vec::new();
    for (space, home) in spaces.iter().zip(homes(dir, spaces)?) {
        let at = beside(dir, &home, &format!("{BESIDE}{stamp}-{}", space.oid))?;
        symlink(&at, &record.join(&space.oid))?;
        made.push((space.at.clone(), at));
    }
    sync(&record)?;
    for (_, at) in &made {
        make_dir(at)?;
    }
    Ok(made)
}

/// Refuse a clone with a tablespace that [`make`] made no directory for: it was
/// created since the source was asked, and the server here, which has yet to
/// stop, may have replayed that and removed what the clone wrote in its place.
pub(super) fn all_beside(clone: &Path) -> io::Result<()> {
    for (_, at) in links(clone)? {
        if belongs(&at).is_none() {
            return Err(io::Error::other(format!(
                "a tablespace was created at {} while it was cloned",
                at.display()
            )));
        }
    }
    Ok(())
}

/// Remove what the database in `dir` has outside of it, on disk when this
/// returns: the links that lead there go next.
pub(super) fn remove_old(dir: &Path) -> io::Result<()> {
    let version = version_directory(dir);
    for (_, at) in links(dir)? {
        let files = match (belongs(&at), &version) {
            (Some((_, made)), _) => made,
            (None, Some(version)) => at.join(version),
            (None, None) => continue,
        };
        if files.try_exists()? {
            remove(&files)?;
        }
        sync(existing(files.parent().unwrap_or(&at)))?;
    }
    Ok(())
}

/// What the directory is called that a tablespace has the files of this
/// database in. Others may use the same tablespace, or have been there before.
///
/// `None` if the database does not say, which is no reason to keep it: it is
/// being replaced, maybe for just that.
fn version_directory(dir: &Path) -> Option<String> {
    let major = |name| fs::read_to_string(dir.join(name)).ok();
    let major = major(VERSION).or_else(|| major(VERSION_ASIDE))?;
    let control = fs::read(dir.join("global/pg_control")).ok()?;
    // `catalog_version_no`, which only the lineage and one number come before.
    let catalog = control.get(12..16)?.try_into().ok()?;
    let catalog = u32::from_ne_bytes(catalog);
    Some(format!("PG_{}_{catalog}", major.trim()))
}

/// Move each tablespace that a clone wrote to where it belongs, and have its
/// link in `dir` lead there. The old database's files are gone: what has the
/// name there is another's, maybe a live one's on this host, and stays.
pub(super) fn place(dir: &Path) -> io::Result<()> {
    let all = dir.join(LINKS);
    for (oid, at) in links(dir)? {
        let Some((home, _)) = belongs(&at) else {
            continue;
        };
        make_dir(&home)?;
        if at.try_exists()? {
            let files = entries(&at)?;
            let to = |files: &Path| home.join(files.file_name().unwrap_or_default());
            if files.iter().any(|files| to(files).exists()) {
                continue;
            }
            for files in files {
                rename(&files, &to(&files))?;
            }
            sync(&at)?;
        }
        sync(&home)?;
        // One that was cut short may have left it.
        let link = all.join(format!(".pgbattery-{oid}"));
        if fs::read_link(&link).ok().as_ref() != Some(&home) {
            symlink(&home, &link)?;
        }
        rename(&link, &all.join(oid))?;
        sync(&all)?;
    }
    Ok(())
}

/// Remove the directories that were made for clones, by what is on record, but
/// for those that a tablespace of the database in `dir` is in.
pub(super) fn collect(dir: &Path) -> io::Result<()> {
    let links = links(dir)?;
    let used = links.iter().filter_map(|(_, at)| Some(belongs(at)?.1));
    let used: Vec<_> = used.collect();
    for record in entries(dir)? {
        if !has_prefix(record.file_name(), RECORD) {
            continue;
        }
        for link in entries(&record)? {
            let Some((_, made)) = belongs(&fs::read_link(&link)?) else {
                continue;
            };
            if used.contains(&made) {
                continue;
            }
            if made.try_exists()? {
                remove(&made)?;
            }
            sync(existing(&made))?;
        }
        remove(&record)?;
        sync(dir)?;
    }
    Ok(())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    /// The one that the source has beside its place too, and one of a node where
    /// an operator moved it.
    #[test]
    fn a_tablespace_stays_on_the_disk_it_is_on_here() {
        let dir = tempfile::tempdir().unwrap();
        make_dir(&dir.path().join(LINKS)).unwrap();
        symlink("/moved".as_ref(), &dir.path().join(LINKS).join("2")).unwrap();
        let space = |oid: &str, at: &str| Space {
            oid: oid.to_string(),
            at: at.into(),
        };
        let spaces = [space("1", "/a/.pgbattery-space-7-1"), space("2", "/b")];
        let homes = homes(dir.path(), &spaces).unwrap();
        assert_eq!(homes, [Path::new("/a"), Path::new("/moved")]);
    }
}
