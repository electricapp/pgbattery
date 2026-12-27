//! Changes to directories, each of which can be the last before a power cut. A
//! test cuts whatever is made of them short after every one.

use std::fs;
use std::io;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};

pub(super) fn entries(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let entries = fs::read_dir(dir)?;
    entries.map(|entry| Ok(entry?.path())).collect()
}

pub(super) fn sync(dir: &Path) -> io::Result<()> {
    let dir = fs::File::open(dir)?;
    // No test takes the power away, and thousands of these take minutes.
    if cfg!(test) { Ok(()) } else { dir.sync_all() }
}

pub(super) fn rename(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(test)]
    cuts::step()?;
    fs::rename(from, to)
}

pub(super) fn symlink(to: &Path, link: &Path) -> io::Result<()> {
    #[cfg(test)]
    cuts::step()?;
    std::os::unix::fs::symlink(to, link)
}

/// Remove `entry` and all that is in it, but nothing that a link leads to.
pub(super) fn remove(entry: &Path) -> io::Result<()> {
    if !fs::symlink_metadata(entry)?.is_dir() {
        #[cfg(test)]
        cuts::step()?;
        return fs::remove_file(entry);
    }
    for within in entries(entry)? {
        remove(&within)?;
    }
    #[cfg(test)]
    cuts::step()?;
    fs::remove_dir(entry)
}

/// The part of `path` that is there.
pub(super) fn existing(path: &Path) -> &Path {
    let mut parents = path.ancestors();
    parents
        .find(|path| path.exists())
        .unwrap_or_else(|| Path::new("/"))
}

/// Make `path` and all that it is in, on disk when this returns.
pub(super) fn make_dir(path: &Path) -> io::Result<()> {
    let from = existing(path).to_path_buf();
    if from == path {
        return Ok(());
    }
    #[cfg(test)]
    cuts::step()?;
    let mut dir = fs::DirBuilder::new();
    dir.recursive(true).mode(0o700).create(path)?;
    for made in path.ancestors().take_while(|made| *made != from) {
        made.parent().map_or(Ok(()), sync)?;
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod cuts {
    use std::cell::Cell;
    use std::io;

    thread_local! {
        /// How many more changes this thread makes. Without a number, any.
        static LEFT: Cell<Option<usize>> = const { Cell::new(None) };
    }

    pub(super) fn step() -> io::Result<()> {
        match LEFT.get() {
            Some(0) => Err(io::Error::other("cut short")),
            left => {
                LEFT.set(left.map(|left| left - 1));
                Ok(())
            }
        }
    }

    /// Run `work` up to its change number `after`; `None` if it was cut short.
    pub(in crate::process) fn cut<T>(
        after: usize,
        work: impl FnOnce() -> io::Result<T>,
    ) -> Option<T> {
        LEFT.set(Some(after));
        let done = work();
        LEFT.set(None);
        match done {
            Ok(done) => Some(done),
            Err(e) => {
                assert_eq!(e.to_string(), "cut short");
                None
            }
        }
    }
}
