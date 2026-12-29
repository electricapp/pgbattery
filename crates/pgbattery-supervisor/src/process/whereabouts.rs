//! Where a node's database is now, for tasks that look at its disk on their own
//! and cannot be lent the supervisor: an operation may hold that for as long as
//! the disk hangs.

use std::path::PathBuf;

use tokio::sync::watch;

/// The directories of a node: its database, and `PostgreSQL`'s programs of the
/// version that runs it.
#[derive(Debug, Clone)]
pub(crate) struct Place {
    pub(crate) programs: PathBuf,
    pub(crate) data_dir: PathBuf,
}

/// The place of a node.
///
/// An upgrade of `PostgreSQL` and its rollback move the node to another while it
/// runs. Its supervisor owns this, and nobody else can move it.
#[derive(Debug)]
pub struct Home(watch::Sender<Place>);

impl Home {
    #[must_use]
    pub fn new(programs: PathBuf, data_dir: PathBuf) -> Self {
        Self(watch::Sender::new(Place { programs, data_dir }))
    }

    /// Move, whoever is looking.
    pub fn moves_to(&mut self, programs: PathBuf, data_dir: PathBuf) {
        self.0.send_replace(Place { programs, data_dir });
    }

    /// A view of it, now and after every move.
    #[must_use]
    pub fn whereabouts(&self) -> Whereabouts {
        Whereabouts(self.0.subscribe())
    }
}

/// A view of a [`Home`]. It is asked each time, and nobody keeps the path.
#[derive(Debug, Clone)]
pub struct Whereabouts(watch::Receiver<Place>);

impl Whereabouts {
    /// The data directory as of this moment.
    #[must_use]
    pub fn data_dir(&self) -> PathBuf {
        self.0.borrow().data_dir.clone()
    }

    pub(crate) fn place(&self) -> Place {
        self.0.borrow().clone()
    }
}
