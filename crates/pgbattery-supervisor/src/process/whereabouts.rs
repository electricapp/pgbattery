//! Where a node's database is now, for tasks that look at its disk on their own
//! and cannot be lent the supervisor: an operation may hold that for as long as
//! the disk hangs.

use std::path::PathBuf;

use tokio::sync::watch;

/// The data directory of a node.
///
/// An upgrade of `PostgreSQL` and its rollback move the node to another while it
/// runs. Its supervisor owns this, and nobody else can move it.
#[derive(Debug)]
pub struct Home(watch::Sender<PathBuf>);

impl Home {
    #[must_use]
    pub fn new(data_dir: PathBuf) -> Self {
        Self(watch::Sender::new(data_dir))
    }

    /// Move, whoever is looking.
    pub fn moves_to(&mut self, data_dir: PathBuf) {
        self.0.send_replace(data_dir);
    }

    /// A view of it, now and after every move.
    #[must_use]
    pub fn whereabouts(&self) -> Whereabouts {
        Whereabouts(self.0.subscribe())
    }
}

/// A view of a [`Home`]. It is asked each time, and nobody keeps the path.
#[derive(Debug, Clone)]
pub struct Whereabouts(watch::Receiver<PathBuf>);

impl Whereabouts {
    /// The data directory as of this moment.
    #[must_use]
    pub fn data_dir(&self) -> PathBuf {
        self.0.borrow().clone()
    }
}
