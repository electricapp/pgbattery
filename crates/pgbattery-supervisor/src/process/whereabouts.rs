//! Where a node's database and its programs are now, for whoever needs them
//! without the supervisor's lock, which an operation may hold for as long as it
//! hangs.

use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};

/// The data directory of a node and the `PostgreSQL` programs that go with it.
/// An upgrade of `PostgreSQL` and its rollback move the node to others while it
/// runs, so nobody keeps the paths themselves.
#[derive(Debug, Clone)]
pub struct Whereabouts(Arc<RwLock<Paths>>);

#[derive(Debug, Clone)]
struct Paths {
    programs: PathBuf,
    data_dir: PathBuf,
}

impl Whereabouts {
    #[must_use]
    pub fn new(programs: PathBuf, data_dir: PathBuf) -> Self {
        Self(Arc::new(RwLock::new(Paths { programs, data_dir })))
    }

    /// The data directory as of this moment.
    #[must_use]
    pub fn data_dir(&self) -> PathBuf {
        let paths = self.0.read().unwrap_or_else(PoisonError::into_inner);
        paths.data_dir.clone()
    }

    /// The directory of the programs as of this moment.
    #[must_use]
    pub fn programs(&self) -> PathBuf {
        let paths = self.0.read().unwrap_or_else(PoisonError::into_inner);
        paths.programs.clone()
    }

    /// The supervisor's own to call, as it moves.
    pub fn moved_to(&self, programs: PathBuf, data_dir: PathBuf) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Paths { programs, data_dir };
    }
}
