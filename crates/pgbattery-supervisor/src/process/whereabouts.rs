//! Where a node's database is now, for whoever looks at its disk without the
//! supervisor's lock, which an operation may hold for as long as it hangs.

use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};

/// The data directory of a node. An upgrade of `PostgreSQL` and its rollback
/// move the node to another one while it runs, so nobody keeps the path itself.
#[derive(Debug, Clone)]
pub struct Whereabouts(Arc<RwLock<PathBuf>>);

impl Whereabouts {
    #[must_use]
    pub fn new(data_dir: PathBuf) -> Self {
        Self(Arc::new(RwLock::new(data_dir)))
    }

    /// The directory as of this moment.
    #[must_use]
    pub fn now(&self) -> PathBuf {
        let data_dir = self.0.read().unwrap_or_else(PoisonError::into_inner);
        data_dir.clone()
    }

    /// The supervisor's own to call, as it moves.
    pub fn moved_to(&self, data_dir: PathBuf) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = data_dir;
    }
}
