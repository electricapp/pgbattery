//! A file that is read from the disk once, as a store opens on it.
//!
//! redb checks every page while it opens a store, drops them from its cache,
//! and trusts what the disk answers the second time: the vote and the log a
//! node starts from. Here both reads are of the same copy.

use std::ops::Bound;
use std::sync::OnceLock;

use redb::backends::InMemoryBackend;
use redb::{BackendError, StorageBackend};

#[derive(Debug)]
pub(crate) struct LoadedFile<F> {
    file: F,
    /// Made at the first read, which redb does once it holds the file's locks.
    copy: OnceLock<InMemoryBackend>,
}

impl<F: StorageBackend> LoadedFile<F> {
    pub(crate) const fn new(file: F) -> Self {
        Self {
            file,
            copy: OnceLock::new(),
        }
    }

    fn copy(&self) -> Result<&InMemoryBackend, BackendError> {
        if let Some(copy) = self.copy.get() {
            return Ok(copy);
        }
        let len = self.file.len()?;
        let mut bytes = vec![0; usize::try_from(len).map_err(std::io::Error::other)?];
        self.file.read(0, &mut bytes)?;
        let copy = InMemoryBackend::new();
        copy.set_len(len)?;
        copy.write(0, &bytes)?;
        Ok(self.copy.get_or_init(|| copy))
    }
}

impl<F: StorageBackend> StorageBackend for LoadedFile<F> {
    fn len(&self) -> Result<u64, BackendError> {
        self.copy()?.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.copy()?.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.copy()?.set_len(len)?;
        self.file.set_len(len)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        self.file.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.copy()?.write(offset, data)?;
        self.file.write(offset, data)
    }

    fn close(&self) -> Result<(), BackendError> {
        self.file.close()
    }

    fn try_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<bool, BackendError> {
        self.file.try_lock_range(start, end)
    }

    fn try_lock_shared_range(
        &self,
        start: Bound<u64>,
        end: Bound<u64>,
    ) -> Result<bool, BackendError> {
        self.file.try_lock_shared_range(start, end)
    }

    fn lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.file.lock_range(start, end)
    }

    fn lock_shared_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.file.lock_shared_range(start, end)
    }

    fn unlock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.file.unlock_range(start, end)
    }

    fn query_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<bool, BackendError> {
        self.file.query_lock_range(start, end)
    }
}
