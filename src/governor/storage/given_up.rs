//! What this node gave up with its data directory, kept where it outlives that.

use std::fmt::Display;

use pgbattery_core::GivenUp;
use redb::{ReadableDatabase as _, ReadableTable as _};

use super::{META_TABLE, RedbLogStorage, decode};
use crate::error::{Error, Result};
use crate::supervisor::GivenUpStore;

const GIVEN_UP_KEY: &str = "given_up";

fn failed(e: impl Display) -> Error {
    Error::Storage(format!("record of what was given up: {e}"))
}

impl GivenUpStore for RedbLogStorage {
    fn load(&self) -> Result<Option<GivenUp>> {
        let read_txn = self.db.begin_read().map_err(failed)?;
        let table = read_txn.open_table(META_TABLE).map_err(failed)?;
        let entry = table.get(GIVEN_UP_KEY).map_err(failed)?;
        entry
            .map(|bytes| decode(bytes.value(), "what was given up"))
            .transpose()
    }

    fn save(&self, given_up: Option<GivenUp>) -> Result<()> {
        let write_txn = Self::begin(&self.db)?;
        {
            let mut table = write_txn.open_table(META_TABLE).map_err(failed)?;
            if let Some(given_up) = given_up {
                let bytes = postcard::to_allocvec(&given_up)?;
                table
                    .insert(GIVEN_UP_KEY, bytes.as_slice())
                    .map_err(failed)?;
            } else {
                table.remove(GIVEN_UP_KEY).map_err(failed)?;
            }
        }
        Self::commit(&self.db, write_txn)
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use pgbattery_core::{Rewind, WalEnd};

    use super::*;

    #[test]
    fn what_was_given_up_outlives_the_process() {
        let dir = tempfile::tempdir().unwrap();
        let open = || RedbLogStorage::new(dir.path().join("raft.db")).unwrap();
        assert_eq!(open().load().unwrap(), None);
        let (timeline, lsn) = (2, 0x0100_4F80);
        let given_up = Some(GivenUp {
            end: WalEnd { timeline, lsn },
            rewind: Rewind::Onto("172.28.0.12:5434".parse().unwrap()),
        });
        open().save(given_up).unwrap();
        assert_eq!(open().load().unwrap(), given_up);
        open().save(None).unwrap();
        assert_eq!(open().load().unwrap(), None);
    }
}
