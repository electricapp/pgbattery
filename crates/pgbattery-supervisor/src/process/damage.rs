//! Pages that fail their checksum.
//!
//! `PostgreSQL` counts each one it meets, in a query or in a base backup that it
//! sends, and refuses both. Nothing mends the page but a copy from a node that
//! has a good one. The count is gone after a crash, and a former primary is
//! stopped as in one. So the directory is marked, by a file in it, and the mark
//! goes when the directory does.

use std::net::SocketAddr;
use std::path::Path;

use pgbattery_core::{Error, Result};
use tokio::fs;

use super::Supervisor;

const MARK: &str = "pgbattery.damaged";

/// Whether the directory `data` is marked, its server running or not.
pub(super) fn is_marked(data: &Path) -> bool {
    data.join(MARK).exists()
}

/// Asked of a server: has it met a damaged page, or had its directory one?
pub(super) fn has_met_one() -> String {
    format!(
        "SELECT coalesce(sum(checksum_failures), 0) > 0 \
         OR (pg_stat_file('{MARK}', true)).size IS NOT NULL FROM pg_stat_database"
    )
}

/// Take the mark off `copy`, a clone: `pg_basebackup` copies every file there is,
/// and fails at a damaged page.
pub(super) async fn unmark(copy: &Path) -> Result<()> {
    match fs::remove_file(copy.join(MARK)).await {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
        Ok(()) | Err(_) => Ok(()),
    }
}

impl Supervisor {
    /// Whether this directory is marked.
    pub(super) fn is_marked_damaged(&self) -> bool {
        is_marked(&self.config.pg_data_dir)
    }

    /// Whether a page here is known to be damaged. The directory is marked then.
    ///
    /// # Errors
    /// The server did not answer, or the mark could not be written.
    pub async fn is_damaged(&self) -> Result<bool> {
        let answer = self.execute_sql(&has_met_one()).await?;
        let damaged = match answer.trim() {
            "t" => true,
            "f" => false,
            other => {
                return Err(Error::Postgres(format!(
                    "Unexpected answer about damaged pages: {other:?}"
                )));
            }
        };
        if damaged && !self.is_marked_damaged() {
            let mark = self.config.pg_data_dir.join(MARK);
            metrics::counter!("pgbattery_damaged_pages_found").increment(1);
            tracing::error!(
                "A page of this node fails its checksum; it needs a copy of a good one"
            );
            self.write_file_durably(&mark, b"").await?;
        }
        Ok(damaged)
    }

    /// The same of the server at `peer`; `None` if it did not say.
    pub async fn is_peer_damaged(&self, peer: SocketAddr) -> Option<bool> {
        let answer = self.query_peer(peer, &has_met_one()).await?;
        match answer.trim() {
            "t" => Some(true),
            "f" => Some(false),
            _ => None,
        }
    }
}
