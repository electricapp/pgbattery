//! Proof that commits wait for the sync list.
//!
//! A backend decides whether its commit waits by a flag in shared memory that
//! says a list is defined. Only the checkpointer sets or clears it, when it
//! next handles a reload, and it handles none while a checkpoint is late or
//! immediate, nor while it syncs files. Until then `SHOW` gives the new list,
//! `pg_stat_replication` says `sync`, and commits are acknowledged by this
//! server alone.
//!
//! No view shows the flag, so it is read off a commit of our own: a backend is
//! in `SyncRep` only after it found the flag set.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pgbattery_core::{Error, Result};

use super::{Supervisor, parse_lsn_local};
use crate::session::SqlSession;

/// The commit that is watched: a message nobody reads and its commit record,
/// which a read-only default does not forbid. It asks for the longest wait there
/// is, to be seen in it. `PostgreSQL` would log a warning for the client whose
/// wait we cancel.
const COMMIT: [&str; 3] = [
    "SET LOCAL synchronous_commit = remote_apply",
    "SET LOCAL log_min_messages = error",
    "SELECT pg_logical_emit_message(true, 'pgbattery', 'waits')",
];

/// Shown of one server: its commits wait for the standbys its list names. That
/// lasts from one list to the next, until the list is emptied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitsWait {
    /// When that server started. The next one has a checkpointer of its own.
    pub server: String,
    /// Where the WAL ended by then. Every commit it acknowledged alone lies
    /// before that.
    pub alone_until: u64,
}

impl Supervisor {
    /// Install `names`, a list that is not empty, and show that commits wait
    /// for it, unless `shown` still says so. `None` while that cannot be
    /// shown; the next call tries again.
    ///
    /// # Errors
    /// The server did not answer, or did not take the list.
    pub async fn commits_wait_for(
        &self,
        names: &str,
        shown: Option<CommitsWait>,
    ) -> Result<Option<CommitsWait>> {
        let before = self
            .execute_sql(
                "SELECT extract(epoch FROM pg_postmaster_start_time())::text || ',' || \
                 (current_setting('synchronous_standby_names') = '')::text",
            )
            .await?;
        let (server, emptied) = before
            .trim()
            .split_once(',')
            .ok_or_else(|| Error::Postgres(format!("Unexpected sync list probe: {before:?}")))?;
        let emptied = emptied == "true";
        if emptied && !self.empty_list_is_in_force().await? {
            tracing::debug!("The checkpointer has yet to read the empty sync list");
            return Ok(None);
        }
        self.set_sync_standby_names(names).await?;
        let shown = shown.filter(|shown| !emptied && shown.server == server);
        if shown.is_some() {
            return Ok(shown);
        }
        let Some(alone_until) = self.sees_a_commit_wait().await? else {
            tracing::debug!(names, "Commits do not wait for the sync list yet");
            return Ok(None);
        };
        tracing::info!(names, "Commits wait for the sync list");
        Ok(Some(CommitsWait {
            server: server.to_string(),
            alone_until,
        }))
    }

    /// Whether the checkpointer has read the empty list. One still on its way
    /// would clear the flag after the next list had set it.
    ///
    /// A commit that returns shows it only while no walsender has a priority,
    /// with which it could have released that commit.
    async fn empty_list_is_in_force(&self) -> Result<bool> {
        let releasing = self
            .execute_sql("SELECT count(*) FROM pg_stat_replication WHERE sync_priority > 0")
            .await?;
        Ok(releasing.trim() == "0" && self.sees_a_commit_wait().await?.is_none())
    }

    /// Commit on a session of its own and look for it waiting until it is back.
    /// Seen, it is let go, and the answer is where the WAL ends. The wait lasts
    /// a round trip and a standby's flush, many looks long; one that is missed
    /// all the same reads as none.
    async fn sees_a_commit_wait(&self) -> Result<Option<u64>> {
        let session = SqlSession::new(Arc::clone(self.session.target()));
        let pid = session.execute_sql("SELECT pg_backend_pid()").await?;
        let look = format!(
            "SELECT CASE WHEN EXISTS (SELECT FROM pg_stat_activity \
                 WHERE pid = {pid} AND wait_event = 'SyncRep') \
             THEN pg_current_wal_flush_lsn()::text ELSE '' END"
        );
        let returned = AtomicBool::new(false);
        let commit = async {
            let outcome = session.execute_transaction(&COMMIT).await;
            returned.store(true, Ordering::Release);
            outcome
        };
        let watch = async {
            loop {
                let last = returned.load(Ordering::Acquire);
                if let Some(end) = parse_lsn_local(&self.execute_sql(&look).await?) {
                    self.execute_sql(&format!("SELECT pg_cancel_backend({pid})"))
                        .await?;
                    return Ok(Some(end));
                }
                if last {
                    return Ok(None);
                }
            }
        };
        let (outcome, seen): (_, Result<_>) = tokio::join!(commit, watch);
        let seen = seen?;
        if seen.is_none() {
            outcome?;
        }
        Ok(seen)
    }
}
