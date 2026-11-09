//! The timeline a promotion creates.
//!
//! `PostgreSQL` names a promoted timeline one past the newest history file it
//! finds, probing upward one number at a time from the timeline it recovered
//! along; it never asks the cluster, so two promotions on different branches
//! can pick the same number. The leader claims the number in the Raft log
//! first, then fills every lower number this directory lacks with a
//! placeholder history file, which the probe only ever tests for existence,
//! so the promotion lands on the claim.

use pgbattery_core::{Error, Result, WalEnd};
use tokio::fs;

use super::Supervisor;
use super::config_files::{with_auto_conf_setting, write_file_durably_in};

/// The timeline a `pg_wal` history file names, from `0000000A.history`.
fn history_timeline(name: &str) -> Option<u32> {
    let hex = name.strip_suffix(".history")?;
    (hex.len() == 8)
        .then(|| u32::from_str_radix(hex, 16).ok())
        .flatten()
}

fn history_file_name(timeline: u32) -> String {
    format!("{timeline:08X}.history")
}

/// A history file for a number this directory never wrote on. Comment lines
/// are all `PostgreSQL`'s parser skips, and nothing reads past existence.
fn placeholder(timeline: u32, claimed: u32) -> String {
    format!(
        "# pgbattery: timeline {timeline} is held so that this directory's next \
         promotion creates timeline {claimed}, which the cluster claimed for it. \
         Nothing was written on timeline {timeline} here.\n"
    )
}

impl Supervisor {
    /// The newest timeline a history file in `pg_wal` names; 1 when there is
    /// none, as timeline 1 has no history file.
    ///
    /// # Errors
    /// `pg_wal` could not be listed.
    pub async fn newest_timeline_history(&self) -> Result<u32> {
        let pg_wal = self.config.pg_data_dir.join("pg_wal");
        let mut entries = fs::read_dir(&pg_wal)
            .await
            .map_err(|e| Error::Postgres(format!("Failed to list {}: {e}", pg_wal.display())))?;
        let mut newest = 1;
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|e| Error::Postgres(format!("Failed to list {}: {e}", pg_wal.display())))?
        {
            if let Some(timeline) = entry.file_name().to_str().and_then(history_timeline) {
                newest = newest.max(timeline);
            }
        }
        Ok(newest)
    }

    /// Make this standby's next promotion create `claimed`: a placeholder for
    /// every lower number from 2 that has no history file here.
    ///
    /// # Errors
    /// A placeholder could not be written durably.
    pub async fn prepare_promotion_onto(&self, claimed: u32) -> Result<()> {
        let pg_wal = self.config.pg_data_dir.join("pg_wal");
        for timeline in 2..claimed {
            let path = pg_wal.join(history_file_name(timeline));
            if fs::try_exists(&path).await.unwrap_or(false) {
                continue;
            }
            write_file_durably_in(&pg_wal, &path, placeholder(timeline, claimed).as_bytes())
                .await?;
        }
        Ok(())
    }

    /// Put this primary back into recovery with no upstream, so that its next
    /// promotion opens a timeline the cluster claims. It replays its own WAL
    /// to the end and waits there.
    ///
    /// # Errors
    /// The stop, the configuration rewrite, `standby.signal`, or the start
    /// failed.
    pub async fn restart_in_recovery(&mut self) -> Result<()> {
        tracing::warn!(
            "Restarting this primary in recovery: its timeline is not the newest one claimed"
        );
        self.stop().await?;
        let path = self.config.pg_data_dir.join("postgresql.auto.conf");
        let existing = fs::read_to_string(&path).await.unwrap_or_default();
        let text = with_auto_conf_setting(&existing, "primary_conninfo", None);
        let text = with_auto_conf_setting(&text, "primary_slot_name", None);
        if text != existing {
            self.write_file_durably(&path, text.as_bytes()).await?;
        }
        self.ensure_standby_signal().await?;
        self.start().await
    }

    /// Where the running server's WAL ends, as `IDENTIFY_SYSTEM` names it.
    ///
    /// # Errors
    /// The server did not answer.
    pub async fn running_wal_end(&self) -> Result<WalEnd> {
        self.session.identify_system().await
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    #[test]
    fn history_files_name_their_timeline_in_hex() {
        assert_eq!(history_timeline("0000000A.history"), Some(10));
        assert_eq!(history_file_name(10), "0000000A.history");
        assert_eq!(history_timeline("000000010000000000000003"), None);
        assert_eq!(history_timeline("0000000A.history.partial"), None);
        assert_eq!(history_timeline("A.history"), None);
    }

    /// `PostgreSQL` reads a history file line by line and skips `#` lines.
    #[test]
    fn a_placeholder_is_comment_only() {
        assert!(placeholder(3, 5).lines().all(|line| line.starts_with('#')));
    }
}
