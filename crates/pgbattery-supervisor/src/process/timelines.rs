//! The timeline a promotion creates.
//!
//! `PostgreSQL` names a promoted timeline one past the newest history file it
//! finds, probing upward one number at a time from the timeline it recovered
//! along; it never asks the cluster, so two promotions on different branches
//! can pick the same number. The leader claims the number in the Raft log
//! first, then fills every lower number this directory lacks with a
//! placeholder history file, which the probe only ever tests for existence,
//! so the promotion lands on the claim.

use pgbattery_core::{Error, Result, parse_hex32};
use tokio::fs;

use super::Supervisor;
use super::config_files::{with_auto_conf_setting, write_file_durably_in};

#[cfg(kani)]
mod proofs;

/// The timeline a `pg_wal` history file names, from `0000000A.history`: eight
/// digits, and upper case only, as `PostgreSQL` has it.
fn history_timeline(name: &str) -> Option<u32> {
    let hex = name.strip_suffix(".history")?;
    let named = hex.len() == 8 && !hex.bytes().any(|b| b.is_ascii_lowercase());
    named.then(|| parse_hex32(hex)).flatten()
}

pub(super) fn history_file_name(timeline: u32) -> String {
    format!("{timeline:08X}.history")
}

/// How a placeholder begins, and no history file of `PostgreSQL`'s does.
const HELD: &str = "# pgbattery: timeline ";

/// A history file for a number this directory never wrote on. Comment lines
/// are all `PostgreSQL`'s parser skips, so to a server that reads it the
/// timeline comes from nowhere (`release_held_timelines`).
fn placeholder(timeline: u32, claimed: u32) -> String {
    format!(
        "{HELD}{timeline} is held so that this directory's next \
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

    /// Whether this directory holds the history of `timeline`, and not only
    /// its place.
    pub(super) async fn knows_history_of(&self, timeline: u32) -> bool {
        let pg_wal = self.config.pg_data_dir.join("pg_wal");
        let history = fs::read_to_string(pg_wal.join(history_file_name(timeline))).await;
        history.is_ok_and(|history| !history.starts_with(HELD))
    }

    /// Remove the history of `timeline`, if it is here.
    pub(super) async fn forget_history_of(&self, timeline: u32) -> Result<()> {
        let pg_wal = self.config.pg_data_dir.join("pg_wal");
        match fs::remove_file(pg_wal.join(history_file_name(timeline))).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
            Ok(()) | Err(_) => Ok(()),
        }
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

    /// Remove the placeholders of a promotion that never came: those past the
    /// newest timeline whose history is known here.
    ///
    /// A standby starts towards the newest history file in its directory. On a
    /// placeholder it finds none of its own WAL to belong there, and waits for
    /// ever without taking a session. The ones further down stay: a standby of
    /// this node fetches every file up to its timeline.
    ///
    /// # Errors
    /// `pg_wal` could not be read, or a placeholder not removed.
    pub(super) async fn release_held_timelines(&self) -> Result<()> {
        let pg_wal = self.config.pg_data_dir.join("pg_wal");
        if !fs::try_exists(&pg_wal).await? {
            // `PostgreSQL` refuses the directory, which has it rebuilt.
            return Ok(());
        }
        for timeline in (2..=self.newest_timeline_history().await?).rev() {
            let path = pg_wal.join(history_file_name(timeline));
            match fs::read_to_string(&path).await {
                Ok(history) if history.starts_with(HELD) => {
                    fs::remove_file(&path).await?;
                    tracing::info!(timeline, "Released a timeline held for a promotion");
                }
                Ok(_) => break,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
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
        // `PostgreSQL` neither writes these nor takes them for its own.
        assert_eq!(history_timeline("0000000a.history"), None);
        assert_eq!(history_timeline("+000000A.history"), None);
    }

    /// `PostgreSQL` reads a history file line by line and skips `#` lines.
    #[test]
    fn a_placeholder_is_comment_only() {
        assert!(placeholder(3, 5).lines().all(|line| line.starts_with('#')));
    }

    /// Timeline 3 is real, so a standby of this node needs 2 as well.
    #[tokio::test]
    async fn a_start_releases_only_what_no_timeline_came_of() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = super::super::fakes::supervisor_running(dir.path(), &[]);
        let pg_wal = dir.path().join("data/pg_wal");
        std::fs::create_dir(&pg_wal).unwrap();
        supervisor.release_held_timelines().await.unwrap();
        supervisor.prepare_promotion_onto(3).await.unwrap();
        let real = "1\t0/3000148\tno recovery target specified\n";
        std::fs::write(pg_wal.join("00000003.history"), real).unwrap();
        supervisor.prepare_promotion_onto(6).await.unwrap();
        assert_eq!(supervisor.newest_timeline_history().await.unwrap(), 5);

        supervisor.release_held_timelines().await.unwrap();
        assert_eq!(supervisor.newest_timeline_history().await.unwrap(), 3);
        assert!(pg_wal.join("00000002.history").exists());
    }
}
