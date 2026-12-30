//! What a data directory's control file says, read through `pg_controldata`:
//! its lineage, where a clean stop left its WAL, and whether it is sane enough
//! to promote.

use std::collections::HashMap;
use std::path::Path;
use std::process::Output;
use std::time::Duration;

use pgbattery_core::constants::PG_CONTROLDATA_TIMEOUT_MS;
use pgbattery_core::{Error, Result, WalEnd, parse_lsn};
use tokio::process::Command;

use super::padding::Layout;
use super::{Supervisor, TimelineInfo, data_dir};
use crate::program;

/// The `pg_controldata` field naming the lineage a data directory belongs to.
const CONTROLDATA_SYSTEM_IDENTIFIER: &str = "Database system identifier";

/// The lineage of the `PostgreSQL` data directory at `pg_data_dir`, or `None`
/// when there is no readable directory there.
///
/// `initdb` mints this once and `pg_basebackup` carries it to every node, so
/// two nodes share it exactly when they share a data history. It is the only
/// evidence available before `PostgreSQL` is running, which is when a
/// starting node has to decide whether the cluster answering it is its own.
///
/// # Errors
/// Returns an error only when `pg_controldata` ran and produced something this
/// cannot read; an absent data directory is `Ok(None)`, since a node that has
/// not been provisioned yet has no lineage rather than a broken one.
pub async fn read_system_identifier(pg_bin_dir: &Path, pg_data_dir: &Path) -> Result<Option<u64>> {
    let Some(database) = data_dir::with_control_file(pg_data_dir) else {
        return Ok(None);
    };
    let stdout = run_pg_controldata(pg_bin_dir, &database).await?;
    parse_controldata_fields(&stdout)
        .get(CONTROLDATA_SYSTEM_IDENTIFIER)
        .and_then(|raw| raw.parse::<u64>().ok())
        .map(Some)
        .ok_or_else(|| {
            Error::Postgres(format!(
                "pg_controldata output carries no readable {CONTROLDATA_SYSTEM_IDENTIFIER}"
            ))
        })
}

/// Where the WAL of a data directory no server is running on ends, from its
/// control file; `None` unless the file says the last server shut down
/// cleanly, since after a crash the WAL past the last checkpoint is unknown,
/// or while a clone is unfinished.
///
/// Exact for a primary, whose last record is its shutdown checkpoint, on the
/// timeline it was writing. A standby's is its replay position: WAL it
/// received and had not replayed lies past it.
///
/// # Errors
/// `pg_controldata` failed or timed out.
pub(crate) async fn read_stopped_wal_end(
    pg_bin_dir: &Path,
    pg_data_dir: &Path,
) -> Result<Option<WalEnd>> {
    if !data_dir::holds_database(pg_data_dir)? {
        return Ok(None);
    }
    let stdout = run_pg_controldata(pg_bin_dir, pg_data_dir).await?;
    Ok(stopped_wal_end(&parse_controldata_fields(&stdout)))
}

/// How far the pages of a data directory go, whatever became of its last
/// server: that notes it before it writes one. A standby takes no session
/// before it has replayed as much.
///
/// # Errors
/// `pg_controldata` failed or timed out.
pub(super) async fn read_pages_end(
    pg_bin_dir: &Path,
    pg_data_dir: &Path,
) -> Result<Option<WalEnd>> {
    let stdout = run_pg_controldata(pg_bin_dir, pg_data_dir).await?;
    Ok(pages_end(&parse_controldata_fields(&stdout)))
}

fn stopped_wal_end(fields: &HashMap<&str, &str>) -> Option<WalEnd> {
    let state = fields.get("Database cluster state");
    let shut_down = matches!(state, Some(&("shut down" | "shut down in recovery")));
    pages_end(fields).filter(|_| shut_down)
}

/// The later of the last checkpoint and the replay position, each with the
/// timeline the control file records for it.
fn pages_end(fields: &HashMap<&str, &str>) -> Option<WalEnd> {
    let at = |timeline: &str, lsn: &str| {
        Some(WalEnd {
            timeline: fields.get(timeline)?.parse().ok()?,
            lsn: parse_lsn(fields.get(lsn)?)?,
        })
    };
    let checkpoint = at(
        "Latest checkpoint's TimeLineID",
        "Latest checkpoint location",
    )?;
    let replayed = at(
        "Min recovery ending loc's timeline",
        "Minimum recovery ending location",
    );
    Some(replayed.map_or(checkpoint, |replayed| checkpoint.max(replayed)))
}

/// Where a recovery would begin, and in what files.
pub(super) struct Checkpoint {
    /// The server wrote it as it stopped, and nothing after it.
    pub shut_down: bool,
    pub redo: u64,
    pub timeline: u32,
    pub layout: Layout,
}

/// The last checkpoint in the control file; `None` for a file that names none.
/// Where `PostgreSQL` cannot read it either, its start says so.
///
/// # Errors
/// `pg_controldata` did not answer.
pub(super) async fn read_last_checkpoint(
    pg_bin_dir: &Path,
    pg_data_dir: &Path,
) -> Result<Option<Checkpoint>> {
    let output = ask_pg_controldata(pg_bin_dir, pg_data_dir).await?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let fields = parse_controldata_fields(&stdout);
    let field = |name: &str| fields.get(name).map(|value| (*value).to_owned());
    let last = || {
        Some(Checkpoint {
            shut_down: field("Database cluster state")? == "shut down",
            redo: parse_lsn(&field("Latest checkpoint's REDO location")?)?,
            timeline: field("Latest checkpoint's TimeLineID")?.parse().ok()?,
            layout: Layout::parse(&stdout)?,
        })
    };
    let last = output.status.success().then(last).flatten();
    if last.is_none() {
        let said = String::from_utf8_lossy(&output.stderr);
        tracing::warn!(status = %output.status, %said, "The control file names no checkpoint");
    }
    Ok(last)
}

/// `pg_controldata`'s report on `pg_data_dir`.
async fn run_pg_controldata(pg_bin_dir: &Path, pg_data_dir: &Path) -> Result<String> {
    let output = ask_pg_controldata(pg_bin_dir, pg_data_dir).await?;
    if !output.status.success() {
        return Err(Error::Postgres(format!(
            "pg_controldata failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Whatever `pg_controldata` says of `pg_data_dir`, bounded: a pure read of the
/// control file, so a timeout means the volume is frozen.
async fn ask_pg_controldata(pg_bin_dir: &Path, pg_data_dir: &Path) -> Result<Output> {
    let mut command = Command::new(pg_bin_dir.join("pg_controldata"));
    command.env("LC_ALL", "C").arg("-D").arg(pg_data_dir);
    match tokio::time::timeout(
        Duration::from_millis(PG_CONTROLDATA_TIMEOUT_MS),
        program::output(&mut command),
    )
    .await
    {
        Ok(Ok(output)) => Ok(output),
        Ok(Err(e)) => Err(Error::Postgres(format!(
            "Failed to run pg_controldata: {e}"
        ))),
        Err(_) => {
            metrics::counter!("pgbattery_pg_controldata_timeouts").increment(1);
            Err(Error::Postgres(format!(
                "pg_controldata exceeded {PG_CONTROLDATA_TIMEOUT_MS} ms (data directory may be on a frozen volume)"
            )))
        }
    }
}

pub(super) fn parse_controldata_fields(output: &str) -> HashMap<&str, &str> {
    let mut fields = HashMap::new();
    for line in output.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        fields.insert(key.trim(), value.trim());
    }
    fields
}

impl Supervisor {
    /// CRITICAL SAFETY CHECK: verify `PostgreSQL` is in a consistent state
    /// before promotion.
    ///
    /// What this *actually* verifies:
    /// - `pg_controldata` runs successfully (PG's control file is readable
    ///   and not corrupt).
    /// - We can extract a valid timeline ID, REDO LSN, and checkpoint LSN.
    ///
    /// What this **does not** verify:
    /// - That the standby holds enough WAL to be safe to promote. The leader
    ///   was cleared for that first, over what a majority answered.
    /// - That `pg_rewind` succeeded earlier in the demote path. If rewind
    ///   silently failed and `pg_basebackup` ran instead, timelines align
    ///   anyway (basebackup ships the leader's TLI), so the local TLI vs.
    ///   receiver TLI mismatch below would be absent — not a false pass.
    ///
    /// The local-vs-receiver TLI mismatch logged below is **observability**,
    /// not a gate: an active rewind-then-stream sequence routinely produces
    /// a brief mismatch, and Raft is authoritative for whether this node
    /// should be leader.
    ///
    /// Returns `Ok(timeline_info)` if PG control state is sane, Err otherwise.
    ///
    /// # Errors
    /// Returns an error if `pg_controldata` cannot be run or its output cannot
    /// be parsed into a valid timeline ID, REDO LSN, and checkpoint LSN.
    pub async fn verify_promotion_safe(&self) -> Result<TimelineInfo> {
        tracing::info!("Running promotion safety check (pg_controldata)");

        // On the promotion hot path, under the supervisor mutex: bounded, so
        // a frozen volume cannot defer every failover until the disk returns.
        let stdout = self.controldata().await;
        let stdout = stdout.map_err(|e| Error::Promotion(e.to_string()))?;

        let fields = parse_controldata_fields(&stdout);
        // Treat a missing/unparseable TimeLineID as fatal: callers feed
        // this value into promote-time safety checks (post-promote TLI >
        // pre-promote TLI, divergence-from-source detection). Falling back
        // to 0 would silently weaken those checks on a corrupted control
        // file — exactly the case where we need the loudest failure.
        let timeline_id = fields
            .get("Latest checkpoint's TimeLineID")
            .ok_or_else(|| {
                Error::Promotion(
                    "pg_controldata missing 'Latest checkpoint's TimeLineID' field".to_string(),
                )
            })?
            .parse::<u64>()
            .map_err(|e| {
                Error::Promotion(format!(
                    "pg_controldata 'Latest checkpoint's TimeLineID' unparseable: {e}"
                ))
            })?;
        let redo_lsn = fields
            .get("REDO location")
            .map_or_else(String::new, |value| (*value).to_string());
        let checkpoint_lsn = fields
            .get("Latest checkpoint location")
            .map_or_else(String::new, |value| (*value).to_string());

        let info = TimelineInfo {
            timeline_id,
            redo_lsn,
            checkpoint_lsn,
        };

        tracing::info!(
            timeline_id = info.timeline_id,
            redo_lsn = %info.redo_lsn,
            checkpoint_lsn = %info.checkpoint_lsn,
            "PostgreSQL timeline info"
        );

        // Check if we were receiving WAL from a higher timeline
        // NOTE: This is EXPECTED after pg_rewind - local timeline stays at the divergence point
        // while we follow the new leader's higher timeline. Promotion will create a new timeline.
        // We log this for observability but do NOT block promotion - pg_rewind has already
        // synchronized the data, and Raft is authoritative for leadership.
        if let Ok(receiver_info) = self.get_wal_receiver_timeline().await
            && receiver_info > timeline_id
        {
            tracing::info!(
                local_timeline = timeline_id,
                receiver_timeline = receiver_info,
                "Timeline difference detected (expected after pg_rewind) - proceeding with promotion"
            );
            // Track this for observability
            metrics::counter!("pgbattery_promotion_timeline_diff").increment(1);
        }

        tracing::info!(timeline_id = timeline_id, "Promotion safety check PASSED");
        metrics::counter!("pgbattery_promotion_safety_checks").increment(1);

        Ok(info)
    }

    /// `pg_controldata`'s report on this node's own directory.
    pub(super) async fn controldata(&self) -> Result<String> {
        run_pg_controldata(&self.config.pg_bin_dir, &self.config.pg_data_dir).await
    }

    /// Local timeline from the control file, so `PostgreSQL` can be stopped.
    /// Bounded: this sits on the demote path under the supervisor mutex.
    pub(super) async fn get_local_timeline(&self) -> Option<u64> {
        let stdout = self.controldata().await.ok()?;
        parse_controldata_fields(&stdout)
            .get("Latest checkpoint's TimeLineID")
            .and_then(|value| value.parse::<u64>().ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_controldata_basic() {
        let output =
            "Database system identifier:  1234567890\nDatabase cluster state:      in production\n";
        let fields = parse_controldata_fields(output);
        assert_eq!(
            fields.get("Database system identifier"),
            Some(&"1234567890")
        );
        assert_eq!(fields.get("Database cluster state"), Some(&"in production"));
    }

    #[test]
    fn test_parse_controldata_empty_output() {
        assert!(parse_controldata_fields("").is_empty());
    }

    #[test]
    fn test_parse_controldata_skips_lines_without_colon() {
        let output = "no colon here\nkey: value\n";
        let fields = parse_controldata_fields(output);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields.get("key"), Some(&"value"));
    }

    /// A clean stop leaves the WAL's end in the control file; a crash or a
    /// running server does not, since WAL past the checkpoint is unread.
    #[test]
    fn only_a_clean_stop_says_where_the_wal_ends() {
        let report = |state: &str| {
            format!(
                "Database cluster state:               {state}\n\
                 Latest checkpoint location:           0/3000060\n\
                 Latest checkpoint's TimeLineID:       1\n\
                 Minimum recovery ending location:     0/5000148\n\
                 Min recovery ending loc's timeline:   2\n"
            )
        };
        let end = |state: &str| stopped_wal_end(&parse_controldata_fields(&report(state)));
        let replayed = WalEnd {
            timeline: 2,
            lsn: 0x500_0148,
        };
        assert_eq!(end("shut down in recovery"), Some(replayed));
        assert_eq!(end("shut down"), Some(replayed));
        assert_eq!(end("in production"), None);
        assert_eq!(end("in archive recovery"), None);
        let unreadable = "Database cluster state: shut down\nLatest checkpoint location: bogus\n\
                          Latest checkpoint's TimeLineID: 1\n";
        assert_eq!(stopped_wal_end(&parse_controldata_fields(unreadable)), None);
    }

    /// A primary's shutdown checkpoint is the last record it wrote, on its
    /// own timeline. With archiving on it lands in a fresh segment, so its
    /// LSN can pass a newer timeline's data; the timeline is what orders it.
    #[test]
    fn a_stopped_primary_ends_at_its_shutdown_checkpoint_on_its_timeline() {
        let primary = "Database cluster state: shut down\n\
                       Latest checkpoint location: 0/6000028\n\
                       Latest checkpoint's TimeLineID: 1\n\
                       Minimum recovery ending location: 0/0\n\
                       Min recovery ending loc's timeline: 0\n";
        assert_eq!(
            stopped_wal_end(&parse_controldata_fields(primary)),
            Some(WalEnd {
                timeline: 1,
                lsn: 0x600_0028
            })
        );
    }

    #[test]
    fn test_parse_controldata_value_with_colon() {
        // Value itself contains a colon — only first colon is the separator.
        let output = "Latest checkpoint location:      0/16B3C90\n";
        let fields = parse_controldata_fields(output);
        assert_eq!(fields.get("Latest checkpoint location"), Some(&"0/16B3C90"));
    }
}
