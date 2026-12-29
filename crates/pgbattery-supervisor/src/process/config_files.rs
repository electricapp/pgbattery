//! The files pgbattery manages inside PGDATA: the `postgresql.conf` and
//! `pg_hba.conf` blocks, the start-time write fence in `postgresql.auto.conf`,
//! and the crash-atomic writer every one of them goes through.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use pgbattery_core::{Error, PgAuthMode, Result, WalLevel};
use tokio::fs;
use tokio::io::AsyncWriteExt;

use super::{NO_STANDBY, Supervisor};

fn starts_with_ci(s: &str, prefix: &str) -> bool {
    s.get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

/// The `archive_command` that copies a segment into `dir`. A segment already
/// there is a success, or a shutdown hangs retrying it, so one appears only
/// whole and on disk: `PostgreSQL` recycles its copy on that answer.
fn archive_command(dir: &str) -> String {
    format!(
        "test -f {dir}/%f || {{ cp %p {dir}/%f.tmp && sync {dir}/%f.tmp && \
         mv {dir}/%f.tmp {dir}/%f; }}"
    )
}

/// `postgresql.auto.conf` with the read-only default forced on and every
/// other setting kept. Applied before each postmaster spawns, so a start is
/// never writable before the lease loop opens it.
pub(super) fn with_writes_fenced(existing: &str) -> String {
    with_auto_conf_setting(existing, "default_transaction_read_only", Some("'on'"))
}

/// `postgresql.auto.conf` that follows nobody.
pub(super) fn without_upstream(existing: &str) -> String {
    with_auto_conf_setting(existing, "primary_conninfo", None)
}

/// `postgresql.auto.conf` with a standby's sync list, which names nobody.
///
/// A standby does not use it, and one that is promoted must not go by the names
/// of an earlier term. It is not empty either: commits heed a list that follows
/// an empty one only once the checkpointer has read it, and a failover would
/// wait for the checkpoint that keeps it busy (`Supervisor::commits_wait_for`).
pub(super) fn counting_nobody(existing: &str) -> String {
    let nobody = format!("'{NO_STANDBY}'");
    with_auto_conf_setting(existing, "synchronous_standby_names", Some(&nobody))
}

/// How a `primary_conninfo` for `leader` begins, whatever name follows.
pub(super) fn conninfo_address(leader: SocketAddr) -> String {
    format!("host={} port={} ", leader.ip(), leader.port())
}

/// Whether this `postgresql.auto.conf` attaches the node to a primary other
/// than `leader`; to any, for `None`.
pub(super) fn follows_another(existing: &str, leader: Option<SocketAddr>) -> bool {
    let at_leader = leader.is_some_and(|leader| {
        existing.contains(&format!("primary_conninfo = '{}", conninfo_address(leader)))
    });
    !at_leader && without_upstream(existing) != existing
}

/// `postgresql.auto.conf` with `key` set to `value` (quoted by the caller),
/// or removed for `None`. In place: an existing line keeps its position and
/// duplicates go, so writers of different keys never move each other's lines
/// and each leaves the other's output unchanged.
pub(super) fn with_auto_conf_setting(existing: &str, key: &str, value: Option<&str>) -> String {
    let names_key = |line: &str| {
        let trimmed = line.trim_start();
        starts_with_ci(trimmed, key)
            && trimmed
                .get(key.len()..)
                .is_some_and(|rest| rest.trim_start().starts_with('='))
    };
    let mut lines = Vec::new();
    let mut placed = false;
    for line in existing.lines() {
        if !names_key(line) {
            lines.push(line.to_string());
        } else if let (Some(v), false) = (value, placed) {
            lines.push(format!("{key} = {v}"));
            placed = true;
        }
    }
    if let (Some(v), false) = (value, placed) {
        lines.push(format!("{key} = {v}"));
    }
    let mut text = lines.join("\n");
    if !text.is_empty() {
        text.push('\n');
    }
    text
}

/// Upsert a managed config block between explicit start/end markers.
fn upsert_managed_block(
    existing: &str,
    start_marker: &str,
    end_marker: &str,
    block: &str,
) -> String {
    if let Some(start_idx) = existing.find(start_marker)
        && let Some(end_rel) = existing[start_idx..].find(end_marker)
    {
        let end_idx = start_idx + end_rel + end_marker.len();
        let mut out = String::new();
        let prefix = existing[..start_idx].trim_end();
        if !prefix.is_empty() {
            out.push_str(prefix);
            out.push_str("\n\n");
        }
        out.push_str(block.trim());
        out.push('\n');

        let suffix = existing[end_idx..].trim_start_matches('\n');
        if !suffix.is_empty() {
            out.push('\n');
            out.push_str(suffix);
            if !suffix.ends_with('\n') {
                out.push('\n');
            }
        }
        return out;
    }

    let mut out = existing.trim_end().to_string();
    if !out.is_empty() {
        out.push_str("\n\n");
    }
    out.push_str(block.trim());
    out.push('\n');
    out
}

/// How `pg_hba.conf` and `initdb` name a mode.
///
/// # Errors
/// One that no cluster runs under.
pub(super) fn auth_method(mode: PgAuthMode) -> Result<&'static str> {
    match mode {
        PgAuthMode::Trust => Ok("trust"),
        PgAuthMode::Scram => Ok("scram-sha-256"),
        PgAuthMode::Md5 | PgAuthMode::Peer => Err(Error::Postgres(format!(
            "pg_auth_mode {mode:?} is not supported: use 'scram', or 'trust' on an isolated network"
        ))),
    }
}

const HBA_BEGIN: &str = "# BEGIN pgbattery managed hba";
const HBA_END: &str = "# END pgbattery managed hba";

/// `pg_hba.conf` with pgbattery's rules in it.
///
/// The server goes by the first rule that fits. With passwords ours come first,
/// or a rule from `initdb` would let whoever connects from this host in without
/// one, and so every client of this node's gateway. What an operator puts above
/// them stays there.
fn managed_hba(existing: &str, user: &str, method: &str) -> String {
    if method == "trust" {
        let rules = format!(
            "{HBA_BEGIN} (auth_mode: {method})
host replication {user} 0.0.0.0/0 {method}
host replication {user} ::/0 {method}
host all all 0.0.0.0/0 {method}
host all all ::/0 {method}
{HBA_END}"
        );
        return upsert_managed_block(existing, HBA_BEGIN, HBA_END, &rules);
    }
    let begin = format!("{HBA_BEGIN} (auth_mode: {method})");
    let rules = format!(
        "{begin}
local all all {method}
local replication all {method}
host all all all {method}
host replication all all {method}
{HBA_END}"
    );
    let first = if existing.contains(&begin) {
        existing.to_owned()
    } else {
        let others = upsert_managed_block(existing, HBA_BEGIN, HBA_END, "");
        format!("{rules}\n\n{others}")
    };
    upsert_managed_block(&first, HBA_BEGIN, HBA_END, &rules)
}

/// Durably install `bytes` at `path`, atomically. Returns `true` when the
/// file was (re)written, `false` when the on-disk content already matched
/// and nothing was touched.
///
/// Mirrors the `ensure_standby_signal` discipline for every
/// pgbattery-managed file in PGDATA, with two properties a plain
/// truncate-write-fsync cannot give:
///
/// * **Crash atomicity.** The bytes go to a `.pgbattery-tmp` sibling, which
///   is fsynced and then `rename`d over `path` (atomic within one
///   directory), followed by a directory fsync so the entry itself is
///   durable. At every instant `path` names either the complete old content
///   or the complete new content — never a truncated file. An empty
///   `pg_hba.conf` after a mid-write crash would otherwise cut off
///   pgbattery's own sessions, wedging every SQL probe until an operator
///   intervenes.
/// * **Idempotent skip.** When the existing content already equals `bytes`,
///   nothing is written and no fsync is paid — callers such as
///   `configure_postgresql` regenerate identical config on every `start()`.
///
/// `parent` is the directory whose entry must be durable (PGDATA, or
/// `pg_wal` for a history file).
pub(super) async fn write_file_durably_in(
    parent: &Path,
    path: &Path,
    bytes: &[u8],
) -> Result<bool> {
    if let Ok(existing) = fs::read(path).await
        && existing == bytes
    {
        return Ok(false);
    }

    // `<filename>.pgbattery-tmp` beside the target (rename is only atomic
    // within one filesystem, and appending — rather than replacing — the
    // extension keeps targets like `postgresql.conf` / `postgresql.auto.conf`
    // from ever sharing a staging name.
    let tmp_name = {
        let mut name = path
            .file_name()
            .map_or_else(std::ffi::OsString::new, ToOwned::to_owned);
        name.push(".pgbattery-tmp");
        name
    };
    let tmp_path = path.with_file_name(tmp_name);
    let mut file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp_path)
        .await
        .map_err(|e| Error::Postgres(format!("Failed to open {}: {e}", tmp_path.display())))?;
    file.write_all(bytes)
        .await
        .map_err(|e| Error::Postgres(format!("Failed to write {}: {e}", tmp_path.display())))?;
    file.sync_all()
        .await
        .map_err(|e| Error::Postgres(format!("Failed to fsync {}: {e}", tmp_path.display())))?;
    drop(file);

    fs::rename(&tmp_path, path).await.map_err(|e| {
        Error::Postgres(format!(
            "Failed to move {} into place at {}: {e}",
            tmp_path.display(),
            path.display()
        ))
    })?;

    let parent = parent.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let dir = std::fs::File::open(&parent).map_err(|e| {
            Error::Postgres(format!(
                "Failed to open {} for fsync: {e}",
                parent.display()
            ))
        })?;
        dir.sync_all()
            .map_err(|e| Error::Postgres(format!("Failed to fsync {}: {e}", parent.display())))
    })
    .await
    .map_err(|e| Error::Postgres(format!("fsync task panicked: {e}")))??;
    Ok(true)
}

impl Supervisor {
    /// Configure `PostgreSQL` for HA replication.
    #[allow(
        clippy::too_many_lines,
        reason = "managed conf block is the shipped postgresql.conf surface"
    )]
    pub(super) async fn configure_postgresql(&self) -> Result<()> {
        let conf_path = self.config.pg_data_dir.join("postgresql.conf");
        let hba_path = self.config.pg_data_dir.join("pg_hba.conf");

        // Build configuration additions
        let wal_level_str = match self.config.wal_level {
            WalLevel::Replica => "replica",
            WalLevel::Logical => "logical",
        };

        let (archive_mode, archive_lines) = match &self.config.wal_archive_dir {
            Some(dir) => {
                fs::create_dir_all(dir).await.map_err(|e| {
                    Error::Postgres(format!(
                        "Failed to create WAL archive dir {}: {e}",
                        dir.display()
                    ))
                })?;
                let command = archive_command(&dir.display().to_string()).replace('\'', "''");
                (
                    "on",
                    format!(
                        "archive_mode = on\n\
                         archive_command = '{command}'\n\
                         # Force a segment at least once a minute so PITR has recent WAL \
                         # even under light write load.\n\
                         archive_timeout = 60\n"
                    ),
                )
            }
            None => ("off", "archive_mode = off\n".to_string()),
        };
        let _ = archive_mode; // logged via archive_lines content

        let conf_block = format!(
            r"
# BEGIN pgbattery managed config
listen_addresses = '*'
port = {}
wal_level = '{}'
# A node takes up three while it streams and is cloned, and two slots. One that
# finds no room confirms nothing.
max_wal_senders = 64
max_replication_slots = 64
wal_sender_timeout = '{}s'
# A primary ignores what a standby reports while its walsender still catches
# up. A standby that reconnects with nothing left to fetch reports again only
# after this long (10 s by default), and the commits it holds wait with it.
wal_receiver_status_interval = '1s'
hot_standby = on
hot_standby_feedback = on
# A standby can neither lead nor follow a new leader before it has replayed what
# it received. A query in the way of that is cancelled at once, not after 30 s.
max_standby_streaming_delay = 0
max_standby_archive_delay = 0
wal_keep_size = '1GB'
# Backstop against a stuck/orphaned replication slot pinning WAL until the
# disk fills: past this bound PG invalidates the slot (its consumer must
# rebuild) rather than retaining WAL without limit. The primary defense is
# dropping orphaned slots on demote (drop_inactive_replica_slots); this caps
# the damage from any slot that survives (e.g. a long-down member's slot on
# the live leader).
max_slot_wal_keep_size = '10GB'
synchronous_commit = on
# A primary that replays its WAL in place comes back still the leader, and
# replay ends at a damaged record as it does at the end of the log. Exiting
# instead has the node stand for election, and open only if it has all the WAL
# of a majority.
restart_after_crash = off
{}wal_log_hints = on  # Required for pg_rewind

# Connection settings
max_connections = 200

# Performance tuning
shared_buffers = '128MB'
effective_cache_size = '512MB'
# END pgbattery managed config
",
            self.config.pg_port,
            wal_level_str,
            super::PEER_LIVENESS_TIMEOUT.as_secs(),
            archive_lines
        );

        let conf_existing = fs::read_to_string(&conf_path)
            .await
            .map_err(|e| Error::Postgres(format!("Failed to read postgresql.conf: {e}")))?;
        let conf_updated = upsert_managed_block(
            &conf_existing,
            "# BEGIN pgbattery managed config",
            "# END pgbattery managed config",
            &conf_block,
        );
        self.write_file_durably(&conf_path, conf_updated.as_bytes())
            .await?;

        let method = auth_method(self.config.pg_auth_mode)?;
        if self.config.pg_auth_mode == PgAuthMode::Trust {
            // A property of the configuration, not of this start: once per
            // process, or every restart repeats it.
            static TRUST_WARNED: std::sync::Once = std::sync::Once::new();
            TRUST_WARNED.call_once(|| {
                tracing::warn!(
                    "pg_auth_mode is 'trust': any client that can reach the PostgreSQL \
                     port has unauthenticated superuser access — run the cluster on an \
                     isolated network"
                );
            });
        }
        let hba_existing = fs::read_to_string(&hba_path)
            .await
            .map_err(|e| Error::Postgres(format!("Failed to read pg_hba.conf: {e}")))?;
        let hba_updated = managed_hba(&hba_existing, &self.config.pg_user, method);
        self.write_file_durably(&hba_path, hba_updated.as_bytes())
            .await?;

        tracing::debug!("PostgreSQL configured for replication");

        Ok(())
    }

    /// Force the read-only default on before a postmaster spawns: whatever the
    /// lease loop last persisted, this start refuses client writes until the
    /// lease loop opens them again. A missing file is empty; any other read
    /// failure stops the start rather than rewrite settings it could not read.
    pub(super) async fn fence_writes_at_start(&self) -> Result<()> {
        self.rewrite_auto_conf(with_writes_fenced).await.map(drop)
    }

    /// Put `postgresql.auto.conf` through `change`. True when that changed it.
    pub(super) async fn rewrite_auto_conf(
        &self,
        change: impl FnOnce(&str) -> String,
    ) -> Result<bool> {
        let existing = self.read_auto_conf().await?;
        let changed = change(&existing);
        if changed == existing {
            return Ok(false);
        }
        self.write_file_durably(&self.auto_conf_path(), changed.as_bytes())
            .await?;
        Ok(true)
    }

    pub(super) fn auto_conf_path(&self) -> PathBuf {
        self.config.pg_data_dir.join("postgresql.auto.conf")
    }

    /// `postgresql.auto.conf`, empty when there is none. One that cannot be
    /// read is an error: written back as empty, it would lose every setting
    /// an operator made with `ALTER SYSTEM`.
    pub(super) async fn read_auto_conf(&self) -> Result<String> {
        let path = self.auto_conf_path();
        match fs::read_to_string(&path).await {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
            read => {
                read.map_err(|e| Error::Postgres(format!("could not read {}: {e}", path.display())))
            }
        }
    }

    /// Durably install `bytes` at `path` (see [`write_file_durably_in`]).
    pub(super) async fn write_file_durably(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        write_file_durably_in(&self.config.pg_data_dir, path, bytes)
            .await
            .map(|_| ())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    /// `PostgreSQL` recycles a segment once the command succeeds, so a retry
    /// must not take what a failed copy left for the archived segment.
    #[test]
    fn a_copy_that_dies_midway_is_not_an_archived_segment() {
        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("archive");
        std::fs::create_dir(&archive).unwrap();
        let segment = dir.path().join("000000010000000000000001");
        std::fs::write(&segment, vec![7_u8; 1024 * 1024]).unwrap();
        let command = archive_command(archive.to_str().unwrap())
            .replace("%p", segment.to_str().unwrap())
            .replace("%f", "000000010000000000000001");
        let run = |script: &str| {
            std::process::Command::new("sh")
                .args(["-c", script])
                .status()
                .unwrap()
                .success()
        };

        assert!(!run(&format!("ulimit -f 512; {command}")), "disk full");
        assert!(run(&command), "the retry");
        let archived = archive.join("000000010000000000000001");
        assert_eq!(std::fs::read(&archived).unwrap().len(), 1024 * 1024);
        assert!(run(&command), "already archived");
    }

    /// The method of the first rule for a connection of `kind`, by its first
    /// two columns: how the server chooses one.
    fn first_rule<'a>(hba: &'a str, kind: &str, database: &str) -> Option<&'a str> {
        hba.lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>())
            .find(|rule| rule.first() == Some(&kind) && rule.get(1) == Some(&database))
            .and_then(|rule| rule.last().copied())
    }

    /// The gateway connects from this host, so what `initdb` trusts there would
    /// be every client.
    #[test]
    fn with_passwords_nobody_gets_in_without_one() {
        let from_initdb = "# rules\nlocal all all trust\nhost all all 127.0.0.1/32 trust\n\
                           local replication all trust\n\
                           host replication all 127.0.0.1/32 trust\n";
        let trusted = managed_hba(from_initdb, "postgres", "trust");
        assert_eq!(managed_hba(&trusted, "postgres", "trust"), trusted);
        for before in [from_initdb, &trusted, ""] {
            let hba = managed_hba(before, "postgres", "scram-sha-256");
            for kind in ["local", "host"] {
                for database in ["all", "replication"] {
                    let method = first_rule(&hba, kind, database);
                    assert_eq!(method, Some("scram-sha-256"), "{kind} {database} in\n{hba}");
                }
            }
            assert_eq!(hba.matches(HBA_BEGIN).count(), 1, "{hba}");
            assert_eq!(managed_hba(&hba, "postgres", "scram-sha-256"), hba);
        }
    }

    #[test]
    fn a_rule_an_operator_puts_above_ours_stays_above() {
        let ours = managed_hba("", "postgres", "scram-sha-256");
        let with_theirs = format!("host all all 10.9.0.0/16 reject\n\n{ours}");
        let kept = managed_hba(&with_theirs, "postgres", "scram-sha-256");
        assert_eq!(first_rule(&kept, "host", "all"), Some("reject"), "{kept}");
    }

    #[tokio::test]
    async fn write_file_durably_atomic_and_idempotent() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pg_hba.conf");

        // Fresh write installs the content and reports having written.
        assert!(
            write_file_durably_in(dir.path(), &path, b"generation 1\n")
                .await
                .unwrap()
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"generation 1\n");

        // Identical content: nothing touched — same inode, same mtime, and
        // the call reports the skip.
        let before = std::fs::metadata(&path).unwrap();
        assert!(
            !write_file_durably_in(dir.path(), &path, b"generation 1\n")
                .await
                .unwrap()
        );
        let after = std::fs::metadata(&path).unwrap();
        assert_eq!(before.ino(), after.ino());
        assert_eq!(before.mtime_nsec(), after.mtime_nsec());
        assert_eq!(before.mtime(), after.mtime());

        // Changed content replaces the file whole (rename swaps the inode)
        // and leaves no staging file behind.
        assert!(
            write_file_durably_in(dir.path(), &path, b"generation 2\n")
                .await
                .unwrap()
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"generation 2\n");
        assert_ne!(before.ino(), std::fs::metadata(&path).unwrap().ino());
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.file_name()))
            .filter(|n| n.to_string_lossy().contains("pgbattery-tmp"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "staging file left behind: {leftovers:?}"
        );
    }

    /// A former primary's `postgresql.auto.conf` holds the `off` the lease
    /// loop last wrote; starting on it would make the node writable before
    /// Raft says it may be. Every start forces the default back on.
    #[test]
    fn every_start_comes_up_fenced() {
        let unfenced = "# Do not edit this file manually!\n\
                        default_transaction_read_only = 'off'\n\
                        synchronous_standby_names = 'FIRST 1 (a, b)'\n";
        let fenced = with_writes_fenced(unfenced);
        assert!(fenced.contains("default_transaction_read_only = 'on'"));
        assert!(!fenced.contains("'off'"));
        assert!(fenced.contains("synchronous_standby_names = 'FIRST 1 (a, b)'"));
        assert_eq!(
            with_writes_fenced(&fenced),
            fenced,
            "a fenced file is left alone"
        );
        assert!(with_writes_fenced("").contains("default_transaction_read_only = 'on'"));
    }

    #[test]
    fn test_upsert_block_appends_when_absent() {
        let result = upsert_managed_block("", "# BEGIN", "# END", "# BEGIN\ncontent\n# END");
        assert!(result.contains("content"));
    }

    #[test]
    fn test_upsert_block_replaces_existing() {
        let existing = "before\n\n# BEGIN\nold\n# END\n\nafter\n";
        let new_block = "# BEGIN\nnew\n# END";
        let result = upsert_managed_block(existing, "# BEGIN", "# END", new_block);
        assert!(result.contains("new"), "new content missing");
        assert!(!result.contains("old"), "old content not replaced");
        assert!(result.contains("before"), "prefix stripped");
        assert!(result.contains("after"), "suffix stripped");
    }

    #[test]
    fn test_upsert_block_idempotent() {
        let block = "# BEGIN\ncontent\n# END";
        let first = upsert_managed_block("", "# BEGIN", "# END", block);
        let second = upsert_managed_block(&first, "# BEGIN", "# END", block);
        // Applying the same block twice must produce the same result.
        assert_eq!(first.trim(), second.trim());
    }
}
