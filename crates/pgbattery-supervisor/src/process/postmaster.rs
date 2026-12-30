//! The postmaster's lifecycle: `initdb`, start, readiness, stop, reload, and
//! telling an exit that refused the data directory apart from any other.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use pgbattery_core::constants::{
    OLDEST_PG_MAJOR, PG_CTL_RELOAD_TIMEOUT_MS, PG_CTL_STOP_TIMEOUT_MS,
};
use pgbattery_core::{Error, PgAuthMode, Result};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::time::sleep;

use super::Supervisor;
use super::config_files::{auth_method, without_upstream};
use super::data_dir;
use super::locks::release_if_stale;
use crate::program;

/// How long a start waits for a standby to be consistent. The next pass looks
/// again.
const CONSISTENCY_BUDGET: Duration = Duration::from_secs(5);

/// What a liveness poll found of the postmaster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostmasterState {
    /// This node started it and it is still running.
    Running,
    /// It was running under this node and has exited — a crash, and the
    /// node's cue to hand off. `code` is its exit code, `None` when a signal
    /// ended it; whether the exit refused the data directory is decided at
    /// startup, from what the postmaster wrote (`exit_was_a_refusal`).
    Exited { code: Option<i32> },
    /// This node is not running one: never started this boot, deliberately
    /// stopped, or left down after a start that would not open.
    NotRunning,
}

/// Whether a postmaster's exit was it giving up on the data directory: a
/// nonzero exit, and `fault`, the last line of its stderr that named a
/// data-directory fault ([`data_directory_fault`]).
///
/// `code` is `None` when a signal killed it: a `SIGKILL` from outside — a
/// test, an operator, the OOM killer — says nothing about the directory, and
/// the answer decides whether it is discarded and cloned from the leader. A
/// postmaster that panics over the directory ends itself by one.
fn exit_was_a_refusal(code: Option<i32>, fault: Option<&str>) -> bool {
    fault.is_some_and(|fault| code.map_or_else(|| fault.contains("PANIC:  "), |code| code != 0))
}

/// Whether a line of the postmaster's stderr is it refusing the data
/// directory itself: a fault no restart changes, which only a rewind or a
/// clone repairs. Anything else — a port clash, shared memory, a bad setting
/// — is retried, never cloned over. Matches `PostgreSQL`'s English messages.
pub(super) fn data_directory_fault(line: &str) -> bool {
    const FAULTS: &[&str] = &[
        "is not a child of this server's history",
        "does not contain minimum recovery point",
        "could not locate a valid checkpoint record",
        "could not locate required checkpoint record",
        "could not find redo location",
        "invalid checkpoint record",
        "invalid primary checkpoint record",
        "database files are incompatible with server",
        "incorrect checksum in control file",
        "WAL file is from different database system",
        "is not a valid data directory",
        "but previous recovered WAL file came from timeline",
        // `could not read file "…": read 0 of 16`: a file shorter than it was
        // written, by a disk that lost a flush. A read error says why instead.
        "\": read ",
    ];
    /// Said without a severity: it looks for this file before it has a log.
    const NO_CONTROL_FILE: &str = "global/pg_control\": No such file or directory";
    line.ends_with(NO_CONTROL_FILE)
        || (line.contains("FATAL:  ") || line.contains("PANIC:  "))
            && FAULTS.iter().any(|fault| line.contains(fault))
}

/// Whether a line is the walreceiver passing on that its leader has no more of
/// the WAL this server needs next. No view says so to a server that takes no
/// session yet.
fn wal_was_recycled(line: &str) -> bool {
    line.contains("could not receive data from WAL stream: ERROR:  requested WAL segment")
        && line.contains("has already been removed")
}

/// Relay the postmaster's stderr into our own log until the pipe closes,
/// which it does when `PostgreSQL` exits; returns the last line that named a
/// data-directory fault. Sets `wal_recycled` once a line says so.
async fn relay_postgres_log(
    stderr: tokio::process::ChildStderr,
    wal_recycled: Arc<AtomicBool>,
) -> Option<String> {
    let mut lines = BufReader::new(stderr).lines();
    let mut level = tracing::Level::INFO;
    let mut fault = None;
    while let Ok(Some(line)) = lines.next_line().await {
        level = pg_line_level(&line, level);
        match level {
            tracing::Level::ERROR => tracing::error!(target: "postgres", "{line}"),
            tracing::Level::WARN => tracing::warn!(target: "postgres", "{line}"),
            tracing::Level::INFO => tracing::info!(target: "postgres", "{line}"),
            _ => tracing::debug!(target: "postgres", "{line}"),
        }
        if wal_was_recycled(&line) {
            wal_recycled.store(true, Ordering::Release);
        }
        if data_directory_fault(&line) {
            fault = Some(line);
        }
    }
    fault
}

/// Level to relay one line of `PostgreSQL`'s stderr at, from its own
/// severity tag: PANIC ends the server (error); FATAL, ERROR and WARNING end
/// a session or a statement, not pgbattery (warn). A detail line (DETAIL,
/// HINT, STATEMENT, …) or an untagged continuation belongs to the message
/// before it and keeps its level. The first tag on the line wins, so SQL
/// quoted in a STATEMENT cannot raise it.
fn pg_line_level(line: &str, previous: tracing::Level) -> tracing::Level {
    use tracing::Level;
    const TAGS: &[(&str, Option<Level>)] = &[
        ("PANIC:  ", Some(Level::ERROR)),
        ("FATAL:  ", Some(Level::WARN)),
        ("ERROR:  ", Some(Level::WARN)),
        ("WARNING:  ", Some(Level::WARN)),
        ("LOG:  ", Some(Level::INFO)),
        ("INFO:  ", Some(Level::INFO)),
        ("NOTICE:  ", Some(Level::INFO)),
        ("DEBUG1:  ", Some(Level::DEBUG)),
        ("DEBUG2:  ", Some(Level::DEBUG)),
        ("DEBUG3:  ", Some(Level::DEBUG)),
        ("DEBUG4:  ", Some(Level::DEBUG)),
        ("DEBUG5:  ", Some(Level::DEBUG)),
        ("DETAIL:  ", None),
        ("HINT:  ", None),
        ("CONTEXT:  ", None),
        ("STATEMENT:  ", None),
        ("QUERY:  ", None),
        ("LOCATION:  ", None),
    ];
    TAGS.iter()
        .filter_map(|(tag, level)| line.find(tag).map(|at| (at, *level)))
        .min_by_key(|(at, _)| *at)
        .and_then(|(_, level)| level)
        .unwrap_or(previous)
}

impl Supervisor {
    /// Check if the `PostgreSQL` child process is still running.
    ///
    /// Returns:
    /// - Ok(true): Process is alive
    /// - Ok(false): Process died/exited (zombie)
    /// - Err: System error checking status
    ///
    /// # Errors
    /// Returns an error if the OS call to check process status fails.
    pub fn is_alive(&mut self) -> Result<bool> {
        Ok(self.postmaster_state()? == PostmasterState::Running)
    }

    /// Whether this node owns a postmaster at all — false when it has not
    /// started one, stopped one, or already reaped one that exited.
    ///
    /// The cheap half of [`Self::postmaster_state`], for callers that only
    /// need "is there a server to talk to" and hold `&self`.
    #[must_use]
    pub const fn has_postmaster(&self) -> bool {
        self.child.is_some()
    }

    /// Poll the postmaster, distinguishing one that exited from one this node
    /// is not running.
    ///
    /// The difference is load-bearing: an exit under us is a crash and the
    /// node hands off, while a postmaster we never started (or deliberately
    /// stopped) is a state the reconcile loop repairs. Collapsing them is why
    /// a restore has to hold the supervisor lock from `stop` to `start` — the
    /// reconciler would otherwise read the gap as a crash and shut the node
    /// down mid-restore. An exit reads as one to every poll until the next
    /// `start` or `stop`.
    ///
    /// # Errors
    /// Returns an error if the OS call to check process status fails.
    pub fn postmaster_state(&mut self) -> Result<PostmasterState> {
        let Some(child) = &mut self.child else {
            return Ok(self.exited.unwrap_or(PostmasterState::NotRunning));
        };
        // try_wait() returns Ok(Some(status)) if exited, Ok(None) if still running
        match child.try_wait() {
            Ok(Some(status)) => {
                tracing::error!(
                    exit_status = ?status,
                    "PostgreSQL process exited unexpectedly"
                );
                // Reaped: the zombie is gone, and the exit is recorded instead.
                self.child = None;
                let exited = PostmasterState::Exited {
                    code: status.code(),
                };
                self.exited = Some(exited);
                // Clear the role gauge on the running→exited transition so
                // monitoring does not show a stale primary/standby role
                // after a crash.
                metrics::gauge!("pgbattery_pg_is_primary").set(0.0);
                Ok(exited)
            }
            Ok(None) => Ok(PostmasterState::Running),
            Err(e) => Err(Error::Postgres(format!(
                "Failed to check process status: {e}"
            ))),
        }
    }

    /// The line in which the postmaster that just exited with `code` refused
    /// its data directory, read from what it wrote before its stderr closed.
    async fn refusal(&mut self, code: Option<i32>) -> Option<String> {
        const DRAIN: Duration = Duration::from_secs(2);
        let fault = match self.log_relay.take() {
            Some(relay) => tokio::time::timeout(DRAIN, relay)
                .await
                .ok()
                .and_then(std::result::Result::ok)
                .flatten(),
            None => None,
        };
        fault.filter(|fault| exit_was_a_refusal(code, Some(fault)))
    }

    /// Create a new cluster's database. Only a bootstrap does: anywhere else a
    /// directory without one is repaired by a clone, and an `initdb` would mint
    /// a lineage no peer follows.
    ///
    /// # Errors
    /// There is no password for its superuser, the directory could not be
    /// cleared, or `initdb` failed.
    pub async fn initialize(&mut self) -> Result<()> {
        let password = self.session.target().password("postgres").await?;
        let incoming = data_dir::begin(&self.config.pg_data_dir, Vec::new()).await?;
        self.init_db(&incoming.dir, &password).await?;
        self.replace_with(&incoming.dir).await
    }

    /// Start `PostgreSQL` on an existing data directory. A primary that did not
    /// stop cleanly comes up as a standby. A standby may take no session yet
    /// when this returns.
    ///
    /// It follows nobody. Whoever it followed last may have lost WAL since, and
    /// written other WAL in its place, which a standby takes for the rest of its
    /// own. It follows a leader once the running server has shown where it
    /// stands (`start_on`, or a pass).
    ///
    /// # Errors
    /// `PostgresRefusedToOpen` when there is no data directory or the
    /// postmaster refused it; otherwise configuration, launch, or readiness
    /// failures.
    pub async fn start(&mut self) -> Result<()> {
        self.complete_replacement().await?;
        self.rewrite_auto_conf(without_upstream).await?;

        // Always reconnect SQL client after PostgreSQL restarts.
        self.invalidate_sql_client().await;
        self.exited = None;

        if !data_dir::holds_database(&self.config.pg_data_dir)? {
            return Err(Error::PostgresRefusedToOpen(format!(
                "no PostgreSQL database at {}",
                self.config.pg_data_dir.display()
            )));
        }
        if let Some(major) = data_dir::major(&self.config.pg_data_dir)
            && major < OLDEST_PG_MAJOR
        {
            return Err(Error::Postgres(format!(
                "the database at {} is PostgreSQL {major}'s, and pgbattery runs on \
                 {OLDEST_PG_MAJOR} and newer",
                self.config.pg_data_dir.display()
            )));
        }

        // Configure for replication
        self.configure_postgresql().await?;
        self.fence_writes_at_start().await?;
        self.forget_vain_timelines().await?;
        self.remove_timelines_cut_short().await?;

        // Ensure correct permissions on data directory (PostgreSQL requires 700)
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let perms = std::fs::Permissions::from_mode(0o700);
            if let Err(e) = std::fs::set_permissions(&self.config.pg_data_dir, perms) {
                tracing::warn!(error = %e, "Failed to set data directory permissions");
            }
        }

        for lock in self.lock_files().await {
            release_if_stale(Path::new("/proc"), &lock).await;
        }
        self.hold_crashed_primary_in_recovery().await?;

        // Start PostgreSQL
        let postgres_path = self.config.pg_bin_dir.join("postgres");

        tracing::info!(
            data_dir = %self.config.pg_data_dir.display(),
            port = self.config.pg_port,
            "Starting PostgreSQL"
        );

        #[allow(
            clippy::disallowed_methods,
            reason = "it runs on after the operation that started it"
        )]
        let mut child = self.server.0.start(|| {
            Command::new(&postgres_path)
                .arg("-D")
                .arg(&self.config.pg_data_dir)
                .arg("-p")
                .arg(self.config.pg_port.to_string())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
        })?;

        // PostgreSQL's own log is the only account of why a start refused, why
        // recovery stopped, or why a walsender rejected a standby. Discarding
        // it leaves those undiagnosable from the outside — including from the
        // logs CI keeps as a failure's evidence.
        self.wal_recycled = Arc::default();
        self.wal_lost = false;
        if let Some(stderr) = child.stderr.take() {
            let relay = relay_postgres_log(stderr, Arc::clone(&self.wal_recycled));
            self.log_relay = Some(tokio::spawn(relay));
        }

        self.child = Some(child);

        // Wait for PostgreSQL to be ready
        if let Err(e) = self.wait_for_ready(30).await {
            // A postmaster that gave up on this directory will give up on it
            // again; one still running was merely slow, and one killed from
            // outside says nothing about the directory at all. Read that before
            // `stop()` clears the handle, and fail toward "not refused" if the
            // poll itself cannot answer — nothing should be rebuilt on an
            // unreadable signal. The wait reports the refusal itself when it
            // saw the exit, and reaped the child in doing so, so that verdict
            // stands on its own.
            let refused = match (&e, self.postmaster_state()) {
                (Error::PostgresRefusedToOpen(refusal), _) => Some(refusal.clone()),
                (_, Ok(PostmasterState::Exited { code })) => self.refusal(code).await,
                _ => None,
            };
            // Shut down gracefully: a fast shutdown preserves replay
            // progress (restartpoints / minRecoveryPoint), while SIGKILL
            // forces the next start to redo recovery from the previous
            // checkpoint — turning any recovery slower than the budget
            // into a permanent crash loop. Force-kill only if even the
            // bounded graceful stop fails.
            if let Err(stop_err) = self.stop().await {
                tracing::warn!(
                    error = %stop_err,
                    "Graceful stop after startup failure failed; force-killing postgres"
                );
                if let Some(mut child) = self.child.take()
                    && let Err(kill_err) = child.kill().await
                {
                    tracing::warn!(
                        error = %kill_err,
                        "Failed to kill PostgreSQL after startup failure"
                    );
                }
            }
            return Err(refused.map_or(e, Error::PostgresRefusedToOpen));
        }

        tracing::info!(
            data_dir = %self.config.pg_data_dir.display(),
            port = self.config.pg_port,
            "PostgreSQL started successfully"
        );

        // Set the metric from the actual PG state rather than a cached role.
        // Best-effort: if the probe fails here, the supervisor health tick
        // will refresh the gauge on its next pass.
        if let Ok(in_recovery) = self.is_in_recovery().await {
            metrics::gauge!("pgbattery_pg_is_primary").set(if in_recovery { 0.0 } else { 1.0 });
        }

        Ok(())
    }

    /// The locks this data directory's postmaster takes: its own, and one per
    /// socket directory, which `postgres -C` names without starting.
    async fn lock_files(&self) -> Vec<PathBuf> {
        let mut locks = vec![self.config.pg_data_dir.join("postmaster.pid")];
        let mut named = Command::new(self.config.pg_bin_dir.join("postgres"));
        named
            .arg("-D")
            .arg(&self.config.pg_data_dir)
            .args(["-C", "unix_socket_directories"]);
        if let Ok(named) = program::output(&mut named).await {
            let dirs = String::from_utf8_lossy(&named.stdout);
            let dirs = dirs.split(',').map(str::trim).filter(|d| !d.is_empty());
            let lock = format!(".s.PGSQL.{}.lock", self.config.pg_port);
            locks.extend(dirs.map(|dir| Path::new(dir).join(&lock)));
        }
        locks
    }

    /// Run `initdb` into `dir`, for a superuser with `password`.
    async fn init_db(&self, dir: &Path, password: &str) -> Result<()> {
        let initdb_path = self.config.pg_bin_dir.join("initdb");

        tracing::info!(
            data_dir = %self.config.pg_data_dir.display(),
            "Initializing PostgreSQL database"
        );

        let method = auth_method(self.config.pg_auth_mode)?;
        let mut initdb = Command::new(&initdb_path);
        initdb
            .arg("-D")
            .arg(dir)
            .arg("--encoding=UTF8")
            .arg("--locale=C")
            .arg("--data-checksums")
            .arg(format!("--auth={method}"))
            .arg("--username")
            .arg(&self.config.pg_user);
        let status = if self.config.pg_auth_mode == PgAuthMode::Trust {
            program::status(&mut initdb).await
        } else {
            // Through a pipe: neither a command line nor a file of its own has it.
            initdb.arg("--pwfile=/dev/stdin");
            program::status_told(&mut initdb, format!("{password}\n")).await
        };
        let status = status.map_err(|e| Error::InitDb(format!("Failed to run initdb: {e}")))?;

        if !status.success() {
            return Err(Error::InitDb(format!(
                "initdb failed with exit code: {:?}",
                status.code()
            )));
        }

        tracing::info!("initdb completed successfully");
        metrics::counter!("pgbattery_bootstrap_primary").increment(1);

        Ok(())
    }

    /// Wait for `PostgreSQL` to be ready to accept connections.
    ///
    /// Uses a short initial interval so fast starts return promptly, with
    /// gentle exponential backoff up to 1 s to avoid hammering `pg_isready`
    /// and the postmaster during slow starts.
    ///
    /// `pg_isready` exit codes select between two budgets:
    /// - exit 1 — the postmaster is alive but rejecting connections, which
    ///   is what the entire crash-recovery / replay phase reports. The
    ///   postmaster is making progress, so it gets `RECOVERY_TIMEOUT_SECS`:
    ///   crash recovery writes no restartpoints, so giving up restarts the
    ///   replay from the same checkpoint and a recovery longer than the
    ///   base budget would never finish.
    /// - exit 2/3 (no response / probe not attempted) — only the caller's
    ///   base `timeout_secs` applies.
    ///
    /// A standby that is alive is given [`CONSISTENCY_BUDGET`] and left up. It
    /// may wait for WAL that nobody sends it yet, and a pass that waits with it
    /// holds the supervisor lock. One that crashed as a primary has all the WAL
    /// it will get, and if it takes no session on that, it is judged stopped.
    async fn wait_for_ready(&mut self, timeout_secs: u64) -> Result<()> {
        /// Budget for a postmaster that is alive and replaying WAL
        /// (`pg_isready` exit 1). Sized for worst-case crash recovery of a
        /// busy node, not for connection establishment.
        const RECOVERY_TIMEOUT_SECS: u64 = 600;

        let left_up = self.on_record().await?.is_some()
            || (self.stands_by() && !self.crashed_as_primary().await);
        let pg_isready = self.config.pg_bin_dir.join("pg_isready");
        let start = Instant::now();
        let base_deadline = start + Duration::from_secs(timeout_secs);
        let recovery_deadline =
            start + Duration::from_secs(timeout_secs.max(RECOVERY_TIMEOUT_SECS));
        let mut interval = Duration::from_millis(100);
        let max_interval = Duration::from_secs(1);
        let mut elapsed_secs_last_log: u64 = u64::MAX;

        loop {
            let mut asked = Command::new(&pg_isready);
            asked
                .arg("-h")
                .arg("127.0.0.1")
                .arg("-p")
                .arg(self.config.pg_port.to_string())
                .arg("-q");
            let status = program::status(&mut asked)
                .await
                .map_err(|e| Error::Postgres(format!("Failed to run pg_isready: {e}")))?;

            if status.success() {
                return Ok(());
            }

            // A postmaster that has exited will not become ready, and sitting
            // out the budget for one holds the supervisor lock for the whole
            // budget: a directory `PostgreSQL` refused in thirty milliseconds
            // was reported thirty seconds later, with the node looking dead to
            // everything that needed the lock in between.
            if let Ok(PostmasterState::Exited { code }) = self.postmaster_state() {
                let detail = format!("the postmaster exited during startup (exit code {code:?})");
                return Err(match self.refusal(code).await {
                    Some(line) => Error::PostgresRefusedToOpen(format!("{detail}: {line}")),
                    None => Error::Postgres(detail),
                });
            }

            let rejecting = status.code() == Some(1);
            let deadline = if rejecting {
                recovery_deadline
            } else {
                base_deadline
            };
            let now = Instant::now();
            if rejecting && left_up && now >= start + CONSISTENCY_BUDGET {
                tracing::warn!("PostgreSQL has yet to reach a consistent state; leaving it to");
                if self.on_record().await?.is_none() {
                    let pages = self.pages_history().await;
                    let lacks = match &pages {
                        Some(pages) => self.lacks_wal(pages).await,
                        None => None,
                    };
                    self.wal_lost = lacks == Some(true);
                    match lacks {
                        Some(false) => {}
                        Some(true) => tracing::error!(
                            ?pages,
                            "A disk lost WAL that the pages of this standby need. It takes no \
                             session before a leader that opened has sent it that again"
                        ),
                        None => tracing::warn!(
                            ?pages,
                            "Cannot read whether the WAL here goes as far as the pages of this \
                             standby. If it does not, it never takes a session by itself"
                        ),
                    }
                }
                return Ok(());
            }
            if now >= deadline {
                return Err(Error::PostgresNotReady(format!(
                    "{}s (pg_isready exit code {})",
                    deadline.saturating_duration_since(start).as_secs(),
                    status.code().unwrap_or(-1)
                )));
            }

            // Periodic debug log at most once per 5 s.
            let elapsed_secs = now.saturating_duration_since(start).as_secs();
            if elapsed_secs / 5 != elapsed_secs_last_log {
                tracing::debug!(
                    elapsed_secs,
                    timeout_secs,
                    rejecting,
                    "Waiting for PostgreSQL to be ready"
                );
                elapsed_secs_last_log = elapsed_secs / 5;
            }

            let remaining = deadline.saturating_duration_since(now);
            sleep(interval.min(remaining)).await;
            interval = (interval * 2).min(max_interval);
        }
    }

    /// Stop `PostgreSQL` gracefully.
    ///
    /// # Errors
    /// Returns an error if signalling the process or waiting for it to exit
    /// fails.
    pub async fn stop(&mut self) -> Result<()> {
        self.stop_by("fast").await
    }

    /// Stop `PostgreSQL` where it stands, as a crash does. A shutdown would
    /// have a primary log a checkpoint, which no other node has.
    pub(super) async fn stop_where_it_stands(&mut self) -> Result<()> {
        self.stop_by("immediate").await
    }

    /// Stop `PostgreSQL` by one of the modes of `pg_ctl stop`.
    async fn stop_by(&mut self, mode: &str) -> Result<()> {
        self.invalidate_sql_client().await;
        self.exited = None;

        if self.child.is_none() {
            return Ok(());
        }

        let pg_ctl = self.config.pg_bin_dir.join("pg_ctl");

        tracing::info!(mode, "Stopping PostgreSQL");

        // `pg_ctl stop -w` waits for the postmaster to finish shutting down.
        // A SIGSTOP'd / disk-frozen postmaster makes that wait unbounded and
        // pins the supervisor mutex, starving the lease-enforcement loop.
        // Bounded, it is killed when the time is up. The wait is for `pg_ctl`
        // itself — if pg_ctl is killed, the postmaster keeps doing whatever it
        // was doing (pg_ctl only sends a signal then waits; killing the
        // wrapper is safe).
        let mut stop_cmd = Command::new(&pg_ctl);
        stop_cmd
            .arg("stop")
            .arg("-D")
            .arg(&self.config.pg_data_dir)
            .arg("-m")
            .arg(mode)
            .arg("-w"); // Wait for shutdown
        let status = match tokio::time::timeout(
            Duration::from_millis(PG_CTL_STOP_TIMEOUT_MS),
            program::status(&mut stop_cmd),
        )
        .await
        {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                return Err(Error::Postgres(format!("Failed to run pg_ctl stop: {e}")));
            }
            Err(_) => {
                metrics::counter!("pgbattery_pg_ctl_stop_timeouts").increment(1);
                return Err(Error::Postgres(format!(
                    "pg_ctl stop -m {mode} -w exceeded {PG_CTL_STOP_TIMEOUT_MS} ms (postmaster may be wedged)"
                )));
            }
        };

        if !status.success() {
            // pg_ctl stop can fail because the postmaster already exited
            // (e.g. crashed before the stop request) — reap and treat as
            // stopped. A postmaster that is genuinely still alive must
            // surface as an error: waiting on it would block until it
            // exits on its own, and pretending it stopped would let
            // callers proceed to pg_rewind against a live data directory.
            let already_exited = self
                .child
                .as_mut()
                .is_none_or(|c| matches!(c.try_wait(), Ok(Some(_))));
            if already_exited {
                self.child = None;
                tracing::warn!("pg_ctl stop returned non-zero but postmaster already exited");
                return Ok(());
            }
            return Err(Error::Postgres(
                "pg_ctl stop failed and postmaster is still running".to_string(),
            ));
        }

        if let Some(mut child) = self.child.take() {
            // `pg_ctl stop -w` already waited for shutdown, so this reap
            // should return immediately; bound it so a wedged wait cannot
            // pin the supervisor mutex.
            if tokio::time::timeout(Duration::from_millis(PG_CTL_STOP_TIMEOUT_MS), child.wait())
                .await
                .is_err()
            {
                tracing::warn!(
                    timeout_ms = PG_CTL_STOP_TIMEOUT_MS,
                    "postmaster not reaped after pg_ctl stop"
                );
            }
        }

        tracing::info!("PostgreSQL stopped");
        Ok(())
    }

    /// Reload `PostgreSQL` configuration.
    ///
    /// # Errors
    /// Returns an error if the `pg_ctl reload` command fails to run or exits
    /// non-zero.
    pub async fn reload_config(&self) -> Result<()> {
        let mut reload = Command::new(self.config.pg_bin_dir.join("pg_ctl"));
        reload.arg("reload").arg("-D").arg(&self.config.pg_data_dir);
        self.signal_server("reload", reload).await?;
        tracing::debug!("PostgreSQL configuration reloaded");
        Ok(())
    }

    /// End the server process `pid`, a walreceiver.
    pub(super) async fn terminate_process(&self, pid: &str) -> Result<()> {
        let mut kill = Command::new(self.config.pg_bin_dir.join("pg_ctl"));
        kill.arg("kill").arg("TERM").arg(pid);
        self.signal_server("kill", kill).await
    }

    /// Bounded: `pg_ctl` only sends a signal here and exits. A timeout means
    /// the wrapper itself is wedged (e.g. unable to read the PID file off a
    /// frozen disk), which fails loud rather than pin the lock.
    async fn signal_server(&self, what: &str, mut pg_ctl: Command) -> Result<()> {
        let status = program::status(&mut pg_ctl);
        let budget = Duration::from_millis(PG_CTL_RELOAD_TIMEOUT_MS);
        match tokio::time::timeout(budget, status).await {
            Ok(Ok(status)) if status.success() => Ok(()),
            Ok(Ok(_)) => Err(Error::Postgres(format!("pg_ctl {what} failed"))),
            Ok(Err(e)) => Err(Error::Postgres(format!("Failed to run pg_ctl {what}: {e}"))),
            Err(_) => {
                metrics::counter!("pgbattery_pg_ctl_reload_timeouts").increment(1);
                Err(Error::Postgres(format!(
                    "pg_ctl {what} exceeded {PG_CTL_RELOAD_TIMEOUT_MS} ms"
                )))
            }
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::sync::Arc;

    use pgbattery_core::WalLevel;

    use super::super::{InMemory, SupervisorConfig};
    use super::*;

    fn supervisor_on(pg_data_dir: PathBuf) -> Supervisor {
        let config = SupervisorConfig {
            pg_bin_dir: PathBuf::from("/nonexistent"),
            pg_data_dir,
            pg_port: 5_432,
            pg_user: "postgres".to_string(),
            wal_level: WalLevel::Replica,
            node_id: 1,
            pg_auth_mode: PgAuthMode::Trust,
            wal_archive_dir: None,
        };
        Supervisor::new(config, Arc::new(InMemory::default()))
    }

    /// Without page checksums, a bit that changed on the disk is a value the
    /// client is given. `PostgreSQL` has them on by default only from 18.
    #[tokio::test]
    async fn a_new_cluster_checks_its_pages() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = super::super::fakes::supervisor_running(
            dir.path(),
            &[("initdb", "echo \"$@\" > \"$(dirname \"$0\")/told\"")],
        );
        supervisor.init_db(dir.path(), "").await.unwrap();
        let told = std::fs::read_to_string(dir.path().join("told")).unwrap();
        assert!(told.contains("--data-checksums"), "initdb was told: {told}");
    }

    /// `ps` shows a command line to every user of the host.
    #[tokio::test]
    async fn a_new_cluster_is_given_its_password_through_a_pipe() {
        let dir = tempfile::tempdir().unwrap();
        let initdb = "cd \"$(dirname \"$0\")\"; echo \"$@\" > told; cat /dev/stdin > read";
        let mut supervisor =
            super::super::fakes::supervisor_running(dir.path(), &[("initdb", initdb)]);
        supervisor.config.pg_auth_mode = PgAuthMode::Scram;
        supervisor.init_db(dir.path(), "a secret").await.unwrap();
        let read = |name| std::fs::read_to_string(dir.path().join(name)).unwrap();
        assert_eq!(read("read"), "a secret\n");
        let told = read("told");
        assert!(!told.contains("secret"), "{told}");
        assert!(told.contains("--auth=scram-sha-256"), "{told}");
    }

    /// A clone has its leader's list. Commits heed a list that follows an empty
    /// one only once the checkpointer has read it, and a failover to this node
    /// would wait for the checkpoint that keeps it busy. A node that is alone
    /// needs no list, and its own stays.
    #[tokio::test]
    async fn who_is_to_follow_is_started_with_a_list_that_names_nobody() {
        let dir = tempfile::tempdir().unwrap();
        // It keeps the configuration it is started with, and exits.
        let postgres = "case \"$*\" in *' -C '*) exit 0 ;; esac\n\
                        cp \"$2/postgresql.auto.conf\" \"$(dirname \"$0\")/began\"; exit 1";
        let programs = [
            ("postgres", postgres),
            ("pg_isready", "exit 2"),
            ("pg_controldata", "exit 1"),
        ];
        let mut supervisor = super::super::fakes::supervisor_running(dir.path(), &programs);
        let data = dir.path().join("data");
        std::fs::create_dir(data.join("global")).unwrap();
        for name in ["PG_VERSION", "postgresql.conf", "pg_hba.conf"] {
            std::fs::write(data.join(name), "").unwrap();
        }
        for name in ["global/pg_control", "standby.signal"] {
            std::fs::write(data.join(name), "").unwrap();
        }
        let came_with = "synchronous_standby_names = ''\nprimary_conninfo = 'host=10.0.0.1'\n";
        std::fs::write(data.join("postgresql.auto.conf"), came_with).unwrap();
        let began = || {
            let began = std::fs::read_to_string(dir.path().join("began")).unwrap();
            assert!(!began.contains("primary_conninfo"), "{began}");
            began
        };

        supervisor.start().await.unwrap_err();
        assert!(began().contains("synchronous_standby_names = ''"));

        let leader = "10.0.0.1:5434".parse().unwrap();
        let lineage = super::super::LineageTerm::Unenforced;
        let mut stays = super::super::Deposal::never();
        let started = supervisor.start_on(leader, lineage, &mut stays);
        started.await.unwrap_err();
        let nobody = format!("synchronous_standby_names = '{}'", super::super::NO_STANDBY);
        assert!(began().contains(&nobody));
    }

    /// Settings an operator made with `ALTER SYSTEM` outlive a file this node
    /// could not read (here, one in another encoding).
    #[tokio::test]
    async fn an_unreadable_auto_conf_is_never_rewritten() {
        let dir = tempfile::tempdir().unwrap();
        let conf = dir.path().join("postgresql.auto.conf");
        let kept = b"cluster_name = '\xe9'\n";
        std::fs::write(&conf, kept).unwrap();
        let supervisor = supervisor_on(dir.path().to_path_buf());
        let leader = "127.0.0.1:5434".parse().unwrap();
        let configured = supervisor.configure_standby(leader, Some(1)).await;
        assert!(configured.is_err());
        assert_eq!(std::fs::read(&conf).unwrap(), kept);
    }

    /// `PostgreSQL`'s own severity decides the level: a FATAL relayed at INFO
    /// is invisible to anyone filtering on warnings. Detail lines carry the
    /// level of the message they belong to.
    #[test]
    fn postgres_lines_keep_their_own_severity() {
        use tracing::Level;
        let at = |line: &str| pg_line_level(line, Level::INFO);
        let prefix = "2026-10-15 15:24:57.093 UTC [1464] ";
        assert_eq!(
            at(&format!("{prefix}PANIC:  could not write")),
            Level::ERROR
        );
        assert_eq!(
            at(&format!("{prefix}FATAL:  terminating walreceiver process")),
            Level::WARN
        );
        assert_eq!(
            at(&format!("{prefix}ERROR:  permission denied")),
            Level::WARN
        );
        assert_eq!(at(&format!("{prefix}WARNING:  oops")), Level::WARN);
        assert_eq!(
            at(&format!("{prefix}LOG:  checkpoint starting")),
            Level::INFO
        );
        assert_eq!(at(&format!("{prefix}DEBUG2:  x")), Level::DEBUG);
        assert_eq!(
            pg_line_level(&format!("{prefix}STATEMENT:  INSERT 1"), Level::WARN),
            Level::WARN,
            "a statement line belongs to the error before it"
        );
        assert_eq!(
            pg_line_level("\tcontinued message text", Level::ERROR),
            Level::ERROR
        );
        assert_eq!(
            at(&format!(
                "{prefix}STATEMENT:  SELECT 'ERROR:  in a literal'"
            )),
            Level::INFO,
            "the first tag on the line wins"
        );
    }

    /// M4: reaping an exit erased it, so whoever polled first — a readiness
    /// probe for a leadership transfer — took the crash, and the reconciler
    /// then read a postmaster that was never started.
    #[tokio::test]
    async fn an_exit_reads_as_an_exit_to_every_poll_until_a_restart() {
        let mut supervisor = supervisor_on(PathBuf::from("/nonexistent"));
        // Exited but unreaped, so the supervisor's own poll reaps it.
        supervisor.child = Some(Command::new("sh").arg("-c").arg("exit 3").spawn().unwrap());
        sleep(Duration::from_millis(200)).await;

        assert!(!supervisor.is_alive().unwrap());
        assert_eq!(
            supervisor.postmaster_state().unwrap(),
            PostmasterState::Exited { code: Some(3) },
            "the first poll consumed the crash"
        );
        supervisor.stop().await.unwrap();
        assert_eq!(
            supervisor.postmaster_state().unwrap(),
            PostmasterState::NotRunning
        );
    }

    #[test]
    fn a_postmaster_this_node_never_started_is_not_a_crash() {
        // The health tick hands leadership off on a crash. A stored standby
        // that would not open is left down on purpose for `demote` to rewind
        // or rebuild, and reading that as a crash restarts into the same
        // refusal without ever reaching the repair.
        let mut supervisor = supervisor_on(PathBuf::from("/nonexistent"));
        assert_eq!(
            supervisor.postmaster_state().unwrap(),
            PostmasterState::NotRunning
        );
        assert!(
            !supervisor.is_alive().unwrap(),
            "not running is still not alive"
        );
    }

    #[test]
    fn a_postmaster_that_gave_up_is_told_apart_from_one_that_was_killed() {
        // The verdict decides whether the data directory is discarded and
        // cloned. A node whose PostgreSQL is SIGKILLed — which the restart
        // budget case does six times in a row — must not be rebuilt for it.
        let fork = "FATAL:  requested timeline 3 is not a child of this server's history";
        assert!(
            exit_was_a_refusal(Some(1), Some(fork)),
            "refused the data directory"
        );
        assert!(!exit_was_a_refusal(None, Some(fork)), "killed by a signal");
        assert!(!exit_was_a_refusal(Some(0), Some(fork)), "exited cleanly");
    }

    #[test]
    fn an_exit_is_a_refusal_only_when_postgres_names_its_data_directory() {
        // H3: a nonzero exit for a port clash or a shared-memory failure
        // rebuilt a healthy standby, and a former primary's rebuild skips the
        // rewind divergence gate that would have kept its WAL.
        assert!(
            !exit_was_a_refusal(Some(1), None),
            "an exit nothing explained"
        );
        for environmental in [
            "FATAL:  could not bind IPv4 address \"0.0.0.0\": Address already in use",
            "FATAL:  could not create shared memory segment: No space left on device",
            "FATAL:  lock file \"postmaster.pid\" already exists",
            "FATAL:  configuration file \"/data/postgresql.auto.conf\" contains errors",
            "PANIC:  could not read file \"pg_replslot/replica_2/state\": Input/output error",
        ] {
            assert!(
                !data_directory_fault(environmental),
                "rebuilt a directory for: {environmental}"
            );
        }
        for refusal in [
            "FATAL:  requested timeline 3 is not a child of this server's history",
            "PANIC:  could not locate a valid checkpoint record",
            "FATAL:  could not find redo location 0/3000060 referenced by checkpoint record",
            "FATAL:  database files are incompatible with server",
            "FATAL:  incorrect checksum in control file",
            "FATAL:  requested timeline 2 does not contain minimum recovery point 0/30000A0 on timeline 1",
            "FATAL:  according to history file, WAL location 0/835FEE8 belongs to timeline 6, but previous recovered WAL file came from timeline 7",
            "PANIC:  could not read file \"pg_replslot/replica_2/state\": read 0 of 16",
            "PANIC:  could not read file \"pg_logical/replorigin_checkpoint\": read 0 of 4",
            "but could not open file \"/data/global/pg_control\": No such file or directory",
        ] {
            assert!(data_directory_fault(refusal), "missed: {refusal}");
        }
    }

    #[test]
    fn a_signal_is_a_refusal_only_from_a_postmaster_that_panicked() {
        let emptied = "PANIC:  could not read file \"global/pg_control\": read 0 of 296";
        assert!(data_directory_fault(emptied));
        assert!(exit_was_a_refusal(None, Some(emptied)));
        // A walreceiver said so once, and much later the server was killed.
        let passed = "FATAL:  requested timeline 3 is not a child of this server's history";
        assert!(!exit_was_a_refusal(None, Some(passed)));
        assert!(!exit_was_a_refusal(None, None));
    }

    /// This node's own walsender says the same of itself to a standby.
    #[test]
    fn only_a_walreceiver_says_that_the_leader_recycled_wal() {
        let removed = "requested WAL segment 000000020000000000000005 has already been removed";
        let received = "FATAL:  could not receive data from WAL stream: ERROR:  ";
        assert!(wal_was_recycled(&format!("{received}{removed}")));
        assert!(!wal_was_recycled(&format!("ERROR:  {removed}")));
        assert!(!wal_was_recycled(&format!("{received}canceling statement")));
    }

    /// Whatever programs there are by then: 14 cannot say where the WAL of a
    /// crashed server ends. It is no fault of the directory, which nobody is to
    /// clone over.
    #[tokio::test]
    async fn no_server_is_started_on_a_database_that_is_too_old() {
        for (version, starts) in [("14\n", false), ("15\n", true), ("", true)] {
            let dir = tempfile::tempdir().unwrap();
            let programs = [
                ("postgres", "touch \"$(dirname \"$0\")/ran\"; exit 1"),
                ("pg_isready", "exit 2"),
                ("pg_controldata", "exit 1"),
            ];
            let mut supervisor = super::super::fakes::supervisor_running(dir.path(), &programs);
            let data = dir.path().join("data");
            std::fs::create_dir(data.join("global")).unwrap();
            for name in ["global/pg_control", "standby.signal", "postgresql.conf"] {
                std::fs::write(data.join(name), "").unwrap();
            }
            std::fs::write(data.join("pg_hba.conf"), "").unwrap();
            std::fs::write(data.join("PG_VERSION"), version).unwrap();
            let started = supervisor.start().await;
            assert!(matches!(started, Err(ref e) if !matches!(e, Error::PostgresRefusedToOpen(_))));
            assert_eq!(dir.path().join("ran").exists(), starts, "{version:?}");
        }
    }

    /// H3: only a new cluster's bootstrap runs `initdb`. A start that finds
    /// no data directory — a clone that failed partway — is refused, so the
    /// repair clones from the leader instead of minting a foreign lineage.
    #[tokio::test]
    async fn an_empty_data_directory_is_refused_rather_than_initialized() {
        let dir = tempfile::tempdir().unwrap();
        let mut supervisor = supervisor_on(dir.path().to_path_buf());
        let started = supervisor.start().await;
        assert!(
            matches!(started, Err(Error::PostgresRefusedToOpen(_))),
            "{started:?}"
        );
    }
}
