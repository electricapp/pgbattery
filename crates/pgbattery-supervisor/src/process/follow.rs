//! Following a leader: promote, demote, re-point, rewind or rebuild onto it,
//! and the probes of the leader and of local replay that decide which.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use pgbattery_core::constants::PG_CTL_PROMOTE_TIMEOUT_MS;
use pgbattery_core::{Error, ReplicationSlot, Result, Rewind, parse_hex32, parse_lsn};
use tokio::fs;
use tokio::process::Command;

use super::config_files::{SYNC_NAME, conninfo_address, with_auto_conf_setting};
use super::data_dir;
use super::rewind::{RewindOutcome, RewindRecovery, former_primary_rewound, rewind_recovery};
use super::settle::NO_STANDBY;
use super::standing::{Divergence, WalStanding};
use super::{PostmasterState, Supervisor, SupervisorConfig, bounded_peer_conninfo};

#[cfg(kani)]
mod proofs;

/// How long a standby just started gets to say where its WAL ends, before the
/// next pass asks it, and how often it is asked.
const PLACE_BUDGET: Duration = Duration::from_secs(1);
const PLACE_POLL: Duration = Duration::from_millis(20);

/// Outcome of a timeline comparison against the leader.
///
/// Used by `demote()` to decide whether a `pg_rewind` is needed (see
/// `docs/STATE_MACHINE.md`). `Unknown` exists because `pg_rewind` needs the
/// same connection the probe failed on: assuming `Mismatch` on an unreachable
/// leader would spin on a dead one. Defer instead, and retry on the next
/// reconciler pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TimelineCheck {
    Match(Timelines),
    Mismatch(Timelines),
    Unknown,
    /// The leader's address answers with data that is not proven to be the
    /// cluster's committed lineage: a stale leader view, or a wiped node that
    /// initdb'd a fresh cluster there. Never stop to follow it.
    Foreign,
}

impl TimelineCheck {
    /// What a move onto the leader comes to on this check.
    const fn followed(self) -> Followed {
        match self {
            Self::Match(timelines) | Self::Mismatch(timelines) => Followed::Moved(timelines),
            Self::Unknown | Self::Foreign => Followed::Deferred,
        }
    }
}

/// The two timelines compared before following a leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timelines {
    /// This node's, from its control file.
    pub local: u64,
    /// The one the leader writes on.
    pub leader: u64,
}

/// What an attempt to follow the leader came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Followed {
    /// Already following it, or a stopped server started to.
    Settled,
    /// Reconfigured onto it, having compared these timelines.
    Moved(Timelines),
    /// The leader could not be followed yet, and nothing was changed.
    Deferred,
}

/// What the committed cluster record lets a standby do to follow a leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FollowTerms {
    /// The newest timeline that may end in commits acknowledged without a
    /// standby; 0 when none does.
    pub async_through: u32,
    /// Which lineage a followed or cloned source must serve.
    pub lineage: LineageTerm,
}

/// Which `PostgreSQL` lineage a standby may follow or clone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineageTerm {
    /// The cluster has not committed the feature level that records a
    /// lineage, so no member can; followers act as before one existed.
    Unenforced,
    /// The committed lineage; `None` until the first serving leader records
    /// it, which proves nothing about any source.
    Committed(Option<u64>),
}

/// Whether `source` is proven to serve the cluster's committed lineage.
///
/// The address a leader view names is a proxy for "this cluster's primary";
/// the lineage is the fact. Unknown on either side proves nothing, and a
/// node that cannot prove it waits rather than stops or discards.
const fn serves_cluster_lineage(term: LineageTerm, source: Option<u64>) -> bool {
    match term {
        LineageTerm::Unenforced => true,
        LineageTerm::Committed(committed) => {
            matches!((committed, source), (Some(c), Some(s)) if c == s)
        }
    }
}

/// The leader probe's reply: `<walfile>|<system identifier>`, where the
/// walfile names the leader's live write timeline.
fn parse_leader_probe(reply: &str) -> Option<(u64, u64)> {
    let (walfile, lineage) = reply.split_once('|')?;
    let timeline = segment_timeline(walfile)?;
    Some((u64::from(timeline), lineage.trim().parse().ok()?))
}

/// The timeline a WAL file belongs to: the first eight digits of its name.
fn segment_timeline(walfile: &str) -> Option<u32> {
    parse_hex32(walfile.get(..8)?)
}

/// What a former primary should do about a demote request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FormerPrimaryAction {
    /// Stop and rewind onto the new leader.
    Rewind,
    /// Stay up and retry on the next reconcile tick.
    Defer,
}

/// Whether a former primary may stop its `PostgreSQL` to rewind onto the leader.
///
/// Defers on an unreachable leader, as the standby path already does: stopping
/// a node that holds WAL the leader is waiting for leaves both stuck.
/// The caller has already fenced this node, so what stays up cannot write.
const fn former_primary_action(timeline: TimelineCheck) -> FormerPrimaryAction {
    match timeline {
        TimelineCheck::Match(_) | TimelineCheck::Mismatch(_) => FormerPrimaryAction::Rewind,
        TimelineCheck::Unknown | TimelineCheck::Foreign => FormerPrimaryAction::Defer,
    }
}

/// What the demote path should do once we have probed local + leader state.
///
/// Computed by [`Supervisor::decide_standby_action`] — extracting the
/// outcomes from the decision tree keeps `demote()` short and makes the
/// truth table grep-able.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StandbyAction {
    /// Already streaming from the requested leader on a matching timeline.
    NoOp,
    /// Decision deferred (leader unreachable or not a primary yet, transient
    /// streaming gap, or another cluster's data at its address). Caller
    /// returns Ok(()) and lets the reconcile loop retry.
    Defer,
    /// The leader's history cannot be held against this standby's WAL before
    /// that is replayed. Stream from it without the sync name, then retry.
    Attach,
    /// All of this standby's WAL is on the leader's history — rewrite the
    /// conninfo, sync name included, and reload; the walreceiver reconnects
    /// to the new leader with no restart and no `pg_rewind`.
    Repoint,
    /// This standby holds WAL the leader's history does not have — `pg_rewind`
    /// it, or follow nobody if that may cost more than the RPO allows.
    Rewind(Divergence),
    /// This standby is headed for a promotion that came to nothing — restart
    /// it without that one's history. See [`Supervisor::dead_branches`].
    TurnBack,
    /// The leader no longer holds WAL this standby still needs, or this node
    /// lost WAL as a primary — discard the directory and clone the leader's.
    /// See [`streaming_gap_action`] and [`WalStanding::Short`].
    Reprovision,
}

/// How a standby follows a leader it is not configured for, by where its WAL
/// stands against that leader's history.
const fn action_to_follow(standing: WalStanding) -> StandbyAction {
    match standing {
        WalStanding::On => StandbyAction::Repoint,
        WalStanding::Past(divergence) => StandbyAction::Rewind(divergence),
        WalStanding::Short => StandbyAction::Reprovision,
        WalStanding::Unplaced => StandbyAction::Attach,
        WalStanding::Unknown => StandbyAction::Defer,
    }
}

/// What it means that a standby on its leader's history is not streaming.
///
/// `can_continue` is `Supervisor::replay_can_continue`. `None` is a probe that
/// could not answer, and nothing is done on an unanswered probe.
const fn streaming_gap_action(can_continue: Option<bool>) -> StandbyAction {
    match can_continue {
        // We hold no WAL past where replay stopped, and the leader no longer
        // holds the segment it stopped in. No node holds WAL from before it
        // was leader, so no retry and no rewind reaches across the hole — only
        // a fresh clone does.
        Some(false) => StandbyAction::Reprovision,
        // There is WAL left to replay or receive, so PG recovers this itself.
        Some(true) | None => StandbyAction::Defer,
    }
}

fn report_wal_hole(new_leader_addr: SocketAddr) {
    metrics::counter!("pgbattery_wal_hole_reprovisions").increment(1);
    tracing::error!(
        new_leader = %new_leader_addr,
        "The leader no longer holds the WAL segment this standby stopped in — \
         replay cannot cross the hole, so rebuilding from the leader"
    );
}

impl Supervisor {
    /// Configure standby replication settings (idempotent).
    ///
    /// Reads existing `postgresql.auto.conf`, computes the desired contents
    /// (preserving any unrelated ALTER SYSTEM settings), and **only writes
    /// if the contents would actually change**. Returns true iff the file
    /// was rewritten — callers use this to decide whether a restart is
    /// necessary.
    ///
    /// Why idempotent: the orchestration loop calls `demote(addr)` whenever
    /// it thinks we should be following `addr`. If we're already correctly
    /// configured, we don't want to rewrite the file (would no-op anyway)
    /// or — worse — restart PG. Pushing the "is this a no-op?" question
    /// into the writer means the orchestration layer can stay dumb and
    /// trust this layer.
    pub(super) async fn configure_standby(&self, leader_addr: SocketAddr) -> Result<bool> {
        let follow =
            |existing: &str| Self::compute_standby_auto_conf(existing, leader_addr, &self.config);
        let changed = self.rewrite_auto_conf(follow).await?;
        tracing::debug!(leader = %leader_addr, changed, "Standby configured");
        Ok(changed)
    }

    /// Idempotency check: would [`Self::configure_standby`] rewrite the file?
    ///
    /// Used by `demote` to decide whether the stop/restart path is needed
    /// at all when we're already in recovery. A pure file read + string
    /// compare; no PG queries.
    async fn standby_config_would_change(&self, leader_addr: SocketAddr) -> Result<bool> {
        let existing = self.read_auto_conf().await?;
        let new_config = Self::compute_standby_auto_conf(&existing, leader_addr, &self.config);
        Ok(new_config != existing)
    }

    /// Pure: compute the postgresql.auto.conf contents we want for a standby
    /// of `leader_addr`, setting the replication settings we manage in place.
    ///
    /// The sync list becomes one that names nobody. A standby does not use it,
    /// and one that is promoted must not go by the names of an earlier term.
    /// It is not empty either: commits heed a list that follows an empty one
    /// only once the checkpointer has read it, and a failover would wait for
    /// the checkpoint that keeps it busy (`Supervisor::commits_wait_for`).
    pub(super) fn compute_standby_auto_conf(
        existing: &str,
        leader_addr: SocketAddr,
        cfg: &SupervisorConfig,
    ) -> String {
        let conninfo = format!("'{}'", Self::primary_conninfo_for(leader_addr, cfg));
        let slot = format!("'{}'", ReplicationSlot::for_node(cfg.node_id));
        let text = with_auto_conf_setting(existing, "primary_conninfo", Some(&conninfo));
        let text = with_auto_conf_setting(&text, "primary_slot_name", Some(&slot));
        let nobody = format!("'{NO_STANDBY}'");
        with_auto_conf_setting(&text, "synchronous_standby_names", Some(&nobody))
    }

    /// Build the exact `primary_conninfo` value this node uses to follow
    /// `leader_addr`. Single function so writer and idempotency-check stay
    /// in lockstep.
    fn primary_conninfo_for(leader_addr: SocketAddr, cfg: &SupervisorConfig) -> String {
        format!(
            "{}user={} {SYNC_NAME}{}",
            conninfo_address(leader_addr),
            cfg.pg_user,
            cfg.node_id
        )
    }

    /// The timeline this standby's walreceiver is streaming, from
    /// `pg_stat_wal_receiver`. Bounded: it runs on the promotion path under
    /// the supervisor mutex, so a wedged postmaster must not stall failover.
    pub(super) async fn get_wal_receiver_timeline(&self) -> Result<u64> {
        let answer = tokio::time::timeout(
            Duration::from_millis(1_500),
            self.execute_sql(
                "SELECT received_tli FROM pg_stat_wal_receiver WHERE status = 'streaming' LIMIT 1;",
            ),
        )
        .await
        .map_err(|_| Error::Postgres("WAL receiver timeline probe timed out".to_string()))??;
        answer
            .trim()
            .parse::<u64>()
            .map_err(|_| Error::Postgres("No active WAL receiver or invalid timeline".to_string()))
    }

    /// Promote this standby to primary.
    ///
    /// # Errors
    /// Returns an error if the recovery-state probe fails, the node is not a
    /// standby, or `pg_ctl promote` fails or does not exit recovery in time.
    pub async fn promote(&mut self, sync_standby_names: &str) -> Result<()> {
        // Truth source: pg_is_in_recovery(). A probe failure here must be
        // fatal — proceeding to `pg_ctl promote` without knowing the current
        // state can double-promote a primary, or silently no-op a real
        // promotion attempt.
        let in_recovery = self.is_in_recovery().await.map_err(|e| {
            Error::Promotion(format!(
                "Cannot verify recovery state before promotion: {e}"
            ))
        })?;
        if !in_recovery {
            tracing::info!("PostgreSQL is already primary (not in recovery), promotion is a no-op");
            metrics::gauge!("pgbattery_pg_is_primary").set(1.0);
            return Ok(());
        }

        let pg_ctl = self.config.pg_bin_dir.join("pg_ctl");

        tracing::info!("Promoting standby to primary");

        // Everything that decides what the new primary may do is armed here,
        // while this node is still a standby and cannot take a write either
        // way. Promotion becomes visible to clients the instant
        // `pg_is_in_recovery()` flips inside `pg_ctl promote`; any
        // configuration applied after that call returns is necessarily later
        // than the first moment a client can write. Measured with a session
        // parked on the flip at 2 ms resolution: it observed the node
        // unfenced, with a commit acknowledged and no standby holding it.
        //
        // Failures here are not fatal to the promotion — the cluster still
        // needs a primary, and the lease loop reaches the same state on its
        // next tick — but they are the difference between a window that
        // cannot be entered and one that can, so they are counted.
        self.arm_promotion_write_gate(sync_standby_names).await;

        // `-w` asks pg_ctl to wait until promotion is effective before
        // returning. Trust pg_ctl's own wait semantics; do not poll on top.
        // The outer timeout sits above pg_ctl's own 60 s wait so it only
        // catches a wedged pg_ctl itself; `kill_on_drop(true)` reaps the
        // wrapper if this future is dropped (pg_ctl only signals then
        // waits, so killing the wrapper leaves the postmaster unharmed).
        let promotion_start = Instant::now();
        let promote_cmd = Command::new(&pg_ctl)
            .arg("promote")
            .arg("-D")
            .arg(&self.config.pg_data_dir)
            .arg("-w")
            .kill_on_drop(true)
            .status();
        let status = match tokio::time::timeout(
            Duration::from_millis(PG_CTL_PROMOTE_TIMEOUT_MS),
            promote_cmd,
        )
        .await
        {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                return Err(Error::Promotion(format!(
                    "Failed to run pg_ctl promote: {e}"
                )));
            }
            Err(_) => {
                metrics::counter!("pgbattery_pg_ctl_promote_timeouts").increment(1);
                return Err(Error::Promotion(format!(
                    "pg_ctl promote -w exceeded {PG_CTL_PROMOTE_TIMEOUT_MS} ms (postmaster may be wedged)"
                )));
            }
        };

        if !status.success() {
            return Err(Error::Promotion(format!(
                "pg_ctl promote failed with exit code: {:?}",
                status.code()
            )));
        }

        self.confirm_promoted().await?;
        let promotion_secs = promotion_start.elapsed().as_secs_f64();
        metrics::histogram!("pgbattery_failover_promotion_seconds").record(promotion_secs);
        tracing::info!(promotion_secs, "Promotion phase complete");

        // Remove standby.signal — if it persists, PG may re-enter recovery
        // on restart. Treat removal failure as a HARD ERROR: pg_ctl promote
        // succeeded, so on next restart this node tries to read primary_conninfo
        // (pointing at a stale leader), finds itself in recovery, and either
        // wedges or follows whoever answers that conninfo — including
        // possibly *itself* via a stale entry, or a former leader that the
        // cluster has since fenced. Either way: split-brain risk. Returning
        // Err here lets the supervisor lock release; the reconcile loop will
        // retry promotion on the next tick. Idempotent: if PG already deleted
        // standby.signal (newer PG versions do), `exists()` is false and we
        // skip the remove cleanly.
        let signal_path = self.config.pg_data_dir.join("standby.signal");
        if signal_path.exists()
            && let Err(e) = fs::remove_file(&signal_path).await
        {
            tracing::error!(
                error = %e,
                path = %signal_path.display(),
                "Failed to remove standby.signal after promotion — refusing to claim promotion success (would split-brain on restart)"
            );
            metrics::counter!("pgbattery_promotion_standby_signal_remove_failures").increment(1);
            return Err(Error::Promotion(format!(
                "Promotion succeeded but standby.signal removal failed: {e} \
                     (refusing to claim success to avoid split-brain on restart)"
            )));
        }
        // Whatever a recovery in place wrote is the leader's WAL now. On record
        // for longer, the next crash would have it end there again.
        self.given_up().await?;

        tracing::info!("Promotion complete, now primary");
        metrics::counter!("pgbattery_promotions").increment(1);
        metrics::gauge!("pgbattery_pg_is_primary").set(1.0);

        Ok(())
    }

    /// Single confirmation query that promotion took effect.
    ///
    /// `pg_ctl promote -w` already waited for promotion to be effective —
    /// this is just a truth-source assertion. If the assertion fails, the
    /// caller should treat it as a hard failure rather than retrying on a
    /// timer (which would mask whatever's really wrong with `pg_ctl`'s wait
    /// semantics or the session).
    async fn confirm_promoted(&self) -> Result<()> {
        if self.is_in_recovery().await? {
            return Err(Error::Promotion(
                "pg_ctl promote -w returned but pg_is_in_recovery() is still true".to_string(),
            ));
        }
        Ok(())
    }

    /// Arm the write gate a promotion will emerge under, while still a standby.
    ///
    /// Two settings, both applied before `pg_ctl promote`:
    ///
    /// - `synchronous_standby_names` from the caller's current voter set. A
    ///   standby that used to be primary carries the previous term's list
    ///   forward, which can name nodes that are no longer voters but are still
    ///   reachable on `application_name` — acknowledging against a quorum this
    ///   cluster never agreed to. The replacement is never empty while peers
    ///   exist, because empty means no acknowledgement is required at all.
    /// - `default_transaction_read_only`, whenever an acknowledgement is
    ///   required. `PostgreSQL` does not begin honouring the sync list the
    ///   instant it is written, so a primary can carry a correct list and still
    ///   acknowledge a commit nothing else holds. The reconciler lifts the
    ///   flag once commits were shown to wait for the list and a standby is
    ///   `sync`, or once an async fallback is committed; until then a client
    ///   gets a clean read-only error rather than a promise that can vanish.
    ///
    /// Neither failure aborts the promotion — the cluster still needs a
    /// primary, and the reconciler levels both settings on every pass.
    /// They are counted because they are the difference between a window that
    /// cannot be entered and one that can.
    async fn arm_promotion_write_gate(&self, sync_standby_names: &str) {
        if let Err(e) = self.set_sync_standby_names(sync_standby_names).await {
            tracing::warn!(
                error = %e,
                sync_standby_names,
                "Failed to set synchronous_standby_names before promotion — \
                 the new primary keeps the inherited list until \
                 the reconciler's next pass rewrites it"
            );
            metrics::counter!("pgbattery_promotion_sync_reset_failures").increment(1);
        }

        // An empty list means no acknowledgement is required — a lone voter —
        // and fencing there would be a write outage with nothing to wait for.
        if sync_standby_names.is_empty() {
            return;
        }
        if let Err(e) = self.write_readonly_guc(true).await {
            tracing::warn!(
                error = %e,
                "Failed to fence before promotion — the new primary may \
                 acknowledge writes before synchronous replication is in force, \
                 until the lease loop fences it"
            );
            metrics::counter!("pgbattery_promotion_fence_failures").increment(1);
        }
    }

    /// Probe local + leader state to decide the demote action. Pure decision
    /// logic — no `stop()`, no config writes, no `pg_rewind` — so the caller
    /// can act atomically once it has the answer. See [`StandbyAction`] for
    /// the outcomes and `demote()` for the decision table. Returned with what
    /// the action comes to if it moves this node.
    async fn decide_standby_action(
        &self,
        new_leader_addr: SocketAddr,
        lineage: LineageTerm,
    ) -> Result<(StandbyAction, Followed)> {
        let config_changed = self.standby_config_would_change(new_leader_addr).await?;

        if config_changed {
            // Config IS changing. Probe timeline so we know whether to rewind
            // or just restart with new conninfo.
            let check = self.check_timeline_state(new_leader_addr, lineage).await;
            let action = match check {
                // The timelines alone say nothing of divergence: a follower
                // that has not reached the leader's new one yet adopts it by
                // streaming, and one past the fork must not stream at all.
                TimelineCheck::Match(_) | TimelineCheck::Mismatch(_) => {
                    action_to_follow(self.standing_against(new_leader_addr).await)
                }
                TimelineCheck::Unknown | TimelineCheck::Foreign => StandbyAction::Defer,
            };
            return Ok((action, check.followed()));
        }

        // Config matches. Skip the remote timeline probe when streaming is
        // healthy — by definition timelines align there.
        if self.streaming_active().await {
            tracing::trace!(
                new_leader = %new_leader_addr,
                "Already streaming from this leader; demote is a no-op"
            );
            return Ok((StandbyAction::NoOp, Followed::Settled));
        }

        // Streaming broken with unchanged config. Either transient (PG will
        // retry) or the leader's history has left this standby behind (e.g.
        // after a backup restore). Ask the leader which.
        let check = self.check_timeline_state(new_leader_addr, lineage).await;
        let action = match check {
            TimelineCheck::Match(_) | TimelineCheck::Mismatch(_) => {
                match self.standing_against(new_leader_addr).await {
                    WalStanding::Past(divergence) => StandbyAction::Rewind(divergence),
                    WalStanding::On => self.classify_streaming_gap(new_leader_addr).await,
                    WalStanding::Short => StandbyAction::Reprovision,
                    WalStanding::Unplaced | WalStanding::Unknown => StandbyAction::Defer,
                }
            }
            TimelineCheck::Unknown => {
                tracing::debug!(
                    new_leader = %new_leader_addr,
                    "Leader unreachable for timeline probe; deferring demote work"
                );
                StandbyAction::Defer
            }
            TimelineCheck::Foreign => StandbyAction::Defer,
        };
        Ok((action, check.followed()))
    }

    /// Whether replay has anywhere left to go: this standby holds WAL past
    /// where replay stopped, or the leader still holds the segment of the next
    /// byte, or has yet to write it. `None` when either side could not answer.
    ///
    /// A WAL switch leaves replay on a segment boundary, and the leader has no
    /// file for the next segment until it writes there.
    ///
    /// The leader names the segment, because `pg_walfile_name` cannot run in
    /// recovery. It names it on its own timeline, while a standby behind the
    /// leader's last switch reads it from the leader's file of an older one,
    /// so the leader's half matches by segment number, which is also all
    /// recycling goes by. Meaningful only for a standby on the leader's
    /// history: a matching timeline, or a directory `pg_rewind` found nothing
    /// to discard in. A diverged standby is a rewind.
    ///
    /// The local half matters for a standby restarting with a backlog: it can
    /// hold whole segments the leader has since recycled and still replay
    /// forward into ones the leader kept, and cloning it would throw away a
    /// recovery already in progress.
    async fn replay_can_continue(&self, leader_addr: SocketAddr) -> Option<bool> {
        let replay = self
            .execute_sql("SELECT pg_last_wal_replay_lsn()::text;")
            .await
            .ok()?;
        // One past replay: on a boundary itself, PostgreSQL before 17 names the
        // segment that ends there.
        let next = parse_lsn(&replay)? + 1;
        let next = format!("'{:X}/{:X}'::pg_lsn", next >> 32, next & 0xFFFF_FFFF);
        let answer = self
            .query_peer(
                leader_addr,
                &format!(
                    "SELECT pg_walfile_name({next}), {next} > pg_current_wal_lsn() \
                     OR EXISTS (SELECT 1 FROM pg_ls_waldir() WHERE length(name) = 24 \
                     AND right(name, 16) = right(pg_walfile_name({next}), 16));"
                ),
            )
            .await?;
        let (needed, retained) = answer.split_once('|')?;
        if retained == "t" {
            return Some(true);
        }
        // Same timeline only: `pg_wal` keeps segments from older ones, and the
        // 8-character prefix is the timeline in both names.
        let local = self
            .execute_sql(&format!(
                "SELECT EXISTS (SELECT 1 FROM pg_ls_waldir() \
                 WHERE length(name) = 24 AND left(name, 8) = left('{needed}', 8) \
                 AND name > '{needed}');"
            ))
            .await
            .ok()?;
        match local.trim() {
            "t" => Some(true),
            "f" => Some(false),
            _ => None,
        }
    }

    /// What to do about a standby on its leader's history that is not
    /// streaming: `PostgreSQL`'s own retry recovers it, unless it is headed
    /// elsewhere, or the leader recycled the WAL it needs next.
    async fn classify_streaming_gap(&self, new_leader_addr: SocketAddr) -> StandbyAction {
        if !self.dead_branches(new_leader_addr).await.is_empty() {
            return StandbyAction::TurnBack;
        }
        let can_continue = self.replay_can_continue(new_leader_addr).await;
        let action = streaming_gap_action(can_continue);
        if action == StandbyAction::Reprovision {
            report_wal_hole(new_leader_addr);
        } else {
            tracing::debug!(
                new_leader = %new_leader_addr,
                ?can_continue,
                "Streaming broken with the WAL we need still on the leader; deferring \
                 (PG will retry)"
            );
        }
        action
    }

    /// Demote's in-recovery half: a standby that is already following
    /// someone, pointed at `new_leader_addr`.
    ///
    /// Decision tree, ordered cheapest-first to keep the hot path
    /// (steady-state follower) at two local SQL round-trips:
    ///
    ///   1. `take_wal_only_from`          — a local file read, and local SQL:
    ///      is a walreceiver open to anyone else? Its end comes before the
    ///      comparison, or this node could run past the fork after it.
    ///   2. `standby_config_would_change` — local file read.
    ///   3. `streaming_active`            — local SQL: is our
    ///      `pg_stat_wal_receiver` row in 'streaming' state?
    ///   4. `check_timeline_state`        — remote psql to leader,
    ///      <=1.5s wall-clock, `Unknown` on unreachable.
    ///   5. `standing_against`            — a second one, for its history.
    ///
    /// Truth table, by what the last says of this node's WAL:
    ///
    /// ```text
    ///                  On                      Past       Short  Unplaced  Unknown
    /// config changes   repoint                 pg_rewind  clone  attach    defer
    /// it is the same   PG retries, or it is    pg_rewind  clone  defer     defer
    ///                  turned back or cloned
    /// ```
    ///
    /// Streaming under an unchanged config is the steady state, and asks the
    /// leader nothing.
    async fn repoint_standby(
        &mut self,
        new_leader_addr: SocketAddr,
        terms: FollowTerms,
    ) -> Result<Followed> {
        self.take_wal_only_from(Some(new_leader_addr)).await?;
        let (action, followed) = self
            .decide_standby_action(new_leader_addr, terms.lineage)
            .await?;
        let action = match action {
            StandbyAction::Repoint if self.given_up().await?.is_some() => {
                self.catch_up(new_leader_addr).await?
            }
            action => action,
        };
        match action {
            StandbyAction::NoOp => return Ok(followed),
            StandbyAction::Defer => return Ok(Followed::Deferred),
            StandbyAction::Attach => {
                self.attach_without_sync_name(new_leader_addr).await?;
                return Ok(Followed::Deferred);
            }
            StandbyAction::Reprovision => {
                self.reprovision_from(new_leader_addr, terms.lineage)
                    .await?;
                return Ok(followed);
            }
            StandbyAction::TurnBack => {
                let dead = self.dead_branches(new_leader_addr).await;
                tracing::warn!(new_leader = %new_leader_addr, ?dead, "Restarting to turn back");
                self.stop().await?;
                for timeline in dead {
                    self.forget_history_of(timeline).await?;
                }
                self.start().await?;
                return Ok(Followed::Deferred);
            }
            StandbyAction::Repoint => {
                // `primary_conninfo` and `primary_slot_name` reload from
                // PostgreSQL 13: the walreceiver reconnects to the new leader
                // with no restart.
                tracing::info!(new_leader = %new_leader_addr, "Re-pointing standby to new primary");
                self.follow_by_name(new_leader_addr).await?;
            }
            StandbyAction::Rewind(Divergence { held, fork }) => {
                // Judged before anything stops: a refused node stays up and
                // readable for the operator, following nobody, and is refused
                // again on every pass.
                if let Err(refused) = self
                    .judge_discard(held.lsn, fork, terms.async_through)
                    .await
                {
                    self.take_wal_only_from(None).await?;
                    return Err(refused);
                }
                // Both read while PG is still up: the divergence gate's local
                // LSN, and where replay goes next, which decides what to do
                // with a directory pg_rewind finds nothing to discard in.
                let pre_stop_lsn = self.capture_lsn_for_rewind_gate().await;
                let can_continue = self.replay_can_continue(new_leader_addr).await;
                self.stop().await?;
                tracing::warn!(
                    new_leader = %new_leader_addr,
                    "Standby is past the leader's history - running pg_rewind"
                );
                match self
                    .rewind_onto_leader(new_leader_addr, pre_stop_lsn, terms)
                    .await?
                {
                    RewindOutcome::Reprovisioned => return Ok(followed),
                    // Nothing to discard on disk, so a gap in the WAL it needs
                    // next. Restarting it unchanged would only bring it back
                    // here.
                    RewindOutcome::OnLeaderHistory
                        if streaming_gap_action(can_continue) == StandbyAction::Reprovision =>
                    {
                        report_wal_hole(new_leader_addr);
                        // Its control file does not say it received this much.
                        self.give_up(fork, Rewind::None).await?;
                        self.reprovision_from(new_leader_addr, terms.lineage)
                            .await?;
                        return Ok(followed);
                    }
                    RewindOutcome::Rewound | RewindOutcome::OnLeaderHistory => {
                        self.start_on(new_leader_addr, terms.lineage).await?;
                    }
                }
            }
        }
        // Sweep slots this node may still own from a prior leadership term.
        if let Err(e) = self.drop_inactive_replica_slots().await {
            tracing::warn!(error = %e, "Could not enumerate slots to sweep after demote");
        }
        Ok(followed)
    }

    /// Follow `leader` by the name a sync list counts this standby by, once it
    /// is shown to be on that leader's history and to hold what it gave up.
    async fn follow_by_name(&self, leader: SocketAddr) -> Result<()> {
        // First: a primary that crashed is one no longer once it follows.
        self.ensure_standby_signal().await?;
        self.configure_standby(leader).await?;
        self.reload_config().await
    }

    /// Stream from `leader` under no sync name, to get back what this node gave
    /// up; what is to be done about it if it does not.
    async fn catch_up(&self, leader: SocketAddr) -> Result<StandbyAction> {
        self.attach_without_sync_name(leader).await?;
        if self.streaming_active().await {
            return Ok(StandbyAction::Defer);
        }
        Ok(self.classify_streaming_gap(leader).await)
    }

    /// Start as a standby of `leader`, and give it its sync name at once if it
    /// can show in time that it may have it: until then commits may wait for
    /// this standby alone. Anything else is left to the next pass.
    async fn start_on(&mut self, leader: SocketAddr, lineage: LineageTerm) -> Result<()> {
        // A crashed primary follows nobody before it has shown that it lost
        // nothing.
        if !self.crashed_as_primary().await {
            self.configure_standby(leader).await?;
        }
        self.start().await?;
        let placed = async {
            while !matches!(self.wal_end().await, Ok(Some(_))) {
                tokio::time::sleep(PLACE_POLL).await;
            }
        };
        if tokio::time::timeout(PLACE_BUDGET, placed).await.is_ok()
            && let (StandbyAction::Repoint, _) = self.decide_standby_action(leader, lineage).await?
        {
            self.follow_by_name(leader).await?;
        }
        Ok(())
    }

    /// See to a server that runs on a directory put in place of this node's and
    /// takes no session yet. It replays what came with that, or waits for more
    /// from the leader it was rewound onto. Once that one leads no longer, or
    /// has recycled that WAL, it may wait for ever, and is cloned.
    async fn await_consistency(
        &mut self,
        leader: SocketAddr,
        lineage: LineageTerm,
    ) -> Result<Followed> {
        let recycled = self.wal_recycled.load(Ordering::Acquire);
        if recycled || self.lost_its_source(leader).await? {
            if recycled {
                report_wal_hole(leader);
            } else {
                tracing::warn!(%leader, "The leader this node was rewound onto leads no longer");
            }
            self.reprovision_from(leader, lineage).await?;
            return Ok(Followed::Settled);
        }
        self.attach_without_sync_name(leader).await?;
        Ok(Followed::Deferred)
    }

    /// Rewind a stopped node whose clean stop left it past the leader's
    /// history. Refused, it starts as a standby of nobody, for an operator.
    async fn rewind_stopped_node(
        &mut self,
        new_leader_addr: SocketAddr,
        Divergence { held, fork }: Divergence,
        terms: FollowTerms,
    ) -> Result<()> {
        if let Err(refused) = self
            .judge_discard(held.lsn, fork, terms.async_through)
            .await
        {
            self.follow_nobody().await?;
            return Err(refused);
        }
        let outcome = self
            .rewind_onto_leader(new_leader_addr, Some(held.lsn), terms)
            .await?;
        if outcome != RewindOutcome::Reprovisioned {
            self.start_on(new_leader_addr, terms.lineage).await?;
        }
        Ok(())
    }

    /// Bring a stopped `PostgreSQL` back as a standby of `new_leader_addr`,
    /// repairing the data directory if it will not open on that leader.
    ///
    /// Startup cannot do this: a stored standby whose directory `PostgreSQL`
    /// refuses — the leader's timeline forked at, rather than after, its last
    /// checkpoint — fails identically at every boot, and the node has no
    /// leader address to repair against until Raft has started. So it leaves
    /// `PostgreSQL` down and the reconcile loop, which does know the leader,
    /// arrives here. So does a node whose rewind failed with it stopped, and one
    /// that holds no database, such as one that has just joined.
    async fn restart_or_repair_standby(
        &mut self,
        new_leader_addr: SocketAddr,
        terms: FollowTerms,
    ) -> Result<()> {
        let lineage = terms.lineage;
        if !data_dir::holds_database(&self.config.pg_data_dir)?
            || self.lost_its_source(new_leader_addr).await?
        {
            return self.reprovision_from(new_leader_addr, lineage).await;
        }
        let check = self.check_timeline_state(new_leader_addr, lineage).await;
        if former_primary_action(check) == FormerPrimaryAction::Rewind
            && let WalStanding::Past(divergence) = self.standing_against(new_leader_addr).await
        {
            return self
                .rewind_stopped_node(new_leader_addr, divergence, terms)
                .await;
        }
        // A clean stop says where a standby's replay ended and not what it had
        // received, and a crash not even that. `start` withholds the sync name
        // until the running server can say.
        match self.start_on(new_leader_addr, lineage).await {
            Ok(()) => return Ok(()),
            // A start that did not finish is not a directory that will not
            // open: a postmaster killed from outside, or a recovery slower
            // than the readiness budget, both come back on a later tick.
            // Rebuilding on those clones a healthy node — and holds the
            // supervisor lock across the clone, which reads as a dead node to
            // everything that needs it.
            Err(e) if !matches!(e, Error::PostgresRefusedToOpen(_)) => return Err(e),
            Err(_) => {}
        }
        // Straight to a clone, not through `pg_rewind`: the divergence gate
        // needs a local WAL position, that comes from a running server, and
        // this one will not start — so every rewind from here fails closed on
        // an unreadable local LSN and leaves the node exactly as stuck. What
        // the gate protects is not at risk either: an acknowledged write
        // required the leader as well as a standby, and `PostgreSQL` cannot
        // read this directory to ship what is in it regardless.
        metrics::counter!("pgbattery_unopenable_standby_rebuilt").increment(1);
        tracing::error!(
            new_leader = %new_leader_addr,
            "PostgreSQL will not open on this data directory — rebuilding it from the leader"
        );
        self.reprovision_from(new_leader_addr, lineage).await
    }

    /// Demote this node to standby of `new_leader_addr` (idempotent).
    ///
    /// Three cases:
    /// - Already a standby of the right leader on a matching timeline →
    ///   no-op (no file write, no PG restart).
    /// - Already a standby but config is stale or timeline diverged →
    ///   reload with the new conninfo, or stop, `pg_rewind` and start.
    /// - Currently a primary → full demote with `pg_rewind`.
    ///
    /// `terms` bound how much divergent WAL a rewind may discard and name the
    /// lineage a leader must serve before this node stops to follow it.
    ///
    /// # Errors
    /// Returns an error if the recovery-state probe fails, or the node cannot
    /// be reconfigured and restarted to follow `new_leader_addr`.
    pub async fn demote(
        &mut self,
        new_leader_addr: SocketAddr,
        terms: FollowTerms,
    ) -> Result<Followed> {
        if self.postmaster_state()? == PostmasterState::NotRunning {
            self.restart_or_repair_standby(new_leader_addr, terms)
                .await?;
            return Ok(Followed::Settled);
        }
        let in_recovery = match self.is_in_recovery().await {
            Ok(in_recovery) => in_recovery,
            Err(_) if self.on_record().await?.is_some() => {
                return self.await_consistency(new_leader_addr, terms.lineage).await;
            }
            Err(e) => {
                return Err(Error::Postgres(format!(
                    "Failed to probe recovery state before demotion: {e}"
                )));
            }
        };
        if in_recovery {
            return self.repoint_standby(new_leader_addr, terms).await;
        }

        tracing::info!(
            new_leader = %new_leader_addr,
            "Demoting to replica (may require pg_rewind for timeline sync)"
        );

        // Reach the leader before stopping for it — see `former_primary_action`.
        let check = self
            .check_timeline_state(new_leader_addr, terms.lineage)
            .await;
        if former_primary_action(check) == FormerPrimaryAction::Defer {
            metrics::counter!("pgbattery_demote_deferred_unreachable_leader").increment(1);
            tracing::warn!(
                new_leader = %new_leader_addr,
                "New leader's timeline could not be probed - deferring demote rather than \
                 stopping PostgreSQL to rewind onto a node that may not be able to serve"
            );
            return Ok(Followed::Deferred);
        }
        match self.standing_against(new_leader_addr).await {
            WalStanding::On | WalStanding::Short => {}
            WalStanding::Past(Divergence { held, fork }) => {
                if let Err(refused) = self
                    .judge_discard(held.lsn, fork, terms.async_through)
                    .await
                {
                    self.follow_nobody().await?;
                    return Err(refused);
                }
            }
            WalStanding::Unplaced | WalStanding::Unknown => return Ok(Followed::Deferred),
        }

        // For demoting a former primary:
        // 1. Capture the divergence gate's local-LSN input while PG is
        //    still up, then stop PostgreSQL
        let pre_stop_lsn = self.capture_lsn_for_rewind_gate().await;
        self.stop().await?;

        // 2. Run pg_rewind to sync with new primary's timeline
        //    This is necessary because the former primary may have WAL on a different timeline
        tracing::info!("Running pg_rewind to sync timelines");
        if let Err(e) = self
            .run_pg_rewind(new_leader_addr, pre_stop_lsn, terms.async_through)
            .await
            .and_then(former_primary_rewound)
        {
            // Same recovery as the in-recovery path: a directory this leader
            // cannot be followed from in place is rebuilt from it, never left
            // stopped for someone to notice. See `rewind_recovery`.
            match rewind_recovery(&e) {
                RewindRecovery::RestartInPlace => return Err(e),
                RewindRecovery::Reprovision => {
                    metrics::counter!("pgbattery_pg_rewind_target_compromised").increment(1);
                    tracing::error!(error = %e, "This directory cannot be rewound; rebuilding it from the leader");
                    self.reprovision_from(new_leader_addr, terms.lineage)
                        .await?;
                    return Ok(check.followed());
                }
            }
        }

        // 3. Create standby.signal (pg_rewind does not manage this — see ensure_standby_signal)
        self.ensure_standby_signal().await?;

        // 4. Configure primary_conninfo and start as standby
        self.start_on(new_leader_addr, terms.lineage).await?;
        if self.given_up().await?.is_some() {
            // It takes no session yet: `await_consistency` is next.
            return Ok(Followed::Deferred);
        }

        // 5. Verify we're actually in recovery mode now
        // start() already waits for pg_isready; query recovery state directly.
        let in_recovery_now = self.is_in_recovery().await.map_err(|e| {
            Error::Postgres(format!(
                "Failed to verify recovery state after demotion restart: {e}"
            ))
        })?;
        if !in_recovery_now {
            tracing::error!("Demotion failed - PostgreSQL is not in recovery mode after restart");
            return Err(Error::Postgres(
                "Demotion failed: PostgreSQL did not enter recovery mode. \
                 Timeline divergence may require manual intervention (pg_basebackup)."
                    .to_string(),
            ));
        }

        // This node was the primary, so its `replica_*` slots are now orphaned.
        if let Err(e) = self.drop_inactive_replica_slots().await {
            tracing::warn!(error = %e, "Could not enumerate slots to sweep after demote");
        }

        tracing::info!("Demotion complete, now replica");
        metrics::gauge!("pgbattery_pg_is_primary").set(0.0);

        Ok(check.followed())
    }

    /// Are we currently streaming WAL from the configured leader?
    ///
    /// Pure local query against `pg_stat_wal_receiver`. Fast (no network)
    /// and authoritative for "is my replication healthy". When this returns
    /// true:
    /// - **Timeline matches** the leader's (PG would refuse to stream otherwise).
    /// - **Role is standby** (`pg_stat_wal_receiver` is only populated in recovery).
    ///
    /// So we can skip the remote timeline probe entirely.
    ///
    /// Contract on the caller: this fast-path is only safe **after** the
    /// caller has verified (a) `is_in_recovery() == true` and (b) the
    /// configured `primary_conninfo` matches `expected_leader`. `demote()`
    /// does both: the `in_recovery` check sits at the top of the function,
    /// and `standby_config_would_change` returns false before this is
    /// called. Without those, "streaming" doesn't tell us *what* we're
    /// streaming from — it could in principle be a stale conninfo to an
    /// old leader. Don't call this from other contexts without
    /// re-establishing the role/config invariants.
    ///
    /// Returns false on any error (probe failure → fail-closed; caller
    /// proceeds to the remote timeline probe).
    async fn streaming_active(&self) -> bool {
        self.execute_sql("SELECT count(*) FROM pg_stat_wal_receiver WHERE status = 'streaming';")
            .await
            .is_ok_and(|s| s.trim() == "1")
    }

    /// Compare local timeline against the leader's current writing timeline.
    ///
    /// `Match` and `Mismatch` are derived from a successful probe; `Unknown`
    /// means the leader isn't reachable (or returned malformed data). The
    /// caller distinguishes:
    ///
    /// - `Match` → no rewind needed.
    /// - `Mismatch` → must `pg_rewind` to align with the leader's new
    ///   timeline.
    /// - `Unknown` → can't determine, and can't `pg_rewind` either (it
    ///   needs the same connection). Defer; the next reconciler pass
    ///   retries when the leader may be reachable.
    ///
    /// **Why this can't fail-safe to `Mismatch`**: when the leader is
    /// unreachable, `pg_rewind` would also fail. Treating Unknown as
    /// Mismatch would loop forever trying to rewind from a dead source.
    async fn check_timeline_state(
        &self,
        leader_addr: SocketAddr,
        lineage: LineageTerm,
    ) -> TimelineCheck {
        let Some(local) = self.get_local_timeline().await else {
            tracing::warn!("Unable to determine local timeline");
            return TimelineCheck::Unknown;
        };
        let Some((remote, remote_lineage)) = self.probe_leader(leader_addr).await else {
            tracing::debug!(
                leader = %leader_addr,
                "Leader timeline probe failed - leader likely unreachable"
            );
            return TimelineCheck::Unknown;
        };
        if !serves_cluster_lineage(lineage, Some(remote_lineage)) {
            metrics::counter!("pgbattery_follow_refused_foreign_leader").increment(1);
            tracing::warn!(
                leader = %leader_addr,
                leader_lineage = remote_lineage,
                cluster_lineage = ?lineage,
                "The leader's address serves data that is not the cluster's committed lineage; \
                 not stopping to follow it"
            );
            return TimelineCheck::Foreign;
        }
        let timelines = Timelines {
            local,
            leader: remote,
        };
        if local == remote {
            tracing::debug!(timeline = local, "Timelines match");
            TimelineCheck::Match(timelines)
        } else {
            tracing::info!(
                local_timeline = local,
                leader_timeline = remote,
                "Timeline mismatch detected"
            );
            TimelineCheck::Mismatch(timelines)
        }
    }

    /// Leader's CURRENT writing timeline and its lineage, in one round trip.
    ///
    /// The WAL file name starts with the live write timeline;
    /// `pg_control_checkpoint().timeline_id` lags it until the first
    /// post-promotion checkpoint. `None` when the leader does not answer, is
    /// not a primary yet, or has no slot for this node yet: a walreceiver
    /// refused for that waits `wal_retrieve_retry_interval` (5 s) to retry.
    async fn probe_leader(&self, addr: SocketAddr) -> Option<(u64, u64)> {
        let output = self
            .query_peer(
                addr,
                &format!(
                    "SELECT CASE WHEN NOT pg_is_in_recovery() \
                     THEN pg_walfile_name(pg_current_wal_lsn()) || '|' || system_identifier END \
                     FROM pg_control_system() \
                     WHERE EXISTS (SELECT FROM pg_replication_slots WHERE slot_name = '{}');",
                    ReplicationSlot::for_node(self.config.node_id)
                ),
            )
            .await?;
        parse_leader_probe(&output)
    }

    /// A peer server's lineage, or `None` when it does not answer.
    async fn peer_lineage(&self, addr: SocketAddr) -> Option<u64> {
        self.query_peer(addr, "SELECT system_identifier FROM pg_control_system();")
            .await?
            .parse()
            .ok()
    }

    /// One query against a peer's server, its trimmed output; `None` on an
    /// unreachable peer, a failed query, or the 1.5 s budget running out.
    /// Every caller is on a follower's reconciler pass.
    pub(super) async fn query_peer(&self, addr: SocketAddr, sql: &str) -> Option<String> {
        self.query_peer_within(addr, sql, Duration::from_millis(1_500))
            .await
    }

    /// [`Self::query_peer`] for a statement that takes longer.
    pub(super) async fn query_peer_within(
        &self,
        addr: SocketAddr,
        sql: &str,
        budget: Duration,
    ) -> Option<String> {
        let psql = self.config.pg_bin_dir.join("psql");
        let conninfo = format!(
            "host={} port={} user={} dbname=postgres connect_timeout=1",
            addr.ip(),
            addr.port(),
            self.config.pg_user
        );
        // `kill_on_drop(true)` so a timeout reaps the spawned psql.
        let fut = Command::new(&psql)
            .arg("-w")
            .arg("-tAXq")
            .arg("-c")
            .arg(sql)
            .arg(&conninfo)
            .kill_on_drop(true)
            .output();
        let output = tokio::time::timeout(budget, fut).await.ok()?.ok()?;
        if !output.status.success() {
            return None;
        }
        Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
    }

    /// Create an empty `standby.signal` file in the data directory if it isn't
    /// already there.
    ///
    /// `pg_rewind` synchronizes the target data directory against a source primary.
    /// The source primary has no `standby.signal`, so during the sync `pg_rewind`
    /// may remove `standby.signal` from the target. Without it — but with a valid
    /// `pg_control` — `PostgreSQL` starts as a primary on the next boot.
    ///
    /// In a managed cluster this is catastrophic: the ex-replica comes up writing
    /// its own timeline, gets fenced, is demoted by the reconcile loop, triggers
    /// another `pg_rewind`, and the race between those operations can leave
    /// `minRecoveryPoint` pointing mid-WAL-record — permanently wedging replay.
    ///
    /// Every caller that invokes `pg_rewind` MUST call this before starting PG, so
    /// the node comes up as a standby as intended. The same applies after a full
    /// backup restore: `pg_basebackup` output carries no `standby.signal` either.
    ///
    /// # Errors
    /// Returns an error if the file cannot be created or durably synced.
    pub async fn ensure_standby_signal(&self) -> Result<()> {
        let signal_path = self.config.pg_data_dir.join("standby.signal");
        // `fs::write` returns before the data is on disk. The comment block
        // above is explicit about how catastrophic a missing standby.signal
        // is — an ex-replica boots as a primary on the next start. fsync the
        // file *and* the parent directory so a crash between `write()` and
        // PG start cannot leave the file absent / unreferenced.
        let file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&signal_path)
            .await
            .map_err(|e| Error::Postgres(format!("Failed to create standby.signal: {e}")))?;
        file.sync_all()
            .await
            .map_err(|e| Error::Postgres(format!("Failed to fsync standby.signal: {e}")))?;
        drop(file);
        // Parent-dir fsync persists the directory entry so the file is visible
        // after a crash. Tokio's fs::File doesn't expose dir-fsync directly,
        // so use spawn_blocking with std's File::sync_all on the dir handle.
        let parent = self.config.pg_data_dir.clone();
        tokio::task::spawn_blocking(move || {
            let dir = std::fs::File::open(&parent).map_err(|e| {
                Error::Postgres(format!("Failed to open pg_data_dir for fsync: {e}"))
            })?;
            dir.sync_all()
                .map_err(|e| Error::Postgres(format!("Failed to fsync pg_data_dir: {e}")))
        })
        .await
        .map_err(|e| Error::Postgres(format!("fsync task panicked: {e}")))?
    }

    /// Replace this node's data directory with one taken from `source_addr`.
    ///
    /// For a directory this leader cannot be followed from in place: one with
    /// no database, another lineage, a copy a rewind left half-written, or a
    /// standby whose WAL the leader no longer holds. A lineage this cluster
    /// never wrote to cannot hold a write it acknowledged, and the others hold
    /// nothing the leader lacks; anything else — a diverged but related history
    /// — goes through the rewind gate, which refuses rather than discards.
    ///
    /// The caller holds the supervisor lock, so no lease tick can observe a
    /// half-replaced directory.
    pub(super) async fn reprovision_from(
        &mut self,
        source_addr: SocketAddr,
        lineage: LineageTerm,
    ) -> Result<()> {
        // The one place local data is discarded: only for a copy of the
        // cluster's committed lineage, read from the source itself. A stale
        // leader view can name an address now serving a fresh initdb, and
        // "a different cluster" then describes the source, not this node.
        let source_lineage = self.peer_lineage(source_addr).await;
        if !serves_cluster_lineage(lineage, source_lineage) {
            metrics::counter!("pgbattery_reprovision_refused_foreign_source").increment(1);
            return Err(Error::Postgres(format!(
                "refusing to discard {} for a copy of {source_addr}: it serves lineage \
                 {source_lineage:?}, the cluster's committed lineage is {lineage:?}",
                self.config.pg_data_dir.display()
            )));
        }
        metrics::counter!("pgbattery_reprovision_foreign_data_dir").increment(1);
        tracing::warn!(
            source = %source_addr,
            data_dir = %self.config.pg_data_dir.display(),
            "Replacing what this data directory holds with a clone of the leader's"
        );
        self.give_up_for(source_addr).await?;
        self.stop().await?;
        let incoming = data_dir::begin(&self.config.pg_data_dir).await?;
        // The copy brings all the WAL it needs.
        self.set_rewind(Rewind::None).await?;
        self.run_pg_basebackup(source_addr, &incoming).await?;
        data_dir::finish(&self.config.pg_data_dir).await?;
        self.start_on(source_addr, lineage).await?;
        tracing::info!(
            source = %source_addr,
            "Re-provisioned from the leader and restarted as a standby"
        );
        Ok(())
    }

    /// Clone `source_addr`'s database into `dir`.
    ///
    /// Streams WAL (`-Xs`) against this node's own replication slot, so the
    /// source cannot recycle WAL the copy still needs. The copy is a standby
    /// (`-R` writes `standby.signal`) from the moment it is in place, or a
    /// crash right then would start it as a second primary.
    async fn run_pg_basebackup(&self, source_addr: SocketAddr, dir: &Path) -> Result<()> {
        let slot = ReplicationSlot::for_node(self.config.node_id).to_string();
        let status = Command::new(self.config.pg_bin_dir.join("pg_basebackup"))
            .arg("-w")
            .arg("-d")
            .arg(bounded_peer_conninfo(source_addr, &self.config.pg_user))
            .arg("-D")
            .arg(dir)
            .arg("-Fp")
            // At once, not over the leader's next checkpoint interval.
            .arg("--checkpoint=fast")
            .arg("-Xs")
            .arg("-R")
            .arg("-S")
            .arg(&slot)
            .kill_on_drop(true)
            .status()
            .await
            .map_err(|e| Error::Postgres(format!("Failed to run pg_basebackup: {e}")))?;
        if !status.success() {
            return Err(Error::Postgres(format!(
                "pg_basebackup from {source_addr} failed with exit code {:?}",
                status.code()
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::path::PathBuf;

    use pgbattery_core::{GivenUp, PgAuthMode, WalEnd, WalLevel};

    use super::super::config_files::{
        follows_another, with_writes_fenced, without_sync_name, without_upstream,
    };
    use super::super::fakes::supervisor_running;
    use super::*;

    /// Copies half of a database and hangs, unless `whole` exists.
    const CLONE: &str = r#"while [ "$1" != -D ]; do shift; done
echo 18 > "$2/PG_VERSION" && touch "$2/postgresql.conf" && mkdir "$2/global"
bin=$(dirname "$0")
[ -e "$bin/whole" ] || { touch "$bin/half"; exec sleep 60; }
touch "$2/global/pg_control" "$2/standby.signal""#;

    /// pgbattery dies while `pg_basebackup` runs, as in a power cut. What is
    /// left must not read as a database: one that will not start and may not be
    /// cloned over kept a node restarting for ever. Nor does the clone of a
    /// crashed primary read as one.
    #[tokio::test]
    async fn a_clone_cut_short_is_no_database_and_the_next_one_replaces_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut supervisor = supervisor_running(dir.path(), &[("pg_basebackup", CLONE)]);
        let data = dir.path().join("data");
        std::fs::write(data.join("standby.signal"), "crashed as a primary\n").unwrap();
        assert!(supervisor.crashed_as_primary().await);
        let leader: SocketAddr = "172.28.0.12:5434".parse().unwrap();
        let terms = FollowTerms {
            async_through: 0,
            lineage: LineageTerm::Unenforced,
        };
        let copying = async {
            while !dir.path().join("half").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            ended = supervisor.demote(leader, terms) => panic!("the copy ended: {ended:?}"),
            () = copying => {}
        }
        let started = supervisor.start().await;
        assert!(
            matches!(started, Err(Error::PostgresRefusedToOpen(_))),
            "{started:?}"
        );

        std::fs::write(dir.path().join("whole"), "").unwrap();
        // There is no server here to start on it.
        supervisor.demote(leader, terms).await.unwrap_err();
        for file in ["PG_VERSION", "global/pg_control", "standby.signal"] {
            assert!(data.join(file).exists(), "{file} is missing");
        }
        assert!(!supervisor.crashed_as_primary().await);
    }

    /// Rewound, it takes no session before it has all the WAL its source had.
    /// While that one leads it is left to get there, and after that nobody may
    /// have the rest.
    #[tokio::test]
    async fn a_rewound_node_is_cloned_once_its_source_leads_no_longer() {
        let dir = tempfile::tempdir().unwrap();
        let mut supervisor = supervisor_running(
            dir.path(),
            &[
                (
                    "pg_ctl",
                    "[ \"$1\" != stop ] || kill \"$(cat \"$(dirname \"$0\")/pid\")\"",
                ),
                ("psql", "echo 7000"),
                (
                    "pg_basebackup",
                    "echo \"$@\" >> \"$(dirname \"$0\")/clones\"; exit 1",
                ),
            ],
        );
        let data = dir.path().join("data");
        std::fs::write(data.join("PG_VERSION"), "18\n").unwrap();
        let server = Command::new("sleep").arg("60").kill_on_drop(true).spawn();
        let server = server.unwrap();
        std::fs::write(dir.path().join("pid"), server.id().unwrap().to_string()).unwrap();
        supervisor.child = Some(server);
        let [source, next]: [SocketAddr; 2] = [2, 3].map(|port| ([127, 0, 0, 1], port).into());
        let (timeline, lsn) = (1, 0x0300_0060);
        let end = WalEnd { timeline, lsn };
        let onto = Rewind::Onto(source);
        supervisor.give_up(end, onto).await.unwrap();
        let terms = FollowTerms {
            async_through: 0,
            lineage: LineageTerm::Unenforced,
        };
        let clones = || std::fs::read_to_string(dir.path().join("clones")).unwrap_or_default();

        let followed = supervisor.demote(source, terms).await.unwrap();
        assert_eq!((followed, clones()), (Followed::Deferred, String::new()));
        assert!(supervisor.is_alive().unwrap());

        supervisor.demote(next, terms).await.unwrap_err();
        assert!(clones().contains("port=3 "), "{}", clones());
        // A clone brings its WAL along, and waits for nobody.
        let rewind = Rewind::None;
        let on_record = supervisor.on_record().await.unwrap();
        assert_eq!(on_record, Some(GivenUp { end, rewind }));
    }

    fn config() -> SupervisorConfig {
        SupervisorConfig {
            pg_bin_dir: PathBuf::from("/nonexistent"),
            pg_data_dir: PathBuf::from("/nonexistent"),
            pg_port: 5_432,
            pg_user: "postgres".to_string(),
            wal_level: WalLevel::Replica,
            node_id: 1,
            pg_auth_mode: PgAuthMode::Trust,
            wal_archive_dir: None,
        }
    }

    #[test]
    fn only_a_standby_on_the_leaders_history_follows_it_by_name() {
        assert_eq!(action_to_follow(WalStanding::On), StandbyAction::Repoint);
        let divergence = Divergence {
            held: WalEnd {
                timeline: 1,
                lsn: 200,
            },
            fork: WalEnd {
                timeline: 1,
                lsn: 100,
            },
        };
        assert_eq!(
            action_to_follow(WalStanding::Past(divergence)),
            StandbyAction::Rewind(divergence)
        );
        assert_eq!(
            action_to_follow(WalStanding::Short),
            StandbyAction::Reprovision
        );
        assert_eq!(
            action_to_follow(WalStanding::Unplaced),
            StandbyAction::Attach
        );
        assert_eq!(action_to_follow(WalStanding::Unknown), StandbyAction::Defer);
    }

    /// What `start` leaves of the sync name: nothing that a sync list matches,
    /// and a configuration the next pass finds changed.
    #[test]
    fn a_start_takes_the_sync_name_and_a_pass_gives_it_back() {
        let config = config();
        let leader: SocketAddr = "172.28.0.12:5434".parse().unwrap();
        let named = Supervisor::compute_standby_auto_conf("", leader, &config);
        assert!(named.contains("application_name=pgbattery_node_1'"));
        let started = without_sync_name(&named);
        assert!(!started.contains("pgbattery_node_"), "{started}");
        assert!(started.contains("host=172.28.0.12 port=5434"));
        assert_eq!(without_sync_name(&started), started);
        let given_back = Supervisor::compute_standby_auto_conf(&started, leader, &config);
        assert_eq!(given_back, named);
    }

    /// A standby attached without its sync name follows its leader as much as
    /// one with it: read as another's, it would be detached on every pass.
    #[test]
    fn a_standby_follows_another_by_address_and_not_by_name() {
        let leader: SocketAddr = "172.28.0.12:5434".parse().unwrap();
        let named = Supervisor::compute_standby_auto_conf("", leader, &config());
        for attached in [without_sync_name(&named), named] {
            assert!(!follows_another(&attached, Some(leader)));
            assert!(follows_another(&attached, None));
            let another = "172.28.0.1:5434".parse().unwrap();
            assert!(follows_another(&attached, Some(another)));
            let detached = without_upstream(&attached);
            assert!(!follows_another(&detached, Some(another)));
            assert!(!follows_another(&detached, None));
        }
    }

    /// Two writers share `postgresql.auto.conf`: the standby config and the
    /// start fence. Each must leave the other's output alone, or the standby
    /// check sees a change after every start and restarts the standby on
    /// every reconcile tick — each restart ending its walreceiver.
    #[test]
    fn a_fenced_standby_config_is_left_alone_by_both_writers() {
        let config = config();
        let leader: SocketAddr = "172.28.0.12:5434".parse().unwrap();
        let primary_before = "# Do not edit this file manually!\n\
                              default_transaction_read_only = 'off'\n\
                              synchronous_standby_names = 'FIRST 1 (a)'\n";
        let standby = Supervisor::compute_standby_auto_conf(primary_before, leader, &config);
        let started = with_writes_fenced(&standby);
        assert_eq!(
            Supervisor::compute_standby_auto_conf(&started, leader, &config),
            started,
            "the standby config must be a fixed point after the start fence"
        );
        assert_eq!(with_writes_fenced(&started), started);
        assert!(started.contains("default_transaction_read_only = 'on'"));
        assert!(started.contains("primary_slot_name = "));
        let nobody = format!("synchronous_standby_names = '{NO_STANDBY}'");
        assert!(started.contains(&nobody), "{started}");
    }

    #[test]
    fn a_standby_replay_cannot_carry_forward_is_rebuilt() {
        // "PG will retry" is only true while there is WAL left to reach.
        assert_eq!(
            streaming_gap_action(Some(false)),
            StandbyAction::Reprovision
        );
        assert_eq!(
            streaming_gap_action(Some(true)),
            StandbyAction::Defer,
            "a backlog left to replay, or a leader that still holds the segment"
        );
        // The probe crosses a process boundary and a network; its failing is
        // no evidence for discarding a data directory.
        assert_eq!(streaming_gap_action(None), StandbyAction::Defer);
    }

    #[test]
    fn a_former_primary_defers_rather_than_stopping_for_an_unreachable_leader() {
        // It holds WAL the leader may be waiting for; stopping strands both.
        assert_eq!(
            former_primary_action(TimelineCheck::Unknown),
            FormerPrimaryAction::Defer
        );
    }

    /// A wiped bootstrap node initdb's a fresh cluster on the address a
    /// stale leader view still names. A standby that stopped to rewind onto
    /// it found "a different cluster" and discarded its own copy of the real
    /// data to clone the impostor's. Only a source proven to serve the
    /// committed lineage is followed or cloned.
    #[test]
    fn only_a_source_serving_the_committed_lineage_is_followed() {
        let committed = |lineage| LineageTerm::Committed(lineage);
        assert!(serves_cluster_lineage(committed(Some(7)), Some(7)));
        assert!(!serves_cluster_lineage(committed(Some(7)), Some(9)));
        assert!(!serves_cluster_lineage(committed(Some(7)), None));
        assert!(!serves_cluster_lineage(committed(None), Some(7)));
        assert!(!serves_cluster_lineage(committed(None), None));
        // A cluster below the feature level that records a lineage cannot
        // commit one; its followers act as they did before it existed.
        assert!(serves_cluster_lineage(LineageTerm::Unenforced, Some(9)));
        assert!(serves_cluster_lineage(LineageTerm::Unenforced, None));
        assert_eq!(
            former_primary_action(TimelineCheck::Foreign),
            FormerPrimaryAction::Defer,
            "a former primary does not stop for a foreign source either"
        );
    }

    /// The leader probe answers timeline and lineage in one row; anything
    /// else reads as no answer, never as a lineage.
    #[test]
    fn the_leader_probe_reads_timeline_and_lineage() {
        assert_eq!(
            parse_leader_probe("000000050000000000000004|7696920521815543832\n"),
            Some((5, 7_696_920_521_815_543_832))
        );
        assert_eq!(parse_leader_probe("000000050000000000000004"), None);
        assert_eq!(parse_leader_probe("00000005|x"), None);
        assert_eq!(parse_leader_probe(""), None);
    }

    /// And what the rewind comes to names the timelines the check compared.
    #[test]
    fn a_reachable_leader_still_gets_the_rewind() {
        let on = |local, leader| Timelines { local, leader };
        for (check, compared) in [
            (TimelineCheck::Match(on(2, 2)), on(2, 2)),
            (TimelineCheck::Mismatch(on(1, 2)), on(1, 2)),
        ] {
            assert_eq!(
                former_primary_action(check),
                FormerPrimaryAction::Rewind,
                "{check:?}"
            );
            assert_eq!(check.followed(), Followed::Moved(compared));
        }
        assert_eq!(TimelineCheck::Unknown.followed(), Followed::Deferred);
    }
}
