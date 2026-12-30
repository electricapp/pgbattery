//! Following a leader: promote, demote, re-point, rewind or rebuild onto it,
//! and the probes of the leader and of local replay that decide which.

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use pgbattery_core::constants::PG_CTL_PROMOTE_TIMEOUT_MS;
use pgbattery_core::{Error, ReplicationSlot, Result, format_lsn, parse_hex32, parse_lsn};
use tokio::fs;
use tokio::process::Command;

use super::clone::Deposal;
use super::config_files::{
    conninfo_address, counting_nobody, with_auto_conf_setting, without_upstream,
};
use super::data_dir;
use super::half_a_record::HalfARecord;
use super::standing::{Divergence, WalStanding};
use super::{PostmasterState, Supervisor, SupervisorConfig, sync_name};
use crate::program;

#[cfg(kani)]
mod proofs;

/// How long a standby just started gets to say where its WAL ends, before the
/// next pass asks it, and how often it is asked.
const PLACE_BUDGET: Duration = Duration::from_secs(1);
const PLACE_POLL: Duration = Duration::from_millis(20);

/// How long a peer's server may take to answer a query on a connection of its
/// own. That is up to six round trips, for TCP, no TLS, a password and the
/// query, and a leader keeps its lease over any of up to a second.
const PEER_ANSWERS_WITHIN: Duration = Duration::from_secs(6);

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
pub(super) const fn serves_cluster_lineage(term: LineageTerm, source: Option<u64>) -> bool {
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
pub enum FormerPrimaryAction {
    /// Stop where it stands, and come back as a standby of nobody, which goes
    /// by [`action_to_follow`].
    Stop,
    /// Leave its own history, as of [`StandbyAction::Rewind`].
    Rewind(Divergence),
    /// Stay up and retry on the next reconcile tick.
    Defer,
}

/// Whether a former primary may stop its `PostgreSQL` to follow the leader.
///
/// Defers on an unreachable leader, as the standby path already does: stopping
/// a node that holds WAL the leader is waiting for leaves both stuck.
/// The caller has already fenced this node, so what stays up cannot write.
const fn former_primary_action(timeline: TimelineCheck) -> FormerPrimaryAction {
    match timeline {
        TimelineCheck::Match(_) | TimelineCheck::Mismatch(_) => FormerPrimaryAction::Stop,
        TimelineCheck::Unknown | TimelineCheck::Foreign => FormerPrimaryAction::Defer,
    }
}

/// How a former primary steps down for a leader it may stop for, by where its
/// WAL stands against that leader's history. Without that history, the start
/// after a stop would not know either.
#[must_use]
pub const fn action_to_step_down(standing: WalStanding) -> FormerPrimaryAction {
    match standing {
        WalStanding::On(_) | WalStanding::Short | WalStanding::Unreplayed => {
            FormerPrimaryAction::Stop
        }
        WalStanding::Past(divergence) => FormerPrimaryAction::Rewind(divergence),
        WalStanding::Unplaced | WalStanding::Unknown => FormerPrimaryAction::Defer,
    }
}

/// What the demote path should do once we have probed local + leader state.
///
/// Computed by `Supervisor::decide_standby_action` — extracting the
/// outcomes from the decision tree keeps `demote()` short and makes the
/// truth table grep-able. The simulation goes by it too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StandbyAction {
    /// Already streaming from the requested leader on a matching timeline.
    NoOp,
    /// Decision deferred (leader unreachable or not a primary yet, transient
    /// streaming gap, or another cluster's data at its address). Caller
    /// returns Ok(()) and lets the reconcile loop retry.
    Defer,
    /// All of this standby's WAL is on the history of the leader, which is on
    /// this timeline — rewrite the conninfo, with the sync name for it, and
    /// reload; the walreceiver reconnects to the new leader with no restart and
    /// no `pg_rewind`.
    Repoint(u32),
    /// This standby holds WAL the leader's history does not have — `pg_rewind`
    /// a copy of it, or follow nobody if that may cost more than the RPO allows.
    Rewind(Divergence),
    /// This standby is headed where the leader did not go — restart it, which
    /// shows what of its WAL is whole ([`WalStanding::Unreplayed`]), without the
    /// history of any promotion that came to nothing
    /// (`Supervisor::dead_branches`) and without the beginning of a record at
    /// its end (`Supervisor::half_a_record`).
    TurnBack,
    /// The leader no longer holds WAL this standby still needs, or this node
    /// lost WAL as a primary — discard the directory and clone the leader's.
    /// See `streaming_gap_action` and [`WalStanding::Short`].
    Reprovision,
}

/// How a standby follows a leader it is not configured for, by where its WAL
/// stands against that leader's history.
///
/// Until it has replayed what is on its disk that is not known, and it needs
/// nothing from anyone: startup asks for WAL only after that.
#[must_use]
pub const fn action_to_follow(standing: WalStanding) -> StandbyAction {
    match standing {
        WalStanding::On(timeline) => StandbyAction::Repoint(timeline),
        WalStanding::Past(divergence) => StandbyAction::Rewind(divergence),
        WalStanding::Unreplayed => StandbyAction::TurnBack,
        WalStanding::Short => StandbyAction::Reprovision,
        WalStanding::Unplaced | WalStanding::Unknown => StandbyAction::Defer,
    }
}

/// The same of a standby that follows it by the name for `named_on`, and does
/// not stream that timeline.
///
/// On its history, `PostgreSQL` retries by itself, but a leader on another
/// timeline does not count that name.
#[must_use]
pub const fn action_to_go_on(standing: WalStanding, named_on: u32) -> StandbyAction {
    match standing {
        WalStanding::On(timeline) if timeline == named_on => StandbyAction::Defer,
        standing => action_to_follow(standing),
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
    pub(super) async fn configure_standby(
        &self,
        leader_addr: SocketAddr,
        placed_on: Option<u32>,
    ) -> Result<bool> {
        let follow = |existing: &str| {
            Self::compute_standby_auto_conf(existing, leader_addr, placed_on, &self.config)
        };
        let changed = self.rewrite_auto_conf(follow).await?;
        tracing::debug!(leader = %leader_addr, ?placed_on, changed, "Standby configured");
        Ok(changed)
    }

    /// For which timeline this node is configured to follow `leader_addr` by its
    /// sync name; `None` if [`Self::configure_standby`] has yet to do that. A
    /// file read and a comparison, with no query.
    async fn named_on(&self, leader_addr: SocketAddr) -> Result<Option<u32>> {
        let existing = self.read_auto_conf().await?;
        let named_on = sync_name::named_on(&existing, self.config.node_id);
        let same = |named_on: &u32| {
            let named_on = Some(*named_on);
            Self::compute_standby_auto_conf(&existing, leader_addr, named_on, &self.config)
                == existing
        };
        Ok(named_on.filter(same))
    }

    /// Pure: compute the postgresql.auto.conf contents we want for a standby
    /// of `leader_addr`, setting the replication settings we manage in place.
    ///
    /// It gets the name that a sync list counts only if it was `placed_on` the
    /// history of that leader's timeline (`process/sync_name.rs`).
    pub(super) fn compute_standby_auto_conf(
        existing: &str,
        leader_addr: SocketAddr,
        placed_on: Option<u32>,
        cfg: &SupervisorConfig,
    ) -> String {
        let name = placed_on.map_or_else(
            || sync_name::of_nobody_yet(cfg.node_id),
            |timeline| sync_name::of_node(cfg.node_id, timeline),
        );
        let conninfo = format!(
            "'{}user={} application_name={name}'",
            conninfo_address(leader_addr),
            cfg.pg_user
        );
        let slot = format!("'{}'", ReplicationSlot::for_node(cfg.node_id));
        let text = with_auto_conf_setting(existing, "primary_conninfo", Some(&conninfo));
        counting_nobody(&with_auto_conf_setting(
            &text,
            "primary_slot_name",
            Some(&slot),
        ))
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
        // catches a wedged pg_ctl itself, which is killed then (pg_ctl only
        // signals then waits, so that leaves the postmaster unharmed).
        let promotion_start = Instant::now();
        let mut promote_cmd = Command::new(&pg_ctl);
        promote_cmd
            .arg("promote")
            .arg("-D")
            .arg(&self.config.pg_data_dir)
            .arg("-w");
        let status = match tokio::time::timeout(
            Duration::from_millis(PG_CTL_PROMOTE_TIMEOUT_MS),
            program::status(&mut promote_cmd),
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
        let armed = async {
            // The one that `pg_ctl promote` is about to create. A list for any
            // other would count nobody.
            let timeline = self.newest_timeline_history().await? + 1;
            let list = sync_name::list_on(sync_standby_names, timeline);
            self.install_sync_list(&list).await
        };
        if let Err(e) = armed.await {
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
        let Some(named_on) = self.named_on(new_leader_addr).await? else {
            // Config IS changing. Probe timeline so we know whether to rewind
            // or just restart with new conninfo.
            let check = self.check_timeline_state(new_leader_addr, lineage).await;
            let action = match check {
                // The timelines alone say nothing of divergence: a follower
                // that has not reached the leader's new one yet adopts it by
                // streaming, and one past the fork must not stream at all.
                TimelineCheck::Match(_) | TimelineCheck::Mismatch(_) => {
                    match action_to_follow(self.standing_against(new_leader_addr).await) {
                        StandbyAction::Repoint(_)
                            if self.half_a_record(new_leader_addr).await?.is_some() =>
                        {
                            StandbyAction::TurnBack
                        }
                        action => action,
                    }
                }
                TimelineCheck::Unknown | TimelineCheck::Foreign => StandbyAction::Defer,
            };
            return Ok((action, check.followed()));
        };

        // Config matches. Skip the remote timeline probe when it streams the
        // timeline it is named for: that is the leader's, or was until just now.
        let receives = self.timeline_received_from(new_leader_addr).await;
        if receives == Some(named_on) {
            // The leader's own damage would fail every copy of it.
            if matches!(self.is_damaged().await, Ok(true))
                && self.is_peer_damaged(new_leader_addr).await == Some(false)
            {
                return Ok((StandbyAction::Reprovision, Followed::Settled));
            }
            tracing::trace!(
                new_leader = %new_leader_addr,
                "Already streaming from this leader; demote is a no-op"
            );
            return Ok((StandbyAction::NoOp, Followed::Settled));
        }

        // Streaming broken with unchanged config, or another timeline. Either
        // transient (PG will retry, and is on its way over the leader's older
        // ones), or the node there was promoted again, or its history has left
        // this standby behind (e.g. after a backup restore). Ask the leader which.
        let check = self.check_timeline_state(new_leader_addr, lineage).await;
        let action = match check {
            TimelineCheck::Match(_) | TimelineCheck::Mismatch(_) => {
                let standing = self.standing_against(new_leader_addr).await;
                match action_to_go_on(standing, named_on) {
                    // Unless it is headed elsewhere, or the leader recycled
                    // what it needs.
                    StandbyAction::Defer
                        if standing == WalStanding::On(named_on) && receives.is_none() =>
                    {
                        self.classify_streaming_gap(new_leader_addr).await
                    }
                    action => action,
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
        let next = format!("'{}'::pg_lsn", format_lsn(next));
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
    ///   2. `named_on`                    — local file read.
    ///   3. `timeline_received_from`      — local SQL: does our walreceiver
    ///      stream the timeline we are named for?
    ///   4. `check_timeline_state`        — remote psql to leader,
    ///      `Unknown` on unreachable, which ends with that leader's lead.
    ///   5. `standing_against`            — a second one, for its history.
    ///
    /// Truth table, by what the last says of this node's WAL:
    ///
    /// ```text
    ///                  On                      Past       Short  Unplaced  Unknown
    /// config changes   repoint, or turned back pg_rewind  clone  defer     defer
    ///                  from half a record
    /// it is the same   PG retries, or it is    pg_rewind  clone  defer     defer
    ///                  turned back or cloned;
    ///                  repoint if the leader is
    ///                  on another timeline
    /// ```
    ///
    /// Streaming what an unchanged config is for is the steady state, and asks
    /// the leader nothing.
    async fn repoint_standby(
        &mut self,
        new_leader_addr: SocketAddr,
        terms: FollowTerms,
        deposed: &mut Deposal,
    ) -> Result<Followed> {
        self.take_wal_only_from(Some(new_leader_addr)).await?;
        let decided = self.decide_standby_action(new_leader_addr, terms.lineage);
        let Some(decided) = deposed.or(decided).await else {
            return Ok(Followed::Deferred);
        };
        let (action, followed) = decided?;
        let action = match action {
            StandbyAction::Repoint(_) if self.given_up().await?.is_some() => {
                self.catch_up(new_leader_addr).await?
            }
            action => action,
        };
        match action {
            StandbyAction::NoOp => return Ok(followed),
            StandbyAction::Defer => return Ok(Followed::Deferred),
            StandbyAction::Reprovision => {
                self.reprovision_from(new_leader_addr, terms.lineage, deposed)
                    .await?;
                return Ok(followed);
            }
            StandbyAction::TurnBack => {
                let dead = self.dead_branches(new_leader_addr).await;
                let half = self.half_a_record(new_leader_addr).await?;
                self.turn_back(new_leader_addr, dead, half).await?;
                return Ok(Followed::Deferred);
            }
            StandbyAction::Repoint(timeline) => {
                // `primary_conninfo` and `primary_slot_name` take a reload: the
                // walreceiver reconnects to the new leader with no restart.
                tracing::info!(new_leader = %new_leader_addr, timeline, "Re-pointing standby to new primary");
                self.follow_by_name(new_leader_addr, timeline).await?;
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
                self.undo_divergence(new_leader_addr, terms.lineage, deposed)
                    .await?;
            }
        }
        // Sweep slots this node may still own from a prior leadership term.
        if let Err(e) = self.drop_inactive_replica_slots().await {
            tracing::warn!(error = %e, "Could not enumerate slots to sweep after demote");
        }
        Ok(followed)
    }

    /// Follow `leader` by the name its sync list on `timeline` counts this
    /// standby by, once it is shown to be on that history and to hold what it
    /// gave up.
    async fn follow_by_name(&self, leader: SocketAddr, timeline: u32) -> Result<()> {
        // First: a primary that crashed is one no longer once it follows.
        self.ensure_standby_signal().await?;
        self.configure_standby(leader, Some(timeline)).await?;
        self.reload_config().await
    }

    /// Stream from `leader` under no sync name, to get back what this node gave
    /// up; what is to be done about it if it does not.
    async fn catch_up(&self, leader: SocketAddr) -> Result<StandbyAction> {
        self.attach_without_sync_name(leader).await?;
        if self.timeline_received_from(leader).await.is_some() {
            return Ok(StandbyAction::Defer);
        }
        Ok(self.classify_streaming_gap(leader).await)
    }

    /// Start a standby that is to follow `leader`, and have it follow at once if
    /// it can show in time that it may: until then commits may wait for this
    /// standby alone. Anything else is left to the next pass.
    ///
    /// It starts with a standby's sync list, whichever its directory came with: a
    /// clone has its leader's. A node without a leader to follow keeps its own,
    /// since one that is alone is promoted without a list.
    pub(super) async fn start_on(
        &mut self,
        leader: SocketAddr,
        lineage: LineageTerm,
        deposed: &mut Deposal,
    ) -> Result<()> {
        self.rewrite_auto_conf(counting_nobody).await?;
        self.start().await?;
        let placed = async {
            while !matches!(self.wal_end().await, Ok(Some(_))) {
                tokio::time::sleep(PLACE_POLL).await;
            }
        };
        if tokio::time::timeout(PLACE_BUDGET, placed).await.is_err() {
            return Ok(());
        }
        let decided = self.decide_standby_action(leader, lineage);
        let decided = deposed.or(decided).await.transpose()?;
        if let Some((StandbyAction::Repoint(timeline), _)) = decided {
            self.follow_by_name(leader, timeline).await?;
        }
        Ok(())
    }

    /// See to a standby that takes no session yet. It replays what it has, or
    /// waits for WAL that its pages need: a backup came without it, or a disk
    /// lost it. The cleared `leader` can send that if it has it. If it has
    /// recycled that WAL or turned off before it, this node would wait for ever,
    /// and is cloned.
    async fn await_consistency(
        &mut self,
        leader: SocketAddr,
        terms: FollowTerms,
        deposed: &mut Deposal,
    ) -> Result<Followed> {
        let lineage = terms.lineage;
        if self.wal_recycled.load(Ordering::Acquire) {
            report_wal_hole(leader);
            self.reprovision_from(leader, lineage, deposed).await?;
            return Ok(Followed::Settled);
        }
        // A crashed primary follows nobody before it has shown that it lost
        // nothing.
        let crashed = self.crashed_as_primary().await && self.on_record().await?.is_none();
        let serves = deposed.or(self.peer_lineage(leader)).await.flatten();
        if crashed || !serves_cluster_lineage(lineage, serves) {
            return Ok(Followed::Deferred);
        }
        let histories =
            async { Some((self.pages_history().await?, self.history_of(leader).await?)) };
        let Some((pages, leaders)) = deposed.or(histories).await.flatten() else {
            return Ok(Followed::Deferred);
        };
        match WalStanding::of(&pages, &leaders) {
            // `PostgreSQL` compares the two only as it starts, and only with
            // the histories that are here then. It would replay the leader's
            // WAL over pages of another history, and serve them.
            WalStanding::Past(Divergence { held, fork }) => {
                // Judged as before a rewind, by the last it can be shown to
                // have held.
                let judged = match self.lacks_wal(&pages).await {
                    Some(false) => return Ok(Followed::Deferred),
                    Some(true) => {
                        self.judge_discard(held.lsn, fork, terms.async_through)
                            .await
                    }
                    None => Err(Error::Postgres(
                        "this standby takes no session, its pages are past the leader's history, \
                         and where its WAL ends cannot be read: an operator has to decide \
                         (docs/RUNBOOK.md)"
                            .to_string(),
                    )),
                };
                if let Err(refused) = judged {
                    if self.rewrite_auto_conf(without_upstream).await? {
                        self.reload_config().await?;
                    }
                    return Err(refused);
                }
                tracing::error!(
                    %leader, ?held, ?fork,
                    "A disk lost WAL that this node's pages need, and the leader does not have it"
                );
                self.reprovision_from(leader, lineage, deposed).await?;
                Ok(Followed::Settled)
            }
            WalStanding::On(_) => {
                let dead = self.dead_after(pages.end.timeline, &leaders).await;
                if !dead.is_empty() && self.lacks_wal(&pages).await != Some(false) {
                    self.turn_back(leader, dead, None).await?;
                }
                self.attach_without_sync_name(leader).await?;
                Ok(Followed::Deferred)
            }
            WalStanding::Short
            | WalStanding::Unreplayed
            | WalStanding::Unplaced
            | WalStanding::Unknown => Ok(Followed::Deferred),
        }
    }

    /// Restart this standby without the histories of `dead` timelines, one of
    /// which it is headed for, and without the `half` of a record it would read
    /// into.
    async fn turn_back(
        &mut self,
        leader: SocketAddr,
        dead: Vec<u32>,
        half: Option<HalfARecord>,
    ) -> Result<()> {
        tracing::warn!(new_leader = %leader, ?dead, ?half, "Restarting to turn back");
        self.stop().await?;
        if let Some(half) = half {
            half.remove().await?;
        }
        for timeline in dead {
            self.forget_history_of(timeline).await?;
        }
        self.start().await
    }

    /// Have a former primary or a stopped node past the leader's history leave
    /// its own. Refused, it starts as a standby of nobody, for an operator.
    async fn leave_own_history(
        &mut self,
        new_leader_addr: SocketAddr,
        Divergence { held, fork }: Divergence,
        terms: FollowTerms,
        deposed: &mut Deposal,
    ) -> Result<()> {
        if let Err(refused) = self
            .judge_discard(held.lsn, fork, terms.async_through)
            .await
        {
            self.follow_nobody().await?;
            return Err(refused);
        }
        self.undo_divergence(new_leader_addr, terms.lineage, deposed)
            .await
    }

    /// Bring a stopped `PostgreSQL` back as a standby of `new_leader_addr`,
    /// repairing the data directory if it will not open on that leader.
    ///
    /// Startup cannot do this: a stored standby whose directory `PostgreSQL`
    /// refuses — the leader's timeline forked at, rather than after, its last
    /// checkpoint — fails identically at every boot, and the node has no
    /// leader address to repair against until Raft has started. So it leaves
    /// `PostgreSQL` down and the reconcile loop, which does know the leader,
    /// arrives here. So does a node whose rewind or clone failed with it stopped,
    /// and one that holds no database, such as one that has just joined.
    async fn restart_or_repair_standby(
        &mut self,
        new_leader_addr: SocketAddr,
        terms: FollowTerms,
        deposed: &mut Deposal,
    ) -> Result<()> {
        let lineage = terms.lineage;
        if !data_dir::holds_database(&self.config.pg_data_dir)? {
            return self
                .reprovision_from(new_leader_addr, lineage, deposed)
                .await;
        }
        let standing = async {
            let check = self.check_timeline_state(new_leader_addr, lineage).await;
            match former_primary_action(check) {
                FormerPrimaryAction::Stop => self.standing_against(new_leader_addr).await,
                _ => WalStanding::Unknown,
            }
        };
        // Started on a later pass, for whoever leads then.
        let standing = deposed.or(standing).await;
        let standing = standing.ok_or(Error::Deposed(new_leader_addr))?;
        if let WalStanding::Past(divergence) = standing {
            return self
                .leave_own_history(new_leader_addr, divergence, terms, deposed)
                .await;
        }
        // A clean stop says where a standby's replay ended and not what it had
        // received, and a crash not even that. `start` withholds the sync name
        // until the running server can say.
        match self.start_on(new_leader_addr, lineage, deposed).await {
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
        // Straight to a clone, not through `pg_rewind`, which needs a directory
        // that `PostgreSQL` opens. This one stays until the clone is whole.
        metrics::counter!("pgbattery_unopenable_standby_rebuilt").increment(1);
        tracing::error!(
            new_leader = %new_leader_addr,
            "PostgreSQL will not open on this data directory — rebuilding it from the leader"
        );
        self.reprovision_from(new_leader_addr, lineage, deposed)
            .await
    }

    /// Demote this node to standby of `new_leader_addr` (idempotent).
    ///
    /// Three cases:
    /// - Already a standby of the right leader on a matching timeline →
    ///   no-op (no file write, no PG restart).
    /// - Already a standby but config is stale or timeline diverged →
    ///   reload with the new conninfo, or replace the directory.
    /// - Currently a primary → stop where it stands and start as a standby,
    ///   which is the case above if it does not follow at once.
    ///
    /// `terms` bound how much divergent WAL may be discarded, and name the
    /// lineage a leader must serve before this node stops to follow it.
    ///
    /// A clone or a rewound copy is given up once the leader is `deposed`, and
    /// what this node holds is as it was.
    ///
    /// # Errors
    /// Returns an error if the recovery-state probe fails, or the node cannot
    /// be reconfigured and restarted to follow `new_leader_addr`.
    pub async fn demote(
        &mut self,
        new_leader_addr: SocketAddr,
        terms: FollowTerms,
        mut deposed: Deposal,
    ) -> Result<Followed> {
        match self.follow(new_leader_addr, terms, &mut deposed).await {
            Err(Error::Deposed(leader)) => {
                metrics::counter!("pgbattery_clone_given_up").increment(1);
                tracing::info!(%leader, "Gave up a clone: that one leads no longer");
                Ok(Followed::Deferred)
            }
            followed => followed,
        }
    }

    async fn follow(
        &mut self,
        new_leader_addr: SocketAddr,
        terms: FollowTerms,
        deposed: &mut Deposal,
    ) -> Result<Followed> {
        if self.postmaster_state()? == PostmasterState::NotRunning {
            self.complete_replacement().await?;
            self.restart_or_repair_standby(new_leader_addr, terms, deposed)
                .await?;
            return Ok(Followed::Settled);
        }
        let in_recovery = match self.is_in_recovery().await {
            Ok(in_recovery) => in_recovery,
            Err(_)
                if self.on_record().await?.is_some() || self.has_yet_to_be_consistent().await =>
            {
                return self
                    .await_consistency(new_leader_addr, terms, deposed)
                    .await;
            }
            Err(e) => {
                return Err(Error::Postgres(format!(
                    "Failed to probe recovery state before demotion: {e}"
                )));
            }
        };
        if in_recovery {
            self.repoint_standby(new_leader_addr, terms, deposed).await
        } else {
            self.demote_primary(new_leader_addr, terms, deposed).await
        }
    }

    /// Demote's other half: this node was the primary, and is fenced.
    async fn demote_primary(
        &mut self,
        new_leader_addr: SocketAddr,
        terms: FollowTerms,
        deposed: &mut Deposal,
    ) -> Result<Followed> {
        tracing::info!(
            new_leader = %new_leader_addr,
            "Demoting to replica"
        );

        // Reach the leader before stopping for it — see `former_primary_action`.
        let check = self.check_timeline_state(new_leader_addr, terms.lineage);
        let Some(check) = deposed.or(check).await else {
            return Ok(Followed::Deferred);
        };
        if former_primary_action(check) == FormerPrimaryAction::Defer {
            metrics::counter!("pgbattery_demote_deferred_unreachable_leader").increment(1);
            tracing::warn!(
                new_leader = %new_leader_addr,
                "New leader's timeline could not be probed - deferring demote rather than \
                 stopping PostgreSQL for a node that may not be able to serve"
            );
            return Ok(Followed::Deferred);
        }
        let standing = self.standing_against(new_leader_addr);
        let Some(standing) = deposed.or(standing).await else {
            return Ok(Followed::Deferred);
        };
        match action_to_step_down(standing) {
            FormerPrimaryAction::Defer => return Ok(Followed::Deferred),
            FormerPrimaryAction::Rewind(divergence) => {
                self.leave_own_history(new_leader_addr, divergence, terms, deposed)
                    .await?;
                return Ok(check.followed());
            }
            FormerPrimaryAction::Stop => {}
        }

        // It comes back as a primary that crashed does, a standby of nobody,
        // and follows from where it stands if its WAL is on the leader's
        // history. The checkpoint of a shutdown would be past that, and cost it
        // a clone.
        self.stop_where_it_stands().await?;
        self.restart_or_repair_standby(new_leader_addr, terms, deposed)
            .await?;

        // Verify we're actually in recovery mode now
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
    pub(super) async fn peer_lineage(&self, addr: SocketAddr) -> Option<u64> {
        self.query_peer(addr, "SELECT system_identifier FROM pg_control_system();")
            .await?
            .parse()
            .ok()
    }

    /// One query against a peer's server, its trimmed output; `None` on an
    /// unreachable peer, a failed query, or [`PEER_ANSWERS_WITHIN`] running out.
    /// On a follower's pass a [`Deposal`] ends it sooner.
    pub(super) async fn query_peer(&self, addr: SocketAddr, sql: &str) -> Option<String> {
        self.query_peer_within(addr, sql, PEER_ANSWERS_WITHIN).await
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
            "host={} port={} user={} dbname=postgres connect_timeout={}",
            addr.ip(),
            addr.port(),
            self.config.pg_user,
            PEER_ANSWERS_WITHIN.as_secs()
        );
        let mut psql = Command::new(&psql);
        psql.args(["-w", "-tAXq", "-c", sql]).arg(&conninfo);
        let answer = program::output(&mut psql);
        let output = tokio::time::timeout(budget, answer).await.ok()?.ok()?;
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
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::path::PathBuf;

    use pgbattery_core::{PgAuthMode, WalEnd, WalLevel};

    use super::super::config_files::{follows_another, with_writes_fenced, without_upstream};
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
        let programs = [
            ("pg_basebackup", CLONE),
            (
                "psql",
                "case \"$*\" in\n\
                 *pg_tablespace_size*) echo '1663|1000|' ;;\n\
                 *) echo '00000001|0/3000060' ;;\n\
                 esac",
            ),
            (
                "pg_controldata",
                "echo 'Database cluster state: in production'\n\
                 echo \"Latest checkpoint's REDO location: 0/3000088\"\n\
                 echo \"Latest checkpoint's TimeLineID: 1\"\n\
                 echo 'WAL block size: 8192'\n\
                 echo 'Bytes per WAL segment: 16777216'",
            ),
        ];
        let mut supervisor = supervisor_running(dir.path(), &programs);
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
        let ended = tokio::select! {
            ended = supervisor.demote(leader, terms, Deposal::never()) => Some(ended),
            () = copying => None,
        };
        assert!(ended.is_none(), "the copy ended: {ended:?}");
        let started = supervisor.start().await;
        assert!(
            matches!(started, Err(Error::PostgresRefusedToOpen(_))),
            "{started:?}"
        );

        std::fs::write(dir.path().join("whole"), "").unwrap();
        // There is no server here to start on it.
        let clone = supervisor.demote(leader, terms, Deposal::never());
        clone.await.unwrap_err();
        for file in ["PG_VERSION", "global/pg_control", "standby.signal"] {
            assert!(data.join(file).exists(), "{file} is missing");
        }
        assert!(!supervisor.crashed_as_primary().await);
    }

    /// On a backup it takes no session before it has all the WAL that needs. It
    /// is left to get there for as long as the leader has the rest.
    #[tokio::test]
    async fn a_restored_node_is_cloned_once_the_leader_recycled_what_it_needs() {
        let dir = tempfile::tempdir().unwrap();
        let mut supervisor = supervisor_running(
            dir.path(),
            &[
                (
                    "pg_ctl",
                    "[ \"$1\" != stop ] || kill \"$(cat \"$(dirname \"$0\")/pid\")\"",
                ),
                (
                    "psql",
                    "case \"$*\" in\n\
                     *history*) echo '00000001|0/3000060' ;;\n\
                     *pg_tablespace_size*) echo '1663|1000|' ;;\n\
                     *) echo 7000 ;;\n\
                     esac",
                ),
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
        let leader = SocketAddr::from(([127, 0, 0, 1], 3));
        let (timeline, lsn) = (1, 0x0300_0060);
        let end = WalEnd { timeline, lsn };
        supervisor.give_up(end).await.unwrap();
        let terms = FollowTerms {
            async_through: 0,
            lineage: LineageTerm::Unenforced,
        };
        let clones = || std::fs::read_to_string(dir.path().join("clones")).unwrap_or_default();

        let waits = supervisor.demote(leader, terms, Deposal::never());
        let followed = waits.await.unwrap();
        assert_eq!((followed, clones()), (Followed::Deferred, String::new()));
        assert!(supervisor.is_alive().unwrap());

        supervisor.wal_recycled.store(true, Ordering::Release);
        let clone = supervisor.demote(leader, terms, Deposal::never());
        clone.await.unwrap_err();
        assert!(clones().contains("port=3 "), "{}", clones());
        // It failed, so what was there is as it was, and so is the record.
        let on_record = supervisor.on_record().await.unwrap();
        assert_eq!(on_record.map(|record| record.end), Some(end));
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
        assert_eq!(
            action_to_follow(WalStanding::On(3)),
            StandbyAction::Repoint(3)
        );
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
            action_to_follow(WalStanding::Unreplayed),
            StandbyAction::TurnBack
        );
        assert_eq!(
            action_to_follow(WalStanding::Short),
            StandbyAction::Reprovision
        );
        assert_eq!(
            action_to_follow(WalStanding::Unplaced),
            StandbyAction::Defer
        );
        assert_eq!(action_to_follow(WalStanding::Unknown), StandbyAction::Defer);
    }

    /// The node at the leader's address was promoted again: a standby on its
    /// history gets the name for that timeline, and `PostgreSQL` would keep the
    /// old one.
    #[test]
    fn a_standby_named_for_another_timeline_is_named_again() {
        let on = WalStanding::On(5);
        assert_eq!(action_to_go_on(on, 5), StandbyAction::Defer);
        assert_eq!(action_to_go_on(on, 4), StandbyAction::Repoint(5));
    }

    /// A standby has the name that a sync list matches only once it was placed
    /// on the leader's history, and for that timeline.
    #[tokio::test]
    async fn a_standby_is_named_for_the_timeline_it_was_placed_on() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = supervisor_running(dir.path(), &[]);
        let leader: SocketAddr = "172.28.0.12:5434".parse().unwrap();
        let another = "172.28.0.1:5434".parse().unwrap();
        let conf = dir.path().join("data/postgresql.auto.conf");
        std::fs::write(&conf, "").unwrap();
        for (placed_on, name) in [
            (None, "pgbattery_unplaced_1"),
            (Some(4), "pgbattery_node_1_on_4"),
            (Some(5), "pgbattery_node_1_on_5"),
            (None, "pgbattery_unplaced_1"),
        ] {
            supervisor
                .configure_standby(leader, placed_on)
                .await
                .unwrap();
            let written = std::fs::read_to_string(&conf).unwrap();
            assert!(
                written.contains(&format!(
                    "'host=172.28.0.12 port=5434 user=postgres application_name={name}'"
                )),
                "{written}"
            );
            assert_eq!(supervisor.named_on(leader).await.unwrap(), placed_on);
            assert_eq!(supervisor.named_on(another).await.unwrap(), None);
        }
    }

    /// A standby attached without its sync name follows its leader as much as
    /// one with it: read as another's, it would be detached on every pass.
    #[test]
    fn a_standby_follows_another_by_address_and_not_by_name() {
        let leader: SocketAddr = "172.28.0.12:5434".parse().unwrap();
        for placed_on in [None, Some(4)] {
            let attached = Supervisor::compute_standby_auto_conf("", leader, placed_on, &config());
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
        let on = Some(4);
        let standby = Supervisor::compute_standby_auto_conf(primary_before, leader, on, &config);
        let started = with_writes_fenced(&standby);
        assert_eq!(
            Supervisor::compute_standby_auto_conf(&started, leader, on, &config),
            started,
            "the standby config must be a fixed point after the start fence"
        );
        assert_eq!(with_writes_fenced(&started), started);
        assert!(started.contains("default_transaction_read_only = 'on'"));
        assert!(started.contains("primary_slot_name = "));
        let nobody = format!("synchronous_standby_names = '{}'", super::super::NO_STANDBY);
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
    fn a_former_primary_stops_for_a_reachable_leader() {
        let on = |local, leader| Timelines { local, leader };
        for (check, compared) in [
            (TimelineCheck::Match(on(2, 2)), on(2, 2)),
            (TimelineCheck::Mismatch(on(1, 2)), on(1, 2)),
        ] {
            assert_eq!(
                former_primary_action(check),
                FormerPrimaryAction::Stop,
                "{check:?}"
            );
            assert_eq!(check.followed(), Followed::Moved(compared));
        }
        assert_eq!(TimelineCheck::Unknown.followed(), Followed::Deferred);
    }
}
