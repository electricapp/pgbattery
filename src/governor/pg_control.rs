//! The `PostgreSQL` seam.
//!
//! The node reconciler and the lease fence are the split-brain-prevention
//! core, and every path through them reaches a live `PostgreSQL`. Generic
//! over this trait, a model implementation can drive them through
//! interleavings a Docker cluster cannot be made to produce on demand — a
//! promotion racing a demotion, a `verify_promotion_safe` that fails on the
//! third call, a node whose `is_in_recovery` disagrees with what we just told
//! it.
//!
//! Deliberately *not* the whole `Supervisor` API. Only the operations the
//! orchestration layer calls belong here; process management, backups, and
//! `pg_rewind` internals stay concrete, because widening this trait to cover
//! them would make the model an obligation to reimplement `PostgreSQL` rather
//! than a way to script it.
//!
//! Generic rather than `dyn`: these are `async fn`s, and `dyn` dispatch over
//! them would need boxing or an `async-trait` dependency. The call sites are a
//! handful of private functions, so monomorphising costs nothing and keeps the
//! real path byte-identical to what it was before the seam existed.

use std::net::SocketAddr;
use std::time::Duration;

use futures_util::future::BoxFuture;
use pgbattery_core::{NodeId, Result, WalEnd};

use crate::supervisor::{CommitsWait, Deposal, Followed, PgWriteState, SettledWal, TimelineInfo};

/// The `PostgreSQL` operations the orchestration layer performs.
///
/// Every method is a *probe or a command across a process boundary*, never
/// introspection of our own state — the distinction `docs/STATE_MACHINE.md`
/// draws in its discipline section. Implementations may be slow; callers hold
/// the supervisor lock across them and the surrounding code documents why that
/// is bounded.
pub trait PgControl: Send + Sync {
    /// Whether this node currently owns a postmaster. False when it has not
    /// started one, stopped one, or reaped one that exited — in every case
    /// there is no server to probe or set a GUC on.
    fn has_postmaster(&self) -> bool;

    /// The postmaster this node owns: running, never started, or exited.
    ///
    /// # Errors
    /// The process status could not be read.
    fn postmaster_state(&mut self) -> Result<crate::supervisor::PostmasterState>;

    /// Start `PostgreSQL` on the existing data directory, fenced.
    fn start(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// `pg_is_in_recovery()`. True for a standby.
    fn is_in_recovery(&self) -> impl Future<Output = Result<bool>> + Send;

    /// Whether a standby runs here that says it takes no session yet.
    fn has_yet_to_be_consistent(&self) -> impl Future<Output = bool> + Send;

    /// Timeline and LSN checks that must hold before this node may promote.
    fn verify_promotion_safe(&self) -> impl Future<Output = Result<TimelineInfo>> + Send;

    /// Promote this node to primary. Idempotent: a no-op if already primary.
    ///
    /// `sync_standby_names` is the value to install as the new primary's
    /// `synchronous_standby_names`, computed by the caller from the current
    /// voter set. Promotion installs it as part of becoming primary so the
    /// node is never writable under a sync configuration it did not choose:
    /// the inherited value names the previous term's peers, and clearing it
    /// to empty would make the node acknowledge commits no standby holds.
    fn promote(&mut self, sync_standby_names: &str) -> impl Future<Output = Result<()>> + Send;

    /// The newest timeline a history file in this data directory names.
    fn newest_timeline_history(&self) -> impl Future<Output = Result<u32>> + Send;

    /// Make the next promotion create `claimed`, the timeline the cluster
    /// committed for it.
    fn prepare_promotion_onto(&self, claimed: u32) -> impl Future<Output = Result<()>> + Send;

    /// Put this primary back into recovery with no upstream, so its next
    /// promotion opens a claimed timeline.
    fn restart_in_recovery(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// Reconfigure as a standby of `leader_addr` on the committed `terms`:
    /// rewind no further than their budget, and stop for nothing that does
    /// not serve their lineage. A clone of it that is not whole once it is
    /// `deposed` is given up.
    fn demote(
        &mut self,
        leader_addr: SocketAddr,
        terms: crate::supervisor::FollowTerms,
        deposed: Deposal,
    ) -> impl Future<Output = Result<Followed>> + Send;

    /// Take WAL from no primary but the one at `leader`, now or after a
    /// restart.
    fn take_wal_only_from(&mut self, leader: SocketAddr)
    -> impl Future<Output = Result<()>> + Send;

    /// Where this node's WAL ends once it takes none but from `leader`.
    fn settled_wal(&self, leader: SocketAddr) -> impl Future<Output = Result<SettledWal>> + Send;

    /// How far the WAL went that this node gave up with its data directory and
    /// does not hold again. It confirms no commit meanwhile.
    fn given_up(&self) -> impl Future<Output = Result<Option<WalEnd>>> + Send;

    /// Where the running server's WAL ends; `None` while it holds more than it
    /// can place, or less than it gave up.
    fn wal_end(&self) -> impl Future<Output = Result<Option<WalEnd>>> + Send;

    /// Flip `default_transaction_read_only`. Sessions are the lease fence's to
    /// end.
    fn set_readonly(&self, readonly: bool) -> impl Future<Output = Result<()>> + Send;

    /// The LSN this node reports to the cluster — what it holds on disk.
    fn get_reportable_lsn(&self) -> impl Future<Output = Result<String>> + Send;

    /// This data directory's lineage (database system identifier).
    fn system_identifier(&self) -> impl Future<Output = Result<Option<u64>>> + Send;

    /// `(in_recovery, read_only)` in one round trip, for the lease tick.
    fn probe_role_and_readonly(&self) -> impl Future<Output = Result<PgWriteState>> + Send;

    /// Where this primary's flushed WAL ends, once no client session is in the
    /// middle of a commit.
    fn released_wal_end(&self) -> impl Future<Output = Result<Option<u64>>> + Send;

    /// How many `sync` standbys have flushed this primary's WAL up to `end`.
    fn sync_standbys_holding(&self, end: u64) -> impl Future<Output = Result<usize>> + Send;

    /// Whether a page of this server's fails its checksum, as far as is known.
    fn is_damaged(&self) -> impl Future<Output = Result<bool>> + Send;

    /// The same of the server at `peer`; `None` if it did not say.
    fn is_peer_damaged(&self, peer: SocketAddr) -> impl Future<Output = Option<bool>> + Send;

    /// `pg_stat_replication`, one row per connected standby.
    ///
    /// Feeds the healthy-voter count and therefore the async-fallback decision,
    /// which is what makes the published RPO zero or non-zero.
    fn get_replication_stats(
        &self,
    ) -> impl Future<Output = Result<Vec<crate::supervisor::ReplicationStat>>> + Send;

    /// Set `synchronous_standby_names` and reload. Commits heed the change
    /// some time later.
    fn set_sync_standby_names(&self, names: &str) -> impl Future<Output = Result<()>> + Send;

    /// Set a list that is not empty and show that commits wait for it, unless
    /// `shown` still says so; `None` while that cannot be shown.
    fn commits_wait_for(
        &self,
        names: &str,
        shown: Option<CommitsWait>,
    ) -> impl Future<Output = Result<Option<CommitsWait>>> + Send;

    fn create_replication_slot(&self, node_id: NodeId) -> impl Future<Output = Result<()>> + Send;

    fn drop_replication_slot(&self, node_id: NodeId) -> impl Future<Output = Result<()>> + Send;

    fn list_physical_replication_slots(
        &self,
    ) -> impl Future<Output = Result<std::collections::HashSet<String>>> + Send;

    /// Bring the DDL freeze and the client-write fence in line with `wanted`.
    fn level_client_fence(
        &self,
        wanted: &crate::governor::reconciler::WantedClientFence,
        cluster_id: &str,
    ) -> impl Future<Output = anyhow::Result<()>> + Send;

    /// Whether the server takes a fresh connection and answers within
    /// `budget`. Runs after the lock this was called under is released.
    fn answers(&self, budget: Duration) -> impl Future<Output = bool> + Send + 'static;

    fn server_version_num(&self) -> impl Future<Output = Result<u32>> + Send;

    fn stop(&mut self) -> impl Future<Output = Result<()>> + Send;
}

/// The write path the lease loop fences, on a session of its own.
///
/// Separate from [`PgControl`] because the fence must never wait on the
/// supervisor lock, and it only closes: opening writes belongs to the lock
/// holder, so nothing opens them in the middle of an operation.
pub trait PgFence: Send + Sync {
    /// Role, read-only default and sync delivery in one round trip.
    /// `PostgresNotReady` means nothing is serving writes on the port.
    fn probe(&self) -> impl Future<Output = Result<PgWriteState>> + Send;

    /// Force the read-only default on a primary and verify it took effect.
    fn close(&self) -> impl Future<Output = Result<()>> + Send;

    /// Sever every client backend; pgbattery's own sessions are spared.
    fn terminate_client_backends(&self) -> impl Future<Output = Result<String>> + Send;

    /// Kill the server if one runs, and let nobody start another. Waits for
    /// nothing: neither the server nor the supervisor's lock. Whether there was
    /// one.
    fn end_server_for_good(&self) -> bool;
}

impl PgFence for crate::supervisor::FenceSession {
    async fn probe(&self) -> Result<PgWriteState> {
        Self::probe(self).await
    }

    async fn close(&self) -> Result<()> {
        Self::close(self).await
    }

    async fn terminate_client_backends(&self) -> Result<String> {
        Self::terminate_client_backends(self).await
    }

    fn end_server_for_good(&self) -> bool {
        Self::end_server_for_good(self)
    }
}

/// What a hand-over reads of this node's own `PostgreSQL`, on a session of its
/// own: it must not wait on the supervisor lock a demote holds for minutes.
///
/// Boxed futures, unlike its neighbours: the management API holds it, and a
/// type parameter would reach every handler.
pub trait DrainSession: std::fmt::Debug + Send + Sync {
    /// Role, read-only default and sync delivery in one round trip.
    fn write_state(&self) -> BoxFuture<'_, Result<PgWriteState>>;

    /// How many bytes of this primary's WAL `node`'s standby has yet to flush,
    /// or `None` if it streams none.
    fn standby_trails(&self, node: NodeId) -> BoxFuture<'_, Result<Option<u64>>>;
}

impl DrainSession for crate::supervisor::FenceSession {
    fn write_state(&self) -> BoxFuture<'_, Result<PgWriteState>> {
        Box::pin(Self::probe(self))
    }

    fn standby_trails(&self, node: NodeId) -> BoxFuture<'_, Result<Option<u64>>> {
        Box::pin(Self::standby_trails(self, node))
    }
}

/// In tests the fence talks to the same modelled server as the supervisor,
/// one call at a time, as an independent session would.
#[cfg(test)]
impl PgFence for std::sync::Arc<tokio::sync::Mutex<ModelPg>> {
    async fn probe(&self) -> Result<PgWriteState> {
        self.lock().await.probe_role_and_readonly().await
    }

    async fn close(&self) -> Result<()> {
        self.lock().await.set_readonly(true).await
    }

    async fn terminate_client_backends(&self) -> Result<String> {
        self.lock().await.note("terminate_client_backends");
        Ok("0".to_string())
    }

    fn end_server_for_good(&self) -> bool {
        self.try_lock()
            .is_ok_and(|mut pg| std::mem::take(&mut pg.has_postmaster))
    }
}

impl PgControl for crate::supervisor::Supervisor {
    fn has_postmaster(&self) -> bool {
        Self::has_postmaster(self)
    }

    fn postmaster_state(&mut self) -> Result<crate::supervisor::PostmasterState> {
        Self::postmaster_state(self)
    }

    async fn start(&mut self) -> Result<()> {
        Self::start(self).await
    }

    async fn is_in_recovery(&self) -> Result<bool> {
        Self::is_in_recovery(self).await
    }

    async fn has_yet_to_be_consistent(&self) -> bool {
        Self::has_yet_to_be_consistent(self).await
    }

    async fn verify_promotion_safe(&self) -> Result<TimelineInfo> {
        Self::verify_promotion_safe(self).await
    }

    async fn promote(&mut self, sync_standby_names: &str) -> Result<()> {
        Self::promote(self, sync_standby_names).await
    }

    async fn newest_timeline_history(&self) -> Result<u32> {
        Self::newest_timeline_history(self).await
    }

    async fn prepare_promotion_onto(&self, claimed: u32) -> Result<()> {
        Self::prepare_promotion_onto(self, claimed).await
    }

    async fn restart_in_recovery(&mut self) -> Result<()> {
        Self::restart_in_recovery(self).await
    }

    async fn demote(
        &mut self,
        leader_addr: SocketAddr,
        terms: crate::supervisor::FollowTerms,
        deposed: Deposal,
    ) -> Result<Followed> {
        Self::demote(self, leader_addr, terms, deposed).await
    }

    async fn take_wal_only_from(&mut self, leader: SocketAddr) -> Result<()> {
        Self::take_wal_only_from(self, Some(leader)).await
    }

    async fn settled_wal(&self, leader: SocketAddr) -> Result<SettledWal> {
        Self::settled_wal(self, leader).await
    }

    async fn given_up(&self) -> Result<Option<WalEnd>> {
        Self::given_up(self).await
    }

    async fn wal_end(&self) -> Result<Option<WalEnd>> {
        Self::wal_end(self).await
    }

    async fn set_readonly(&self, readonly: bool) -> Result<()> {
        Self::set_readonly(self, readonly).await
    }

    async fn get_reportable_lsn(&self) -> Result<String> {
        Self::get_reportable_lsn(self).await
    }

    async fn system_identifier(&self) -> Result<Option<u64>> {
        crate::supervisor::read_system_identifier(self.bin_dir(), self.data_dir()).await
    }

    async fn probe_role_and_readonly(&self) -> Result<PgWriteState> {
        Self::probe_role_and_readonly(self).await
    }

    async fn released_wal_end(&self) -> Result<Option<u64>> {
        Self::released_wal_end(self).await
    }

    async fn sync_standbys_holding(&self, end: u64) -> Result<usize> {
        Self::sync_standbys_holding(self, end).await
    }

    async fn is_damaged(&self) -> Result<bool> {
        Self::is_damaged(self).await
    }

    async fn is_peer_damaged(&self, peer: SocketAddr) -> Option<bool> {
        Self::is_peer_damaged(self, peer).await
    }

    async fn get_replication_stats(&self) -> Result<Vec<crate::supervisor::ReplicationStat>> {
        Self::get_replication_stats(self).await
    }

    async fn set_sync_standby_names(&self, names: &str) -> Result<()> {
        Self::set_sync_standby_names(self, names).await
    }

    async fn commits_wait_for(
        &self,
        names: &str,
        shown: Option<CommitsWait>,
    ) -> Result<Option<CommitsWait>> {
        Self::commits_wait_for(self, names, shown).await
    }

    async fn create_replication_slot(&self, node_id: NodeId) -> Result<()> {
        Self::create_replication_slot(self, node_id).await
    }

    async fn drop_replication_slot(&self, node_id: NodeId) -> Result<()> {
        Self::drop_replication_slot(self, node_id).await
    }

    async fn list_physical_replication_slots(&self) -> Result<std::collections::HashSet<String>> {
        Self::list_physical_replication_slots(self).await
    }

    async fn level_client_fence(
        &self,
        wanted: &crate::governor::reconciler::WantedClientFence,
        cluster_id: &str,
    ) -> anyhow::Result<()> {
        crate::governor::reconciler::level_client_fence(self, wanted, cluster_id).await
    }

    fn answers(&self, budget: Duration) -> impl Future<Output = bool> + Send + 'static {
        let probe = self.liveness_probe();
        async move { probe.answers(budget).await }
    }

    async fn server_version_num(&self) -> Result<u32> {
        Self::server_version_num(self).await
    }

    async fn stop(&mut self) -> Result<()> {
        Self::stop(self).await
    }
}

/// A scriptable `PostgreSQL` for tests.
///
/// Records the calls it received and answers from values the test set, so an
/// orchestration path can be driven through states a live cluster reaches only
/// by luck: a promotion that fails its safety check, a node reporting itself
/// primary while we believe it a standby, a demote that errors.
///
/// **Self-consistent by construction.** Every command that changes `PostgreSQL`
/// state changes this model's state, and every probe answers from it. A model
/// that recorded `set_readonly(true)` but kept reporting itself writable would
/// make a convergence test — the fencing loop re-running until the node stops
/// accepting writes — either impossible to write or passing for the wrong
/// reason. That is the failure mode this whole seam exists to remove, so the
/// model must not reintroduce it. The commands that mutate take `&self`, like
/// their real counterparts, so the mutable fields sit behind a `Mutex`.
///
/// Compiled only for tests. It was briefly unconditional on the grounds that
/// "future simulation harnesses" would need it, but a test double in the
/// shipping binary earns its place when something ships it, not before.
/// The lineage every model data directory reports.
#[cfg(test)]
pub const MODEL_LINEAGE: u64 = 7_000;

/// Where the WAL of a model server on the first timeline ends.
#[cfg(test)]
pub const MODEL_WAL_END: WalEnd = WalEnd {
    timeline: 1,
    lsn: 0x0100_0000,
};

#[cfg(test)]
#[derive(Debug)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent knobs a test sets, not a state machine"
)]
pub struct ModelPg {
    pub in_recovery: bool,
    /// Whether this node owns a postmaster. False models the node that left
    /// `PostgreSQL` down for a repair — the one case where fail-closed
    /// "assume writable" is a false premise rather than caution.
    pub has_postmaster: bool,
    /// Which operation, if any, this model refuses. One field rather than a
    /// bool per operation: the interesting scenarios fail exactly one step, and
    /// a set of independent bools invites states that cannot occur.
    pub fails: Option<ModelOp>,
    /// What `pg_stat_replication` reports. The async-fallback gate counts
    /// healthy standbys from this, so a test scripts RPO scenarios here.
    pub replication_stats: Vec<crate::supervisor::ReplicationStat>,
    /// Whether `synchronous_standby_names` is empty, as the write-state probe
    /// sees it. Defaults to true so a test that says nothing about replication
    /// gets the "no acknowledgement required" case rather than a primary
    /// wedged read-only for want of a standby it never configured.
    pub sync_list_empty: bool,
    /// Standbys `PostgreSQL` reports as `sync_state = 'sync'`.
    pub sync_standbys: usize,
    /// Where this server's WAL ends, and how much of it its standbys have.
    pub wal_end: u64,
    pub standbys_flushed: u64,
    /// This node's lease, if it lapses and returns while the standbys are
    /// asked what they hold.
    pub lapses: Option<super::SharedLeaseState>,
    /// Whether the checkpointer reads a sync list as soon as it is installed.
    pub checkpointer_reads: bool,
    /// Whether the postmaster this node owned has exited.
    pub exited: bool,
    /// The leader has no primary to follow yet.
    pub leader_not_ready: bool,
    /// What it has on record as given up.
    pub given_up: Option<WalEnd>,
    /// It is between two databases, with nothing on record.
    pub no_database: bool,
    /// The servers that have a damaged page, this one by the unspecified address.
    pub damaged: Vec<SocketAddr>,
    // Behind a `Mutex` because the commands that change them take `&self`,
    // like their real counterparts. `pub(crate)` only so `..Default::default()`
    // works at the call sites; construct them through the builders below.
    pub(crate) readonly: std::sync::Mutex<bool>,
    /// The last `synchronous_standby_names` written; once set, the probe
    /// reports its emptiness rather than `sync_list_empty`.
    pub(crate) sync_names: std::sync::Mutex<Option<String>>,
    pub(crate) slots: std::sync::Mutex<std::collections::HashSet<String>>,
    pub(crate) calls: std::sync::Mutex<Vec<String>>,
    /// The timeline the server is on, and the newest history file its data
    /// directory holds: a promotion lands one past the latter, as in
    /// `PostgreSQL`.
    pub(crate) timeline: std::sync::Mutex<u32>,
    pub(crate) newest_history: std::sync::Mutex<u32>,
}

/// Hand-written rather than derived for one field: `sync_list_empty` must
/// default to `true`. `bool`'s derived default would say "a sync list is
/// configured" with zero standbys holding it, which is the one state that
/// keeps a primary fenced — so every test that said nothing about replication
/// would silently stop exercising write recovery.
#[cfg(test)]
impl Default for ModelPg {
    fn default() -> Self {
        Self {
            in_recovery: false,
            has_postmaster: true,
            fails: None,
            replication_stats: Vec::new(),
            sync_list_empty: true,
            sync_standbys: 0,
            wal_end: 0,
            standbys_flushed: 0,
            lapses: None,
            checkpointer_reads: true,
            exited: false,
            leader_not_ready: false,
            given_up: None,
            no_database: false,
            damaged: Vec::new(),
            readonly: std::sync::Mutex::new(false),
            sync_names: std::sync::Mutex::new(None),
            slots: std::sync::Mutex::new(std::collections::HashSet::new()),
            calls: std::sync::Mutex::new(Vec::new()),
            timeline: std::sync::Mutex::new(1),
            newest_history: std::sync::Mutex::new(1),
        }
    }
}

/// The operation a `ModelPg` can be told to fail.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelOp {
    Start,
    Promote,
    VerifyPromotionSafe,
    Demote,
    SetReadonly,
    SetSyncNames,
    /// The probe itself refusing, which is what a standby that has not reached
    /// a consistent recovery state does to every connection.
    IsInRecovery,
}

#[cfg(test)]
impl ModelPg {
    fn note(&self, what: &str) {
        if let Ok(mut calls) = self.calls.lock() {
            calls.push(what.to_string());
        }
    }

    /// Calls received, in order.
    #[must_use]
    pub fn calls(&self) -> Vec<String> {
        self.calls.lock().map_or_default(|c| c.clone())
    }

    /// Start read-only, as a node that has already been fenced.
    #[must_use]
    pub fn starting_readonly(mut self) -> Self {
        self.readonly = std::sync::Mutex::new(true);
        self
    }

    /// Start with these replication slots already present.
    #[must_use]
    pub fn with_slots<I: IntoIterator<Item = String>>(mut self, slots: I) -> Self {
        self.slots = std::sync::Mutex::new(slots.into_iter().collect());
        self
    }

    /// Whether this node currently refuses writes — the property the fencing
    /// loop exists to establish.
    #[must_use]
    pub fn is_readonly(&self) -> bool {
        self.readonly.lock().is_ok_and(|r| *r)
    }

    /// Slots as the model currently holds them, after every create and drop.
    #[must_use]
    pub fn current_slots(&self) -> std::collections::HashSet<String> {
        self.slots.lock().map_or_default(|s| s.clone())
    }

    /// Start on `timeline`, with its history file the newest here.
    #[must_use]
    pub fn on_timeline(self, timeline: u32) -> Self {
        *self
            .timeline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = timeline;
        *self
            .newest_history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = timeline;
        self
    }

    fn refuses_a_session(&self) -> Result<()> {
        if self.fails == Some(ModelOp::IsInRecovery) {
            return Err(pgbattery_core::Error::Postgres(
                "model: the database system is not yet accepting connections".to_string(),
            ));
        }
        Ok(())
    }

    /// The timeline the server is on now.
    #[must_use]
    pub fn current_timeline(&self) -> u32 {
        *self
            .timeline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
#[allow(
    clippy::unused_async_trait_impl,
    reason = "the model defers its side effects to the await, as the real Supervisor does"
)]
impl PgControl for ModelPg {
    fn has_postmaster(&self) -> bool {
        self.has_postmaster
    }

    fn postmaster_state(&mut self) -> Result<crate::supervisor::PostmasterState> {
        use crate::supervisor::PostmasterState;
        Ok(if self.exited {
            PostmasterState::Exited { code: Some(1) }
        } else if self.has_postmaster {
            PostmasterState::Running
        } else {
            PostmasterState::NotRunning
        })
    }

    async fn level_client_fence(
        &self,
        wanted: &crate::governor::reconciler::WantedClientFence,
        _cluster_id: &str,
    ) -> anyhow::Result<()> {
        self.note(&format!("level_client_fence(fenced={})", wanted.fenced));
        Ok(())
    }

    async fn start(&mut self) -> Result<()> {
        self.note("start");
        if self.fails == Some(ModelOp::Start) {
            return Err(pgbattery_core::Error::Postgres(
                "model: no space left on device".to_string(),
            ));
        }
        self.has_postmaster = true;
        if let Ok(mut readonly) = self.readonly.lock() {
            *readonly = true;
        }
        Ok(())
    }

    async fn is_in_recovery(&self) -> Result<bool> {
        self.note("is_in_recovery");
        self.refuses_a_session()?;
        Ok(self.in_recovery)
    }

    async fn has_yet_to_be_consistent(&self) -> bool {
        self.in_recovery && self.fails == Some(ModelOp::IsInRecovery)
    }

    async fn verify_promotion_safe(&self) -> Result<TimelineInfo> {
        self.note("verify_promotion_safe");
        if self.fails == Some(ModelOp::VerifyPromotionSafe) {
            return Err(pgbattery_core::Error::Postgres(
                "model: promotion unsafe".to_string(),
            ));
        }
        Ok(TimelineInfo {
            timeline_id: 1,
            redo_lsn: "0/1000000".to_string(),
            checkpoint_lsn: "0/1000000".to_string(),
        })
    }

    async fn promote(&mut self, sync_standby_names: &str) -> Result<()> {
        self.note(&format!("promote({sync_standby_names})"));
        if self.fails == Some(ModelOp::Promote) {
            return Err(pgbattery_core::Error::Postgres(
                "model: promote failed".to_string(),
            ));
        }
        if self.in_recovery {
            let mut newest = self
                .newest_history
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *newest += 1;
            *self
                .timeline
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = *newest;
        }
        self.in_recovery = false;
        Ok(())
    }

    async fn newest_timeline_history(&self) -> Result<u32> {
        self.note("newest_timeline_history");
        Ok(*self
            .newest_history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    async fn prepare_promotion_onto(&self, claimed: u32) -> Result<()> {
        self.note(&format!("prepare_promotion_onto({claimed})"));
        let mut newest = self
            .newest_history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *newest = (*newest).max(claimed.saturating_sub(1));
        drop(newest);
        Ok(())
    }

    async fn restart_in_recovery(&mut self) -> Result<()> {
        self.note("restart_in_recovery");
        self.in_recovery = true;
        Ok(())
    }

    async fn demote(
        &mut self,
        leader_addr: SocketAddr,
        _terms: crate::supervisor::FollowTerms,
        _deposed: Deposal,
    ) -> Result<Followed> {
        self.note(&format!("demote({leader_addr})"));
        if self.fails == Some(ModelOp::Demote) {
            return Err(pgbattery_core::Error::Postgres(
                "model: demote failed".to_string(),
            ));
        }
        if self.leader_not_ready {
            return Ok(Followed::Deferred);
        }
        self.in_recovery = true;
        Ok(Followed::Settled)
    }

    async fn take_wal_only_from(&mut self, leader: SocketAddr) -> Result<()> {
        self.note(&format!("take_wal_only_from({leader})"));
        Ok(())
    }

    async fn settled_wal(&self, _leader: SocketAddr) -> Result<SettledWal> {
        self.note("settled_wal");
        if self.no_database {
            return Ok(SettledWal::Gone(None));
        }
        if let Some(end) = self.given_up {
            return Ok(SettledWal::GaveUp(end));
        }
        self.refuses_a_session()?;
        Ok(SettledWal::Ends(MODEL_WAL_END))
    }

    async fn given_up(&self) -> Result<Option<WalEnd>> {
        Ok(self.given_up)
    }

    async fn wal_end(&self) -> Result<Option<WalEnd>> {
        self.note("wal_end");
        self.refuses_a_session()?;
        let end = WalEnd {
            timeline: self.current_timeline(),
            ..MODEL_WAL_END
        };
        Ok((self.given_up.is_none() && !self.no_database).then_some(end))
    }

    async fn set_readonly(&self, readonly: bool) -> Result<()> {
        self.note(&format!("set_readonly({readonly})"));
        if self.fails == Some(ModelOp::SetReadonly) {
            return Err(pgbattery_core::Error::Postgres(
                "model: ALTER SYSTEM failed".to_string(),
            ));
        }
        if let Ok(mut current) = self.readonly.lock() {
            *current = readonly;
        }
        Ok(())
    }

    async fn get_reportable_lsn(&self) -> Result<String> {
        self.note("get_reportable_lsn");
        Ok("0/1000000".to_string())
    }

    async fn system_identifier(&self) -> Result<Option<u64>> {
        self.note("system_identifier");
        Ok(Some(MODEL_LINEAGE))
    }

    async fn probe_role_and_readonly(&self) -> Result<PgWriteState> {
        self.note("probe_role_and_readonly");
        if !self.has_postmaster {
            return Err(pgbattery_core::Error::PostgresNotReady(
                "model: nothing listening on the port".to_string(),
            ));
        }
        let read_only = self.is_readonly();
        Ok(PgWriteState {
            in_recovery: self.in_recovery,
            read_only: crate::supervisor::ReadOnlyGuc {
                live: read_only,
                on_reload: read_only,
            },
            sync_list_empty: self
                .sync_names
                .lock()
                .ok()
                .and_then(|names| names.as_ref().map(String::is_empty))
                .unwrap_or(self.sync_list_empty),
            sync_standbys: self.sync_standbys,
        })
    }

    async fn released_wal_end(&self) -> Result<Option<u64>> {
        self.note("released_wal_end");
        Ok(Some(self.wal_end))
    }

    async fn sync_standbys_holding(&self, end: u64) -> Result<usize> {
        self.note(&format!("sync_standbys_holding({end})"));
        if let Some(lease) = &self.lapses {
            lease.write().expose();
        }
        Ok(if self.standbys_flushed < end {
            0
        } else {
            self.sync_standbys
        })
    }

    async fn is_damaged(&self) -> Result<bool> {
        Ok(self.damaged.iter().any(|at| at.ip().is_unspecified()))
    }

    async fn is_peer_damaged(&self, peer: SocketAddr) -> Option<bool> {
        Some(self.damaged.contains(&peer))
    }

    async fn get_replication_stats(&self) -> Result<Vec<crate::supervisor::ReplicationStat>> {
        self.note("get_replication_stats");
        Ok(self.replication_stats.clone())
    }

    async fn set_sync_standby_names(&self, names: &str) -> Result<()> {
        self.note(&format!("set_sync_standby_names({names})"));
        if self.fails == Some(ModelOp::SetSyncNames) {
            return Err(pgbattery_core::Error::Postgres(
                "model: ALTER SYSTEM failed".to_string(),
            ));
        }
        if let Ok(mut current) = self.sync_names.lock() {
            *current = Some(names.to_string());
        }
        Ok(())
    }

    async fn commits_wait_for(
        &self,
        names: &str,
        shown: Option<CommitsWait>,
    ) -> Result<Option<CommitsWait>> {
        let emptied = self
            .sync_names
            .lock()
            .is_ok_and(|names| names.as_deref() == Some(""));
        self.set_sync_standby_names(names).await?;
        let now = self.checkpointer_reads.then(|| CommitsWait {
            server: "model".to_string(),
            alone_until: self.wal_end,
        });
        Ok(shown.filter(|_| !emptied).or(now))
    }

    async fn create_replication_slot(&self, node_id: NodeId) -> Result<()> {
        self.note(&format!("create_replication_slot({node_id})"));
        if let Ok(mut slots) = self.slots.lock() {
            slots.insert(pgbattery_core::ReplicationSlot::for_node(node_id).to_string());
        }
        Ok(())
    }

    async fn drop_replication_slot(&self, node_id: NodeId) -> Result<()> {
        self.note(&format!("drop_replication_slot({node_id})"));
        if let Ok(mut slots) = self.slots.lock() {
            slots.remove(&pgbattery_core::ReplicationSlot::for_node(node_id).to_string());
        }
        Ok(())
    }

    async fn list_physical_replication_slots(&self) -> Result<std::collections::HashSet<String>> {
        self.note("list_physical_replication_slots");
        Ok(self.current_slots())
    }

    fn answers(&self, _budget: Duration) -> impl Future<Output = bool> + Send + 'static {
        std::future::ready(self.has_postmaster)
    }

    async fn server_version_num(&self) -> Result<u32> {
        Ok(180_000)
    }

    async fn stop(&mut self) -> Result<()> {
        self.note("stop");
        self.has_postmaster = false;
        Ok(())
    }
}
