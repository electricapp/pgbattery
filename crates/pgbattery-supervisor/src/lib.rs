//! `PostgreSQL` process supervision.
//!
//! Boundary discipline (see `docs/STATE_MACHINE.md`): this crate has no
//! knowledge of Raft, the gateway, or any other pgbattery subsystem.
//! It receives plain Rust calls (`promote()`, `demote(addr)`,
//! `set_sync_standby_names`, etc.) and turns them into `PostgreSQL` state
//! transitions, idempotently — the writer is responsible for figuring
//! out whether the call is a no-op, so callers can stay stateless.

pub mod backup;
mod identify;
pub mod passfile;
mod process;
mod program;
mod session;

/// Allocation-budget tests need the counting allocator installed in this
/// crate's own test binary; see `pgbattery_core::alloc_meter`.
#[cfg(test)]
#[global_allocator]
static ALLOC: pgbattery_core::alloc_meter::CountingAllocator =
    pgbattery_core::alloc_meter::CountingAllocator;

pub use backup::{BackupManager, Backups, ServerAt};
pub use process::{
    CommitsWait, Deposal, Divergence, FollowTerms, Followed, FormerPrimaryAction, GivenUpStore,
    Holdings, Holds, Home, InMemory, LineageTerm, NO_STANDBY, PostmasterState, ReplicationStat,
    ReplicationState, RewindDecision, ServerGuard, SettledWal, StandbyAction, Supervisor,
    SupervisorConfig, SyncState, TimelineInfo, Timelines, WalHistory, WalStanding, Whereabouts,
    action_to_follow, action_to_go_on, action_to_step_down, data_dir, kill_with_all_it_started,
    read_system_identifier, rewind_divergence_decision,
};
pub use session::{FenceSession, LivenessProbe, PgWriteState, ReadOnlyGuc, one_statement};
