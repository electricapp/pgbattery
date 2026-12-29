//! Supervisor — `PostgreSQL` process management.
//!
//! The actual implementation lives in the [`pgbattery_supervisor`] crate.
//! This module re-exports its public API so the existing
//! `crate::supervisor::*` paths continue to work for the binary, the
//! orchestration in `app.rs`, and the tests.
//!
//! Compile-time boundary: `pgbattery_supervisor` does **not** depend on
//! this main crate, so it cannot accidentally pull in Raft, the
//! gateway, or any other subsystem. See `docs/STATE_MACHINE.md`.

pub use pgbattery_supervisor::backup::recover_interrupted_restore;
pub use pgbattery_supervisor::{
    BackupManager, CommitsWait, Deposal, FenceSession, FollowTerms, Followed, GivenUpStore,
    LineageTerm, LivenessProbe, NO_STANDBY, PgWriteState, PostmasterState, ReadOnlyGuc,
    ReplicationStat, ReplicationState, ServerGuard, SettledWal, Supervisor, SupervisorConfig,
    SyncState, TimelineInfo, Timelines, WalHistory, data_dir, kill_with_all_it_started,
    one_statement, read_system_identifier,
};
