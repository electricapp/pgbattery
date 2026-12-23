//! Governor - Raft consensus engine for cluster coordination.
//!
//! The Governor handles:
//! - Leader election using Raft consensus
//! - Cluster membership management
//! - Split-brain prevention (fencing via leader lease)
//! - Dynamic quorum replication management
//! - LSN-aware elections: each vote compares WAL positions read at vote time

pub mod fence;
pub mod lease;
pub mod membership;
pub mod network;
pub mod pg_control;
pub mod promotion_watchdog;
pub mod propose;
pub mod raft;
pub mod reconciler;
pub mod state_machine;
pub mod storage;
pub mod tls;
pub mod wal_positions;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod cluster_tests;
#[cfg(test)]
mod compat_fixtures;

pub use lease::{
    DEFAULT_LEASE_DURATION, LEASE_CHECK_INTERVAL, SharedLeaseState, new_shared_lease,
    new_shared_lease_with_duration,
};
pub use raft::Governor;
pub use state_machine::parse_lsn;
