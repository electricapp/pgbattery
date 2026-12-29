//! Governor - Raft consensus engine for cluster coordination.
//!
//! The Governor handles:
//! - Leader election using Raft consensus
//! - Cluster membership management
//! - Split-brain prevention (fencing via leader lease)
//! - Dynamic quorum replication management
//! - Clearing a leader: its primary opens only with all the WAL a majority holds

pub(crate) mod core;
pub(crate) mod disk_watch;
pub mod fence;
mod leader_lease;
pub mod lease;
mod loaded_file;
pub mod membership;
pub mod network;
pub mod pg_control;
pub mod propose;
pub mod raft;
pub mod reconciler;
pub mod roster;
pub mod settlement;
pub mod state_machine;
pub mod storage;
pub mod support;
pub mod tls;
pub(crate) mod transfer;
pub(crate) mod vitals;
pub mod voter_change;
pub mod wal_positions;

/// What openraft runs on. Test builds seed the draws tokio's cannot.
#[cfg(not(test))]
pub use openraft_rt_tokio::TokioRuntime as RaftRuntime;
#[cfg(test)]
pub use simulation::RaftRuntime;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod cluster_tests;
#[cfg(test)]
mod compat_fixtures;
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::significant_drop_tightening,
    reason = "test code: a panic is the failure signal, and one thread takes every lock"
)]
mod simulation;

pub use lease::{
    DEFAULT_LEASE_DURATION, LEASE_CHECK_INTERVAL, SharedLeaseState, new_shared_lease,
    new_shared_lease_with_duration,
};
pub use pgbattery_core::parse_lsn;
pub use raft::Governor;
