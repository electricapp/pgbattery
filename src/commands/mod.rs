//! CLI command implementations.
//!
//! This module separates command logic from CLI argument parsing.
//! Each submodule handles a specific command group.

mod backup;
mod cluster;
pub(crate) mod common;
mod diagnosis;
mod doctor;
mod init;
mod join;
mod render;
mod status;
pub(crate) mod upgrade;

// Re-export all command functions
pub use crate::startup::JoinOptions;
pub use backup::{run_backup_create, run_backup_list, run_backup_restore};
pub use cluster::{
    run_finalize_upgrade, run_leader, run_members, run_promote, run_remove, run_transfer,
};
pub use doctor::run_doctor;
pub use init::{InitParams, run_init};
pub use join::run_join;
pub use status::run_status;
pub use upgrade::blue_green::{
    BlueGreenParams, BlueGreenPreflightReport, BlueGreenPreflightRequest, run_blue_green,
};
pub use upgrade::postgres::{
    PostgresBinDirInfo, PostgresBinsResponse, PostgresUpgradePreflightRequest,
};
pub use upgrade::run_upgrade;
pub use upgrade::{PostgresUpgradeParams, TransferMode, run_postgres_upgrade};
// Re-export for the management API self-upgrade handler.
pub use upgrade::{SelfUpgradeRequest, perform_self_upgrade};

// Runtime globals (color/quiet/no-input/token-file) wired up by main.rs.
pub use common::{GlobalFlags, init_globals};

// Re-export common types used by main.rs
pub use crate::cluster::client::{MemberInfo, MembershipResponse};
pub use status::{ClusterStatus, NodeStatus, RaftState};
