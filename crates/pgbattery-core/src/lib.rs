//! Shared, IO-free types for pgbattery.
//!
//! This crate is the boundary between subsystem crates (supervisor,
//! gateway, etc.) and the rest of the codebase. It must NOT depend on
//! tokio, openraft, axum, redb, or any other heavy framework — only
//! data types, errors, and pure-data constants.
//!
//! See `docs/STATE_MACHINE.md` for the discipline this crate exists to
//! enforce.

pub mod alloc_meter;
pub mod clock;
pub mod constants;
pub mod error;
pub mod lsn;
#[cfg(kani)]
pub mod proof_support;
pub mod sql;
pub mod types;

#[cfg(test)]
#[global_allocator]
static ALLOC: alloc_meter::CountingAllocator = alloc_meter::CountingAllocator;

pub use clock::{Clock, SystemClock};
pub use error::{Error, Result};
pub use lsn::{parse_hex32, parse_lsn};
pub use sql::{quote_identifier, quote_literal};
pub use types::{
    BackupConfig, BackupType, ForeignSlot, GaveWayTo, GivenUp, NodeId, PgAuthMode,
    PgVersionSupport, RedactedSecret, ReplicationSlot, WalEnd, WalLevel, classify_pg_version,
    parse_node_id,
};
