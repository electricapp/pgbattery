//! Error types for pgbattery.
//!
//! This module defines the unified error type used throughout the
//! codebase. Errors are categorized by subsystem:
//!
//! - **Consensus**: Raft-related errors ([`Error::Raft`], [`Error::Storage`])
//! - **Gateway**: Connection proxy errors ([`Error::Protocol`], [`Error::Fenced`], [`Error::ConnectionSevered`])
//! - **Supervisor**: `PostgreSQL` management errors ([`Error::Postgres`], [`Error::InitDb`], [`Error::BaseBackup`])
//! - **Network**: Connectivity errors ([`Error::Connect`], [`Error::ConnectionTimeout`], [`Error::NodeUnreachable`])
//! - **Configuration**: Startup errors ([`Error::Config`], [`Error::Tls`])

use std::net::SocketAddr;

use thiserror::Error;

/// Type alias for `figment::Error` — the underlying TOML/env config parse
/// error. Lives here so the `Error::Config` variant doesn't force every
/// downstream crate to depend on `figment`.
pub type ConfigError = figment::Error;

/// Crate-wide result type using [`enum@Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// Unified error type for pgbattery.
#[derive(Error, Debug)]
pub enum Error {
    #[error("PostgreSQL error: {0}")]
    Postgres(String),

    #[error("Raft consensus error: {0}")]
    Raft(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] postcard::Error),

    #[error("Configuration error: {0}")]
    Config(Box<ConfigError>),

    #[error("Connection timeout to {0}")]
    ConnectionTimeout(SocketAddr),

    #[error("Failed to connect to {addr}: {source}")]
    Connect {
        addr: SocketAddr,
        source: std::io::Error,
    },

    #[error("Node {0} unreachable")]
    NodeUnreachable(SocketAddr),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("No leader currently elected")]
    NoLeader,

    /// What was under way for the leader there ended with its leadership.
    #[error("{0} leads no longer")]
    Deposed(SocketAddr),

    #[error("Connection severed: {reason}")]
    ConnectionSevered { conn_id: u64, reason: String },

    #[error("Connection idle timeout (id={conn_id}, limit={idle_ms}ms)")]
    IdleTimeout { conn_id: u64, idle_ms: u64 },

    #[error("Node is fenced")]
    Fenced,

    #[error("Backend disconnected unexpectedly")]
    BackendDisconnected,

    #[error("Channel closed")]
    ChannelClosed,

    #[error("TLS error: {0}")]
    Tls(String),

    #[error("Bootstrap error: {0}")]
    Bootstrap(String),

    #[error("initdb error: {0}")]
    InitDb(String),

    #[error("PostgreSQL not ready: {0}")]
    PostgresNotReady(String),

    /// The postmaster exited on its own during a start: it will not open this
    /// data directory, and will refuse it the same way at every attempt.
    ///
    /// Distinct from [`Error::PostgresNotReady`], which is a start that had
    /// not finished — a slow recovery, or a postmaster killed from outside.
    /// Only this one is a reason to rebuild the directory rather than retry.
    #[error("PostgreSQL refused to open the data directory: {0}")]
    PostgresRefusedToOpen(String),

    #[error("Storage error: {0}")]
    Storage(String),

    #[error("Base backup error: {0}")]
    BaseBackup(String),

    #[error("Promotion error: {0}")]
    Promotion(String),

    /// Refused to run `pg_rewind` because the local WAL past the fork exceeds
    /// the discard budget while sync replication was not in force.
    ///
    /// Returned by `Supervisor::run_pg_rewind` before any data is touched. The
    /// fork does not move as the source writes on, so the node stays out
    /// until an operator inspects it.
    #[error(
        "pg_rewind refused: local WAL ends at {local_lsn_bytes} and holds {divergence_bytes} bytes past the fork at {fork_lsn_bytes} (budget {threshold_bytes}); rewinding would discard WAL that may hold acknowledged commits"
    )]
    RewindDataLossRisk {
        local_lsn_bytes: u64,
        fork_lsn_bytes: u64,
        divergence_bytes: u64,
        threshold_bytes: u64,
    },

    /// A `pg_rewind` that did not complete, carrying what the failure means
    /// for the target data directory.
    ///
    /// `target_intact` is decided where the failure happens: at the boundary
    /// holding `pg_rewind`'s own stderr, or at a call site that knows the
    /// rewind never started. Recovery reads the flag
    /// (`Supervisor::rewind_recovery`), never the message — a directory is
    /// discarded on that answer, and no rewording of a string may be able to
    /// change it.
    #[error("pg_rewind failed: {detail}")]
    RewindFailed { target_intact: bool, detail: String },

    /// The local data directory was never part of the cluster it is being
    /// asked to follow: `pg_rewind` compares control files on connect and
    /// reports the two clusters are from different systems.
    ///
    /// Distinct from every other rewind failure because no retry can resolve
    /// it — there is no common ancestor to rewind to. It is also the one
    /// failure that says the directory holds no write this cluster ever
    /// acknowledged, which is what makes discarding it safe.
    #[error(
        "PostgreSQL data directory is from a different cluster than {rewind_source}; pg_rewind can never relate the two lineages: {detail}"
    )]
    ForeignDataDirectory {
        rewind_source: String,
        detail: String,
    },

    #[error(transparent)]
    Anyhow(#[from] anyhow::Error),
}

impl From<ConfigError> for Error {
    fn from(err: ConfigError) -> Self {
        Self::Config(Box::new(err))
    }
}
