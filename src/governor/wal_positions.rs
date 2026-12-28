//! Every member's WAL position as this node last heard it: soft state, never
//! replicated.
//!
//! A node records its own position from the reconciler's probe; the leader
//! also records each follower's from its reports. Clearing a leader does not
//! read this: it asks each member where its WAL ends for good (`settlement`).
//! What reads it is the lag endpoint. A transfer and a promotion ask
//! `PostgreSQL` how far a node trails (`transfer::within_reach`). A new leader
//! learns positions within a report interval.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use parking_lot::RwLock;

use super::state_machine::NodeId;

/// A report older than this says nothing about where the node is now.
pub const POSITION_FRESHNESS: Duration = Duration::from_secs(10);

/// This node's book of WAL positions.
#[derive(Debug, Default)]
pub struct WalPositions {
    reports: RwLock<HashMap<NodeId, (u64, Instant)>>,
}

/// Shared handle.
pub type SharedWalPositions = std::sync::Arc<WalPositions>;

impl WalPositions {
    /// Record `node`'s position as of `at`.
    pub fn record(&self, node: NodeId, lsn: u64, at: Instant) {
        self.reports.write().insert(node, (lsn, at));
    }

    /// Drop what `node` reported before it lost its state.
    pub fn forget(&self, node: NodeId) {
        self.reports.write().remove(&node);
    }

    /// `node`'s position if reported within [`POSITION_FRESHNESS`] of `now`.
    #[must_use]
    pub fn fresh(&self, node: NodeId, now: Instant) -> Option<u64> {
        self.reports
            .read()
            .get(&node)
            .filter(|(_, at)| now.saturating_duration_since(*at) < POSITION_FRESHNESS)
            .map(|(lsn, _)| *lsn)
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    #[test]
    fn a_stale_report_says_nothing() {
        let book = WalPositions::default();
        let now = Instant::now();
        let old = now.checked_sub(POSITION_FRESHNESS * 2).unwrap();
        book.record(2, 1_000_000, old);
        book.record(3, 5_000, now);
        assert_eq!(book.fresh(2, now), None);
        assert_eq!(book.fresh(3, now), Some(5_000));
    }
}
