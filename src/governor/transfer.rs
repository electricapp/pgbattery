//! Handing leadership to a chosen node without losing a write.

use std::time::Duration;

use tokio::sync::watch;

use super::SharedLeaseState;
use super::lease::HandOver;
use super::network::LocalWal;
use super::raft::{FenceState, Raft};
use super::state_machine::NodeId;
use crate::config::constants::{LEADERSHIP_TRANSFER_DRAIN_MS, LEADERSHIP_TRANSFER_WAIT_MS};

/// Why this leader goes on leading.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StillLeading {
    /// The target did not flush the last of this node's WAL in time.
    NotDrained,
    /// Raft could not start the transfer.
    Raft(String),
}

/// Stop the writes of the leader of `term`, wait until `target` holds all of
/// them, and only then tell it to campaign. Returns who leads a later term,
/// `None` when nobody does yet.
///
/// # Errors
/// Nothing was handed over; the next quorum ack renews this node's lease.
pub(crate) async fn hand_leadership_to(
    target: NodeId,
    term: u64,
    raft: &Raft,
    lease: &SharedLeaseState,
    fence_tx: &watch::Sender<FenceState>,
    local_wal: &LocalWal,
) -> Result<Option<NodeId>, StillLeading> {
    let _handing_over = HandOver::begin(lease, fence_tx);
    let drain = Duration::from_millis(LEADERSHIP_TRANSFER_DRAIN_MS);
    if tokio::time::timeout(drain, local_wal.drained_to(target))
        .await
        .is_err()
    {
        return Err(StillLeading::NotDrained);
    }
    raft.trigger()
        .transfer_leader(target)
        .await
        .map_err(|e| StillLeading::Raft(e.to_string()))?;
    let settled = raft
        .wait(Some(Duration::from_millis(LEADERSHIP_TRANSFER_WAIT_MS)))
        .metrics(
            |m| m.current_term > term && m.current_leader.is_some(),
            "a leader in a later term",
        )
        .await;
    Ok(settled.ok().and_then(|m| m.current_leader))
}
