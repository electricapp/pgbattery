//! Handing leadership to a chosen node without losing a write.

use std::time::Duration;

use tokio::sync::watch;

use super::SharedLeaseState;
use super::lease::HandOver;
use super::pg_control::DrainSession;
use super::raft::{FenceState, Raft};
use super::state_machine::NodeId;
use crate::config::constants::{LEADERSHIP_TRANSFER_DRAIN_MS, LEADERSHIP_TRANSFER_WAIT_MS};
use crate::error::Error;

/// Wait until this node's `PostgreSQL` takes no client writes and `target`
/// holds everything it wrote.
///
/// A standby, or a server that is not running, writes nothing.
async fn drained_to(target: NodeId, session: &dyn DrainSession) {
    const POLL: Duration = Duration::from_millis(20);
    loop {
        match session.write_state().await {
            Err(Error::PostgresNotReady(_)) => return,
            Ok(state) if state.in_recovery => return,
            Ok(state)
                if !state.client_writable()
                    && matches!(session.standby_holds_all_wal(target).await, Ok(true)) =>
            {
                return;
            }
            Ok(_) | Err(_) => {}
        }
        tokio::time::sleep(POLL).await;
    }
}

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
    session: &dyn DrainSession,
) -> Result<Option<NodeId>, StillLeading> {
    let _handing_over = HandOver::begin(lease, fence_tx).await;
    let drain = Duration::from_millis(LEADERSHIP_TRANSFER_DRAIN_MS);
    if tokio::time::timeout(drain, drained_to(target, session))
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
