//! Handing leadership to a chosen node without losing a write.

use std::time::Duration;

use tokio::sync::watch;

use super::SharedLeaseState;
use super::lease::HandOver;
use super::pg_control::DrainSession;
use super::raft::{FenceState, Raft};
use super::state_machine::NodeId;
use crate::config::constants::{
    LEADERSHIP_TRANSFER_DRAIN_MS, LEADERSHIP_TRANSFER_WAIT_MS, LSN_CATCHUP_THRESHOLD_BYTES_ASYNC,
};
use crate::error::Error;

const POLL: Duration = Duration::from_millis(20);
const DRAIN: Duration = Duration::from_millis(LEADERSHIP_TRANSFER_DRAIN_MS);

/// Whether this node's `PostgreSQL` takes client writes. `None` if it writes
/// nothing at all: it is a standby, or not running.
async fn takes_writes(session: &dyn DrainSession) -> Option<bool> {
    match session.write_state().await {
        Err(Error::PostgresNotReady(_)) => None,
        Ok(state) if state.in_recovery => None,
        Ok(state) => Some(state.client_writable()),
        Err(_) => Some(true),
    }
}

/// Wait until `target` trails by no more than a drain can close, while writes go
/// on. One that is far behind would only hold them up.
///
/// Read live. The followers' reports are up to a second old, and in that time a
/// switch of the segment alone moves this node's position by 16 MiB.
///
/// # Errors
/// By how many bytes it trails, or `None` if it does not stream from this node.
async fn within_reach(target: NodeId, session: &dyn DrainSession) -> Result<(), Option<u64>> {
    let mut trails = None;
    let near = async {
        while takes_writes(session).await.is_some() {
            trails = session.standby_trails(target).await.ok().flatten();
            if trails.is_some_and(|bytes| bytes <= LSN_CATCHUP_THRESHOLD_BYTES_ASYNC) {
                return;
            }
            tokio::time::sleep(POLL).await;
        }
    };
    let near = tokio::time::timeout(DRAIN, near).await;
    near.map_err(|_| trails)
}

/// Wait until this node's `PostgreSQL` takes no client writes and `target`
/// holds everything it wrote.
async fn drained_to(target: NodeId, session: &dyn DrainSession) {
    while let Some(writable) = takes_writes(session).await {
        if !writable && matches!(session.standby_trails(target).await, Ok(Some(0))) {
            return;
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Why this leader goes on leading.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StillLeading {
    /// The target trails by more than a drain can close, or does not stream.
    Behind(Option<u64>),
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
    within_reach(target, session)
        .await
        .map_err(StillLeading::Behind)?;
    let _handing_over = HandOver::begin(lease, fence_tx).await;
    if tokio::time::timeout(DRAIN, drained_to(target, session))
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

#[cfg(test)]
mod tests {
    use futures_util::future::BoxFuture;
    use parking_lot::Mutex;

    use super::*;
    use crate::error::Result;
    use crate::supervisor::{PgWriteState, ReadOnlyGuc};

    /// A primary whose standby trails by one of these after the other, and then
    /// by the last of them.
    #[derive(Debug)]
    struct TrailedBy(Mutex<Vec<Option<u64>>>);

    impl DrainSession for TrailedBy {
        fn write_state(&self) -> BoxFuture<'_, Result<PgWriteState>> {
            Box::pin(std::future::ready(Ok(PgWriteState {
                in_recovery: false,
                read_only: ReadOnlyGuc {
                    live: false,
                    on_reload: false,
                },
                sync_list_empty: true,
                sync_standbys: 0,
            })))
        }

        fn standby_trails(&self, _: NodeId) -> BoxFuture<'_, Result<Option<u64>>> {
            let mut left = self.0.lock();
            let trails = if left.len() > 1 {
                left.remove(0)
            } else {
                left.first().copied().flatten()
            };
            Box::pin(std::future::ready(Ok(trails)))
        }
    }

    const SEGMENT: u64 = 16 * 1_024 * 1_024;

    #[tokio::test(start_paused = true)]
    async fn only_a_target_that_stays_behind_is_refused() {
        for (trails, expected) in [
            // The switch of a segment, which the standby has a moment later.
            (vec![Some(SEGMENT), Some(0)], Ok(())),
            (vec![None, Some(0)], Ok(())),
            (vec![Some(3 * SEGMENT)], Err(Some(3 * SEGMENT))),
            (vec![None], Err(None)),
        ] {
            let primary = TrailedBy(Mutex::new(trails.clone()));
            let reached = within_reach(2, &primary).await;
            assert_eq!(reached, expected, "{trails:?}");
        }
    }
}
