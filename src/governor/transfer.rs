//! Handing leadership to a chosen node without losing a write.

use std::time::Duration;

use tokio::sync::watch;

use super::SharedLeaseState;
use super::lease::HandOver;
use super::pg_control::DrainSession;
use super::raft::{FenceState, Raft};
use super::state_machine::NodeId;
use super::voter_change::Behind;
use crate::config::constants::{
    LEADERSHIP_TRANSFER_DRAIN_MS, LEADERSHIP_TRANSFER_WAIT_MS, LSN_CATCHUP_THRESHOLD_BYTES_ASYNC,
};
use crate::error::Error;

const POLL: Duration = Duration::from_millis(20);
const DRAIN: Duration = Duration::from_millis(LEADERSHIP_TRANSFER_DRAIN_MS);

/// Whether this node's `PostgreSQL` takes client writes. `None` if it writes
/// nothing at all: it is a standby, or not running.
///
/// A postmaster that takes no new connection counts as not running, though the
/// sessions it has may still write.
async fn takes_writes(session: &dyn DrainSession) -> Option<bool> {
    match session.write_state().await {
        Err(Error::PostgresNotReady(_)) => None,
        Ok(state) if state.in_recovery => None,
        Ok(state) => Some(state.client_writable()),
        Err(_) => Some(true),
    }
}

/// Wait until `node` trails by no more than a drain can close, while writes go
/// on. A transfer to one that is far behind would only hold them up, and as a
/// voter it could confirm nothing.
///
/// Read live. The followers' reports are up to a second old, and in that time
/// a client that writes, or a switch of the segment, moves this node's position
/// by megabytes.
///
/// # Errors
/// It stays further behind, or does not stream from this node, which may be no
/// primary at all.
pub(super) async fn within_reach(node: NodeId, session: &dyn DrainSession) -> Result<(), Behind> {
    let mut bytes = None;
    let near = async {
        loop {
            bytes = session.standby_trails(node).await.ok().flatten();
            if bytes.is_some_and(|bytes| bytes <= LSN_CATCHUP_THRESHOLD_BYTES_ASYNC) {
                return;
            }
            tokio::time::sleep(POLL).await;
        }
    };
    let near = tokio::time::timeout(DRAIN, near).await;
    near.map_err(|_| Behind { node, bytes })
}

/// Whether to hold up writes for `target`. A server that writes nothing has
/// nothing to drain, and a leader without a primary has to get rid of its lead.
async fn worth_a_drain(target: NodeId, session: &dyn DrainSession) -> Result<(), Behind> {
    if takes_writes(session).await.is_none() {
        return Ok(());
    }
    within_reach(target, session).await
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
    Behind(Behind),
    /// The target did not flush the last of this node's WAL in time.
    NotDrained,
    /// Raft could not start the transfer.
    Raft(String),
}

/// What is drained before a hand-over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Drain {
    /// All this node wrote, to the target, which streams it.
    ToTarget,
    /// Nothing: this leader acknowledges nothing for want of standbys, and a
    /// majority goes on with the target from what it has.
    Nothing,
}

/// Stop the writes of the leader of `term`, wait until `target` holds all that
/// is to `drain`, and only then tell it to campaign. Returns who leads a later
/// term, `None` when nobody does yet.
///
/// # Errors
/// Nothing was handed over; the next quorum ack renews this node's lease.
pub(crate) async fn hand_leadership_to(
    target: NodeId,
    drain: Drain,
    term: u64,
    raft: &Raft,
    lease: &SharedLeaseState,
    fence_tx: &watch::Sender<FenceState>,
    session: &dyn DrainSession,
) -> Result<Option<NodeId>, StillLeading> {
    if drain == Drain::ToTarget {
        let near = worth_a_drain(target, session).await;
        near.map_err(StillLeading::Behind)?;
    }
    let _handing_over = HandOver::begin(lease, fence_tx).await;
    if drain == Drain::ToTarget
        && tokio::time::timeout(DRAIN, drained_to(target, session))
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

    /// What this node's own server is.
    #[derive(Debug, Clone, Copy)]
    enum Server {
        NotRunning,
        Standby,
        Primary,
        /// A primary that takes no client writes.
        Closed,
        /// It answers, and not what it was asked.
        Unknown,
    }

    /// This node's server, and what it says at each look of how far the node
    /// trails, the last of these from then on. An error is a query that fails.
    #[derive(Debug)]
    struct Local(Server, Mutex<Vec<Trails>>);

    type Trails = std::result::Result<Option<u64>, ()>;

    fn failed() -> Error {
        Error::Postgres("the query failed".to_string())
    }

    impl DrainSession for Local {
        fn write_state(&self) -> BoxFuture<'_, Result<PgWriteState>> {
            let read_only = matches!(self.0, Server::Closed);
            let state = PgWriteState {
                in_recovery: matches!(self.0, Server::Standby),
                read_only: ReadOnlyGuc {
                    live: read_only,
                    on_reload: read_only,
                },
                sync_list_empty: true,
                sync_standbys: 0,
            };
            Box::pin(std::future::ready(match self.0 {
                Server::NotRunning => Err(Error::PostgresNotReady("refused".to_string())),
                Server::Unknown => Err(failed()),
                Server::Standby | Server::Primary | Server::Closed => Ok(state),
            }))
        }

        fn standby_trails(&self, _: NodeId) -> BoxFuture<'_, Result<Option<u64>>> {
            let mut left = self.1.lock();
            let trails = if left.len() > 1 {
                left.remove(0)
            } else {
                left.first().copied().unwrap_or(Err(()))
            };
            drop(left);
            Box::pin(std::future::ready(trails.map_err(|()| failed())))
        }
    }

    const SEGMENT: u64 = 16 * 1_024 * 1_024;
    const NEAR: Trails = Ok(Some(0));
    const FAR: Trails = Ok(Some(3 * SEGMENT));
    /// No row for the node, or one that has no position yet.
    const UNSEEN: Trails = Ok(None);

    #[tokio::test(start_paused = true)]
    async fn only_a_node_that_stays_behind_is_refused() {
        for (trails, expected) in [
            // The switch of a segment, which the standby has a moment later.
            (vec![Ok(Some(SEGMENT)), NEAR], Ok(())),
            (vec![UNSEEN, NEAR], Ok(())),
            (vec![Err(()), NEAR], Ok(())),
            (vec![FAR], Err(Some(3 * SEGMENT))),
            (vec![UNSEEN], Err(None)),
        ] {
            let primary = Local(Server::Primary, Mutex::new(trails.clone()));
            let reached = within_reach(2, &primary).await;
            assert_eq!(reached.map_err(|it| it.bytes), expected, "{trails:?}");
        }
    }

    /// Without a primary a transfer has nothing to drain, and a promotion has
    /// nobody to say what the learner holds, which may not even have a database.
    /// In every other doubt both wait.
    #[tokio::test(start_paused = true)]
    async fn who_may_lead_or_vote_by_what_the_server_says() {
        for (server, trails, holds_writes_up, hands_over, promotes) in [
            (Server::NotRunning, Err(()), true, true, false),
            (Server::Standby, Err(()), true, true, false),
            (Server::Primary, UNSEEN, false, false, false),
            (Server::Closed, UNSEEN, false, false, false),
            (Server::Primary, Err(()), false, false, false),
            (Server::Closed, Err(()), false, false, false),
            (Server::Primary, FAR, false, false, false),
            (Server::Closed, FAR, false, false, false),
            (Server::Primary, NEAR, true, false, true),
            (Server::Closed, NEAR, true, true, true),
            (Server::Unknown, NEAR, true, false, true),
            (Server::Unknown, Err(()), false, false, false),
        ] {
            let local = Local(server, Mutex::new(vec![trails]));
            let drained = tokio::time::timeout(DRAIN, drained_to(2, &local)).await;
            let seen = (
                worth_a_drain(2, &local).await.is_ok(),
                drained.is_ok(),
                within_reach(2, &local).await.is_ok(),
            );
            let expected = (holds_writes_up, hands_over, promotes);
            assert_eq!(seen, expected, "{server:?}, {trails:?}");
        }
    }
}
