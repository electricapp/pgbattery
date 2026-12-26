//! What keeps a closed primary closed.
//!
//! `cleared_to_open` decides before a promotion and `open_writes` at every
//! opening, and each reason they can have is a [`StaysClosed`].

use tracing::{info, warn};

use super::replication::writes_may_open;
use crate::governor::fence::{TICK_SQL_BUDGET, budget_ms};
use crate::governor::pg_control::PgControl;
use crate::supervisor::PgWriteState;

#[cfg(kani)]
mod proofs;

/// Why writes, and with them reads through any gateway, stay closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StaysClosed {
    /// This leader has yet to show that it has all the WAL of a majority.
    /// `Clearance::judge` logs what each voter answered.
    NotCleared,
    /// This node holds no valid lease.
    NoLease,
    /// A deposed leader could still hold one.
    HoldDown,
    /// The sync list is empty, and no fallback to async is committed.
    NoSyncList,
    /// Commits were not shown to wait for the list. The checkpointer reads it
    /// between two checkpoints, or while one is on schedule.
    CommitsDoNotWait,
    /// Fewer standbys are `sync` than a commit waits for.
    TooFewSync,
    /// Fewer of them hold every commit readable here than a commit waits for.
    CommitsUnheld,
}

/// What a closed primary still owes the sync durability it promises, when
/// `holders` of its sync standbys have every commit readable here. `waits` says
/// that commits were shown to wait for them.
///
/// Reads open with writes, so the standbys must hold what they would show and
/// not only the commits to come. Under committed async an empty list promises
/// nothing of a standby, and none is waited for. One that is back does: sync is
/// about to be committed, and by then all that is readable has to be held.
pub(super) const fn undelivered(
    state: PgWriteState,
    waits: bool,
    holders: usize,
    required: usize,
    committed_async: bool,
) -> Option<StaysClosed> {
    let list_empty = state.sync_list_empty;
    if !writes_may_open(list_empty, state.sync_standbys, required, committed_async) {
        return Some(if list_empty {
            StaysClosed::NoSyncList
        } else {
            StaysClosed::TooFewSync
        });
    }
    if list_empty {
        None
    } else if !waits {
        Some(StaysClosed::CommitsDoNotWait)
    } else if holders < required {
        Some(StaysClosed::CommitsUnheld)
    } else {
        None
    }
}

/// The reason last logged, so that only a change is.
#[derive(Debug, Default)]
pub(super) struct ClosedFor(Option<StaysClosed>);

impl ClosedFor {
    pub(super) fn note(&mut self, reason: Option<StaysClosed>) {
        if self.0 != reason {
            if let Some(reason) = reason {
                info!(?reason, "Primary stays closed to clients");
            }
            self.0 = reason;
        }
    }
}

/// Where the WAL ended once no client session was left in the middle of a
/// commit, and the exposure (`LeaseState::expose`) that was read after.
///
/// Read once per exposure. A closed primary still writes WAL of its own, so
/// standbys compared with its current end might never be found level.
#[derive(Debug, Default)]
pub(super) struct Released(Option<(u64, u64)>);

impl Released {
    /// How many sync standbys hold every commit readable on this closed
    /// primary. None, while a probe fails or a client is still committing.
    pub(super) async fn holders<P: PgControl>(&mut self, pg: &P, exposures: u64) -> usize {
        let end = match self.0 {
            Some((seen, end)) if seen == exposures => Some(end),
            _ => {
                let end = pg.released_wal_end();
                let end = within_budget("Reading which commits are readable", end).await;
                end.flatten()
            }
        };
        self.0 = end.map(|end| (exposures, end));
        let Some(end) = end else {
            return 0;
        };
        let holding = pg.sync_standbys_holding(end);
        let holding = within_budget("Reading what the standbys hold", holding).await;
        holding.unwrap_or_default()
    }
}

/// What `asked` comes to within a pass's budget for it; `None`, and `what` it
/// was in the log, when it failed or took longer.
pub(super) async fn within_budget<T>(
    what: &str,
    asked: impl Future<Output = pgbattery_core::Result<T>> + Send,
) -> Option<T> {
    match tokio::time::timeout(TICK_SQL_BUDGET, asked).await {
        Ok(Ok(answer)) => Some(answer),
        Ok(Err(e)) => {
            warn!(error = %e, "{what} failed");
            None
        }
        Err(_) => {
            warn!(budget_ms = budget_ms(), "{what} exceeded its budget");
            None
        }
    }
}
