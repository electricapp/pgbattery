//! What a node says of itself when it asks for a vote.

use std::sync::Arc;

use openraft::raft::VoteRequest;
use parking_lot::RwLock;

use super::network::{LocalWal, VoteFrame};
use super::raft::TypeConfig;
use super::state_machine::ClusterState;
use super::storage::RedbLogStorage;

/// Where a candidate reads what its votes carry, live for each one.
#[derive(Debug)]
pub struct Candidacy {
    local_wal: Arc<LocalWal>,
    cluster_state: Arc<RwLock<ClusterState>>,
    log: RedbLogStorage,
}

impl Candidacy {
    #[must_use]
    pub const fn new(
        local_wal: Arc<LocalWal>,
        cluster_state: Arc<RwLock<ClusterState>>,
        log: RedbLogStorage,
    ) -> Self {
        Self {
            local_wal,
            cluster_state,
            log,
        }
    }

    pub(super) async fn frame(&self, request: VoteRequest<TypeConfig>) -> VoteFrame {
        let log_end = request.last_log_id.map(|last| last.index);
        VoteFrame {
            candidate_wal: self.local_wal.read().await.position(),
            may_lack: may_lack(&self.cluster_state, &self.log, log_end),
            request,
        }
    }
}

/// How much of a voter's WAL a node may lack, its log ending at `log_end`:
/// nothing if that log cannot be read.
fn may_lack(state: &RwLock<ClusterState>, log: &RedbLogStorage, log_end: Option<u64>) -> u64 {
    let applied = state.read().applied_index;
    let (Some(applied), Some(log_end)) = (applied, log_end) else {
        return 0;
    };
    match log.get_entries(applied + 1, log_end.max(applied) + 1) {
        Ok(unapplied) => state.read().candidate_may_lack_bytes(&unapplied),
        Err(e) => {
            tracing::warn!(error = %e, "Asking for a vote without reading the log's end");
            0
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "a panic is the failure signal")]
mod tests {
    use super::*;
    use crate::config::constants::LSN_CATCHUP_THRESHOLD_BYTES_ASYNC;
    use crate::governor::state_machine::ClusterCommand;
    use crate::governor::storage::{LogEntry, LogEntryPayload};

    const SYNC: Option<bool> = Some(true);
    const ASYNC: Option<bool> = Some(false);
    /// An entry that is not about the mode.
    const OTHER: Option<bool> = None;

    /// What a node may lack that holds this log and applied `applied` of it.
    fn with_log(modes: &[Option<bool>], applied: usize) -> u64 {
        let dir = tempfile::tempdir().unwrap();
        let log = RedbLogStorage::new(dir.path().join("raft.db")).unwrap();
        let mut state = ClusterState::new();
        for (index, mode) in (1..).zip(modes) {
            let command = mode.map(|active| ClusterCommand::SetSyncMode { active });
            log.append_entries(&[LogEntry {
                index,
                term: 1,
                leader_node_id: 1,
                payload: command
                    .clone()
                    .map_or(LogEntryPayload::Blank, LogEntryPayload::Normal),
            }])
            .unwrap();
            if index <= applied as u64 {
                match command {
                    Some(command) => drop(state.apply_entry(index, command)),
                    None => state.note_applied(index),
                }
            }
        }
        let log_end = (!modes.is_empty()).then_some(modes.len() as u64);
        may_lack(&RwLock::new(state), &log, log_end)
    }

    #[test]
    fn a_candidate_may_lack_wal_only_under_committed_async() {
        assert_eq!(with_log(&[ASYNC], 1), LSN_CATCHUP_THRESHOLD_BYTES_ASYNC);
        assert_eq!(with_log(&[SYNC], 1), 0);
        assert_eq!(with_log(&[OTHER], 1), 0);
        assert_eq!(with_log(&[ASYNC, SYNC], 2), 0);
        assert_eq!(with_log(&[], 0), 0);
    }

    /// The return may be committed and this node the last to hear of it. An
    /// async entry after it excuses nothing until it is known committed.
    #[test]
    fn a_return_to_sync_counts_before_it_is_applied() {
        assert_eq!(with_log(&[ASYNC, SYNC], 1), 0);
        assert_eq!(with_log(&[ASYNC, SYNC, ASYNC], 1), 0);
        assert_eq!(with_log(&[SYNC, ASYNC], 1), 0);
    }

    /// Only a leader commits what a dead one left, so a candidate that had to
    /// apply such an entry first could wait for ever.
    #[test]
    fn an_unapplied_entry_about_something_else_takes_nothing_away() {
        assert_eq!(
            with_log(&[ASYNC, OTHER], 1),
            LSN_CATCHUP_THRESHOLD_BYTES_ASYNC
        );
    }
}
