//! Spec trace: the transitions the specs in `tla/` model, recorded where they
//! happen so `testing/trace_check.py` and `testing/trace_cutover.py` can check
//! a real run against them.
//!
//! Events go to the debug-event buffer under [`EVENT_TYPE`] and are read
//! through `GET /debug/events`. The buffer's sequence numbers are per process
//! and contiguous, so a reader can tell an evicted event from one never
//! recorded. Recording never blocks on anything but the buffer's own lock and
//! decides nothing.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use pgbattery_core::{NodeId, WalEnd};
use serde::Serialize;

use super::debug_events::DebugEventBuffer;
use crate::governor::state_machine::{CutoverAuthorityState, CutoverPhase};

/// The debug-event type every spec event is recorded under.
pub const EVENT_TYPE: &str = "spec";

/// One modeled transition, as this node saw it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SpecEvent {
    /// This node's Raft term or the leader it sees changed (`RaftMetrics`).
    Raft { term: u64, leader: Option<u64> },
    /// This node first saw itself lead `term` (`WinElection`), which the
    /// hold-down of its lease runs from.
    Leads { term: u64 },
    /// The write gate admitted an open (`EnablePgWrites`), recorded before
    /// the open is applied.
    Open,
    /// The write state a fence tick left: `PostgreSQL`'s client writability
    /// (`None` when the probe could not tell) and the lease it acted on.
    Writes {
        writable: Option<bool>,
        lease_valid: bool,
        lease_leader: bool,
    },
    /// A vote this node answered.
    Vote {
        term: u64,
        candidate: u64,
        granted: bool,
    },
    /// This node takes WAL from no leader before `term`'s, and its own ends
    /// here (`None` if an upgrade supersedes it). It may be `gone`, and `None` if
    /// this node cannot say how much it was.
    Settled {
        term: u64,
        wal: Option<WalEnd>,
        gone: bool,
    },
    /// This node leads `term`, and of each voter set in force, less those an
    /// operator let go of, a majority has settled on WAL it has, or nobody has
    /// more.
    Cleared {
        term: u64,
        wal: WalEnd,
        voter_sets: Vec<BTreeSet<NodeId>>,
    },
    /// This node promoted: the timeline its control file named before, and
    /// the one its server then wrote on (`None` when that read failed).
    Promotion { from: u64, onto: Option<u32> },
    /// This node moved onto a leader, having compared their timelines.
    Follow { local: u64, leader: u64 },
    /// The log entry at `index` moved the committed cutover record.
    Cutover {
        index: u64,
        before: CutoverStep,
        after: CutoverStep,
    },
    /// The client-write fence went on, or is about to come off.
    ClientFence { fenced: bool },
    /// This follower's gateway closed: what it could show of `leader`'s lease
    /// had run out `ago_ms` before.
    Unshown { leader: u64, ago_ms: u64 },
}

/// The committed cutover record, as `tla/cutover_authority.tla` sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct CutoverStep {
    pub epoch: u64,
    pub phase: CutoverPhase,
    /// Whether the cluster holds client write authority under the name it
    /// committed, so every replica traces an entry alike; one with no name
    /// yet does not.
    pub authority: bool,
}

impl From<&CutoverAuthorityState> for CutoverStep {
    fn from(record: &CutoverAuthorityState) -> Self {
        Self {
            epoch: record.epoch,
            phase: record.phase,
            authority: record
                .cluster_id
                .as_deref()
                .is_some_and(|name| record.holds_client_write_authority(name)),
        }
    }
}

static SINK: OnceLock<(u64, DebugEventBuffer)> = OnceLock::new();

/// Route this process's spec events into `events`. The first call wins.
pub fn install(node_id: u64, events: DebugEventBuffer) {
    if SINK.set((node_id, events)).is_err() {
        tracing::debug!("spec trace already installed");
    }
}

/// Record `event` if a sink is installed.
pub fn record(event: SpecEvent) {
    if let Some((node_id, events)) = SINK.get()
        && let Ok(data) = serde_json::to_value(event)
    {
        events.record(*node_id, EVENT_TYPE, data);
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
    fn events_serialize_as_the_checker_parses_them() {
        let vote = serde_json::to_value(SpecEvent::Vote {
            term: 4,
            candidate: 2,
            granted: true,
        })
        .unwrap();
        assert_eq!(
            vote,
            serde_json::json!({"kind": "vote", "term": 4, "candidate": 2, "granted": true})
        );
        assert_eq!(
            serde_json::to_value(SpecEvent::Leads { term: 4 }).unwrap(),
            serde_json::json!({"kind": "leads", "term": 4})
        );
        let wal = WalEnd {
            timeline: 2,
            lsn: 100,
        };
        let settled = SpecEvent::Settled {
            term: 4,
            wal: Some(wal),
            gone: false,
        };
        assert_eq!(
            serde_json::to_value(settled).unwrap(),
            serde_json::json!({"kind": "settled", "term": 4,
                "wal": {"timeline": 2, "lsn": 100}, "gone": false})
        );
        let cleared = SpecEvent::Cleared {
            term: 4,
            wal,
            voter_sets: vec![[1, 2, 3].into()],
        };
        assert_eq!(
            serde_json::to_value(cleared).unwrap(),
            serde_json::json!({"kind": "cleared", "term": 4,
                "wal": {"timeline": 2, "lsn": 100}, "voter_sets": [[1, 2, 3]]})
        );
        let writes = serde_json::to_value(SpecEvent::Writes {
            writable: None,
            lease_valid: false,
            lease_leader: true,
        })
        .unwrap();
        assert_eq!(
            writes,
            serde_json::json!({
                "kind": "writes", "writable": null, "lease_valid": false, "lease_leader": true,
            })
        );
        let armed = CutoverStep {
            epoch: 0,
            phase: CutoverPhase::Armed,
            authority: true,
        };
        let sealing = CutoverStep {
            phase: CutoverPhase::Sealing,
            authority: false,
            ..armed
        };
        let cutover = serde_json::to_value(SpecEvent::Cutover {
            index: 12,
            before: armed,
            after: sealing,
        })
        .unwrap();
        assert_eq!(
            cutover,
            serde_json::json!({
                "kind": "cutover", "index": 12,
                "before": {"epoch": 0, "phase": "Armed", "authority": true},
                "after": {"epoch": 0, "phase": "Sealing", "authority": false},
            })
        );
        assert_eq!(
            serde_json::to_value(SpecEvent::ClientFence { fenced: true }).unwrap(),
            serde_json::json!({"kind": "client_fence", "fenced": true})
        );
    }
}
