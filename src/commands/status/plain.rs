//! The `--format plain` renderer: one line per node, for scripts and logs.

use super::model::{ClusterStatus, Headline, RaftState};
use crate::commands::common::cprintln;
use crate::commands::render::format_lsn;

pub(super) fn render_plain(status: &ClusterStatus) {
    let label = match status.headline() {
        Headline::Unhealthy => "UNHEALTHY",
        Headline::RpoRisk => "DEGRADED (RPO_RISK: no sync replica)",
        Headline::Degraded => "DEGRADED",
        Headline::Healthy => "HEALTHY",
    };
    cprintln!("Cluster Status: {label}");
    for fault in &status.faults {
        cprintln!("Fault: {}", fault.message);
    }
    if !status.outlook().is_empty() {
        cprintln!("{}", status.outlook());
    }
    cprintln!("Term: {}", status.term);
    cprintln!(
        "Leader: {}",
        status.leader_addr.as_deref().unwrap_or("none")
    );
    cprintln!();

    for (idx, node) in status.nodes.iter().enumerate() {
        let actual_node_id = node.node_id.unwrap_or((idx as u64) + 1);
        let lag = if node.state == RaftState::Leader {
            "HEAD".to_string()
        } else if let Some(id) = node.node_id
            && let Some(&lag_bytes) = status.replica_lag_bytes.get(&id)
        {
            format!("{lag_bytes} B")
        } else {
            "-".to_string()
        };

        cprintln!(
            "Node {}: {} @ {} (term={}, lsn={}, lag={}, conns={})",
            actual_node_id,
            if node.reachable {
                node.state.as_str()
            } else {
                "UNREACHABLE"
            },
            node.addr,
            node.term,
            format_lsn(node.lsn_bytes),
            lag,
            node.connections_active
        );
    }
}
