//! The management-API calls the reconciler makes: a WAL report to its leader,
//! and a yield through its own transfer endpoint.

use std::net::SocketAddr;

use tracing::{debug, info, warn};

use super::EFFECT_DEADLINE;
use crate::governor::state_machine::NodeId;

pub(crate) trait Management: Send + Sync + 'static {
    /// Report `node_id`'s WAL position to `leader`; whether it was taken.
    fn report_lsn(
        &self,
        leader: SocketAddr,
        node_id: NodeId,
        lsn_bytes: u64,
    ) -> impl Future<Output = bool> + Send;

    /// Hand leadership to `target`, waiting for the handover; whether this node
    /// gave it away.
    fn yield_to(&self, target: NodeId) -> impl Future<Output = bool> + Send + 'static;
}

/// Over HTTP, as every other client of the API.
#[derive(Debug)]
pub(crate) struct HttpManagement {
    /// For LSN reports to the leader; a 2 s budget.
    pub report_client: reqwest::Client,
    /// For the yield, which waits for the handover inside the endpoint.
    pub yield_client: reqwest::Client,
    /// This node's management API port, which the yield calls on loopback.
    pub mgmt_port: u16,
}

impl Management for HttpManagement {
    async fn report_lsn(&self, leader: SocketAddr, node_id: NodeId, lsn_bytes: u64) -> bool {
        let url = format!("http://{leader}/api/v1/cluster/report-lsn");
        let payload = crate::observability::management_api::ReportLsnRequest { node_id, lsn_bytes };
        match self
            .report_client
            .post(&url)
            .json(&payload)
            .timeout(EFFECT_DEADLINE)
            .send()
            .await
        {
            Ok(resp) => resp.status().is_success(),
            Err(e) => {
                debug!(error = %e, "Failed to report LSN to leader (may be transient)");
                false
            }
        }
    }

    fn yield_to(&self, target: NodeId) -> impl Future<Output = bool> + Send + 'static {
        let client = self.yield_client.clone();
        let url = format!(
            "http://127.0.0.1:{}/api/v1/cluster/transfer-leadership/{target}",
            self.mgmt_port
        );
        async move {
            match client.post(&url).send().await {
                Ok(r) if r.status().is_success() => {
                    info!(target, "Leadership yield accepted");
                    metrics::counter!("pgbattery_leadership_yields_accepted").increment(1);
                    true
                }
                Ok(r) => {
                    warn!(target, status = %r.status(), "Leadership yield refused");
                    false
                }
                Err(e) => {
                    warn!(target, error = %e, "Leadership yield could not be requested");
                    false
                }
            }
        }
    }
}
