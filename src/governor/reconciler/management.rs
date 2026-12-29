//! The management-API calls the reconciler makes: a WAL report to its leader,
//! and a yield through its own transfer endpoint.

use std::net::SocketAddr;

use tracing::{debug, info, warn};

use super::EFFECT_DEADLINE;
use crate::governor::state_machine::NodeId;
use crate::governor::transfer::Drain;
use crate::observability::management_api::TransferResponse;

pub(crate) trait Management: Send + Sync + 'static {
    /// Report `node_id`'s WAL position to `leader`; whether it was taken.
    fn report_lsn(
        &self,
        leader: SocketAddr,
        node_id: NodeId,
        lsn_bytes: u64,
    ) -> impl Future<Output = bool> + Send;

    /// Hand leadership to `target` after that `drain`, waiting for the handover;
    /// whether this node gave it away.
    fn yield_to(&self, target: NodeId, drain: Drain)
    -> impl Future<Output = bool> + Send + 'static;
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

    fn yield_to(
        &self,
        target: NodeId,
        drain: Drain,
    ) -> impl Future<Output = bool> + Send + 'static {
        let client = self.yield_client.clone();
        let url = format!(
            "http://127.0.0.1:{}/api/v1/cluster/transfer-leadership/{target}?drain={}",
            self.mgmt_port,
            drain == Drain::ToTarget
        );
        async move {
            let answer = async { client.post(&url).send().await?.json().await };
            match answer.await {
                Ok(TransferResponse { success: true, .. }) => {
                    info!(target, "Leadership yielded");
                    metrics::counter!("pgbattery_leadership_yields_accepted").increment(1);
                    true
                }
                Ok(TransferResponse { message, .. }) => {
                    warn!(target, %message, "Leadership not yielded");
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

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use axum::Json;
    use axum::routing::post;

    use super::*;

    /// The endpoint answers 200 as well if this node was elected again.
    #[tokio::test]
    async fn a_yield_succeeds_only_if_its_target_leads() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mgmt_port = listener.local_addr().unwrap().port();
        let transfer = async |target: axum::extract::Path<u64>| {
            Json(TransferResponse {
                success: *target == 2,
                message: "Node 2 leads".to_string(),
                new_leader_id: Some(2),
            })
        };
        let path = "/api/v1/cluster/transfer-leadership/{target}";
        let api = axum::Router::new().route(path, post(transfer));
        tokio::spawn(async move { axum::serve(listener, api).await });
        let management = HttpManagement {
            report_client: reqwest::Client::new(),
            yield_client: reqwest::Client::new(),
            mgmt_port,
        };
        assert!(management.yield_to(2, Drain::Nothing).await);
        assert!(!management.yield_to(3, Drain::ToTarget).await);
    }
}
