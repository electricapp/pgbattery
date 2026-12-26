//! The other nodes, through their management APIs.

use std::error::Error as _;
use std::time::Duration;

use anyhow::Result;
use tracing::{debug, info};

use super::Peers;
use crate::cluster::JoinRequest;
use crate::config::{Config, RedactedSecret};
use crate::governor::state_machine::NodeId;
use crate::observability::management_api::{
    ClusterIdentityResponse, LeaderResponse, MemberInfo, MembershipResponse,
};

/// How long the leader may take over a join, which commits up to three entries.
const JOIN_PATIENCE: Duration = Duration::from_secs(30);

/// A client of the management API, which carries the token if there is one.
pub(crate) fn management_client(
    timeout: Duration,
    management_api_token: Option<&str>,
) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().timeout(timeout);
    if let Some(token) = management_api_token {
        let mut headers = reqwest::header::HeaderMap::new();
        let value = reqwest::header::HeaderValue::from_str(token)
            .map_err(|e| anyhow::anyhow!("Invalid management_api_token header value: {e}"))?;
        headers.insert(
            reqwest::header::HeaderName::from_static("x-pgbattery-token"),
            value,
        );
        builder = builder.default_headers(headers);
    }
    builder
        .build()
        .map_err(|e| anyhow::anyhow!("Failed to create HTTP client: {e}"))
}

pub(crate) struct HttpPeers<'a> {
    config: &'a Config,
    client: reqwest::Client,
}

impl<'a> HttpPeers<'a> {
    pub(crate) fn new(config: &'a Config) -> Result<Self> {
        let token = config.management_api_token.as_ref();
        let client = management_client(JOIN_PATIENCE, token.map(RedactedSecret::as_str))?;
        Ok(Self { config, client })
    }
}

impl Peers for HttpPeers<'_> {
    async fn id(&self, peer: &str) -> Result<NodeId> {
        let url = format!("http://{peer}/api/v1/cluster/identity");
        let resp = self.client.get(&url).send().await;
        let identity: ClusterIdentityResponse = resp
            .map_err(|e| anyhow::anyhow!("Failed to contact peer {peer}: {e}"))?
            .json()
            .await
            .map_err(|e| anyhow::anyhow!("{peer} does not say which node it is: {e}"))?;
        Ok(identity.node_id)
    }

    async fn members(&self, peer: &str) -> Result<Vec<MemberInfo>> {
        let url = format!("http://{peer}/api/v1/cluster/members");
        let resp = self.client.get(&url).send().await;
        let known: MembershipResponse = resp
            .map_err(|e| anyhow::anyhow!("Failed to fetch membership from {peer}: {e}"))?
            .json()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to parse membership from {peer}: {e}"))?;
        Ok(known.members)
    }

    async fn leader(&self, peer: &str) -> Result<String> {
        info!("Discovering cluster leader...");
        let url = format!("http://{peer}/api/v1/cluster/leader");
        let resp = self.client.get(&url).send().await;
        let known: LeaderResponse = resp
            .map_err(|e| anyhow::anyhow!("Failed to contact peer {peer}: {e}"))?
            .json()
            .await?;
        let leader = known
            .leader_mgmt_addr
            .ok_or_else(|| anyhow::anyhow!("No leader found in cluster"))?;
        info!(%leader, "Found cluster leader");
        Ok(leader)
    }

    /// An older peer has no identity endpoint and a witness has no data
    /// directory; both answer "unknown", which is not evidence of a mismatch.
    async fn lineage(&self, peer: &str) -> Option<u64> {
        let url = format!("http://{peer}/api/v1/cluster/identity");
        let resp = self.client.get(&url).send().await.ok()?;
        let identity = resp.json::<ClusterIdentityResponse>().await.ok()?;
        identity.cluster_lineage
    }

    async fn register(&self, leader: &str, voter: bool) -> Result<()> {
        info!(voter, "Registering with leader...");
        let request = JoinRequest {
            voter,
            ..JoinRequest::from_config(self.config)
        };
        let url = format!("http://{leader}/api/v1/cluster/join");
        debug!(%url, ?request, "Sending join request to leader");

        let resp = self.client.post(&url).json(&request).send().await;
        let resp = resp.map_err(|e| {
            let cause = e.source().map_or_default(|e| format!(" (cause: {e})"));
            let kind = if e.is_connect() {
                " [connection error]"
            } else if e.is_timeout() {
                " [timeout]"
            } else {
                ""
            };
            anyhow::anyhow!("Failed to register with leader at {url}: {e}{cause}{kind}")
        })?;
        let status = resp.status();
        if status.is_success() {
            info!("Registered in Raft cluster");
            return Ok(());
        }
        let why = resp.text().await.unwrap_or_default();
        anyhow::bail!("Leader rejected join request ({status}): {why}");
    }
}
