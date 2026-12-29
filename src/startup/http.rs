//! The other nodes, through their management APIs.

use std::error::Error as _;
use std::time::Duration;

use anyhow::Result;
use axum::Json;
use axum::routing::get;
use tracing::{debug, info};

use super::{Blank, Peers};
use crate::cluster::JoinRequest;
use crate::config::{Config, RedactedSecret};
use crate::governor::state_machine::NodeId;
use crate::observability::management_api::{
    ClusterIdentityResponse, LeaderResponse, MemberInfo, MembershipResponse,
};

/// How long the leader may take over a join, which commits up to three entries.
const JOIN_PATIENCE: Duration = Duration::from_secs(30);

/// Where a node that is in no cluster yet says so. One that is has no such page.
const BLANK: &str = "/api/v1/cluster/blank";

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

    async fn blank(&self, peer: &str) -> Option<Blank> {
        let url = format!("http://{peer}{BLANK}");
        let resp = self.client.get(&url).send().await.ok()?;
        resp.error_for_status().ok()?.json().await.ok()
    }

    /// On the address of the management API, which this node has yet to serve.
    async fn say_blank(&self, blank: Blank) -> anyhow::Error {
        let addr = self.config.get_mgmt_addr();
        let says = axum::Router::new().route(BLANK, get(move || async move { Json(blank) }));
        let served = async {
            let listener = tokio::net::TcpListener::bind(addr).await?;
            axum::serve(listener, says).await
        };
        match served.await {
            Ok(()) => anyhow::anyhow!("{addr}: no longer served"),
            Err(e) => anyhow::anyhow!("{addr}: {e}"),
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::unreachable,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::io::Write as _;
    use std::path::Path;

    use super::*;
    use crate::startup::{Place, Remains, Start, place};

    struct Empty;

    impl Remains for Empty {
        fn has_raft_membership(&self) -> Result<bool> {
            Ok(false)
        }

        fn data_dir(&self) -> &Path {
            Path::new("data")
        }

        fn holds_database(&self) -> Result<bool> {
            Ok(false)
        }

        fn lineage(&self) -> impl Future<Output = Option<u64>> + Send {
            std::future::ready(None)
        }
    }

    /// Node `node_id` of three on this host, at ports that no connection is
    /// given by the system.
    fn node(node_id: u64) -> Config {
        let first = 30_000 + u16::try_from(std::process::id() % 200).unwrap() * 10;
        let mgmt = |id: u64| first + u16::try_from(id).unwrap();
        let peers = (1..=3).filter(|id| *id != node_id).map(|id| {
            format!(
                r#"
            [[peers]]
            id = {id}
            raft_addr = "127.0.0.{id}:5433"
            pg_addr = "127.0.0.{id}:5434"
            mgmt_addr = "127.0.0.1:{}"
            "#,
                mgmt(id)
            )
        });
        let toml = format!(
            r#"
            node_id = {node_id}
            listen_addr = "127.0.0.1:5432"
            raft_addr = "127.0.0.1:5433"
            metrics_addr = "127.0.0.1:9090"
            mgmt_addr = "127.0.0.1:{}"
            pg_data_dir = "data"
            pg_bin_dir = "bin"
            {}
            "#,
            mgmt(node_id),
            peers.collect::<String>()
        );
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(toml.as_bytes()).unwrap();
        Config::load_from(file.path().to_str().unwrap()).unwrap()
    }

    async fn starts(config: &Config) -> Place {
        let peers = HttpPeers::new(config).unwrap();
        let others: Vec<String> = config
            .peers
            .iter()
            .map(|p| p.get_mgmt_addr().to_string())
            .collect();
        let ids = (config.node_id, 1);
        place(&peers, &Empty, &others, ids, false, Start::Resume)
            .await
            .unwrap()
    }

    /// Each is started with the same command and finds the other two over HTTP.
    /// The others go on asking until there is a leader.
    #[tokio::test]
    async fn of_three_new_nodes_the_first_founds_the_cluster() {
        let (first, second, third) = (node(1), node(2), node(3));
        let founder = async {
            tokio::select! {
                place = starts(&first) => (1, place),
                place = starts(&second) => (2, place),
                place = starts(&third) => (3, place),
            }
        };
        let settled = tokio::time::timeout(Duration::from_secs(60), founder).await;
        assert_eq!(settled.unwrap(), (1, Place::Founder));
        // Its management API needs the address now.
        let own = tokio::net::TcpListener::bind(first.get_mgmt_addr()).await;
        assert!(own.is_ok(), "{own:?}");
    }
}
