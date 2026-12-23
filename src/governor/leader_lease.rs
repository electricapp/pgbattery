//! What a follower can show of its leader's lease.
//!
//! A deposed leader's `PostgreSQL` goes on answering reads, and goes on
//! heartbeating the followers left on its side of a partition, so a follower
//! that merely hears from a leader may relay clients to one whose lease is
//! gone. A follower therefore relays only while it can show the lease holds.
//!
//! The evidence is an answer to a question it asked. Asked at `a` on this
//! node's clock and told "`r` left", it holds until `a + r`: the leader
//! answered after `a`, so its own deadline lies no earlier. No common clock is
//! needed, and an answer that a slow network or a frozen process delayed has
//! simply run out. Evidence only ever closes the gateway; who leads is Raft's
//! to say.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use openraft::async_runtime::WatchReceiver as _;
use serde::{Deserialize, Serialize};

use super::SharedLeaseState;
use super::network::{RaftRpcClient, RpcType};
use super::raft::{Raft, known_leader};
use super::state_machine::NodeId;

/// How often a follower asks. An answer is good for the rest of
/// `QUORUM_TIMEOUT_MS` since the leader's last quorum ack, which every
/// heartbeat renews, so a healthy follower asks again well before its evidence
/// runs out.
const ASK_INTERVAL: Duration = Duration::from_millis(250);

/// How long an answer may take before the connection is given up for a new one.
const ASK_TIMEOUT: Duration = Duration::from_millis(500);

/// The answer to `RpcType::LeaseQuery`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(super) struct LeaseLeft {
    /// How long the answering leader is sure not to fence itself: zero for a
    /// node whose lease does not hold.
    pub(super) millis: u64,
}

/// `leader` holds its lease until `until` at the least.
#[derive(Debug, Clone, Copy)]
pub(super) struct Shown {
    pub(super) leader: NodeId,
    pub(super) until: Instant,
}

/// Asks the leader this node follows for its lease, over a connection of its
/// own.
pub(super) struct Asker {
    pub(super) node_id: NodeId,
    pub(super) raft: Raft,
    pub(super) lease: SharedLeaseState,
    pub(super) client: RaftRpcClient,
}

impl Asker {
    /// The leader to ask and its address; none when this node leads or knows
    /// no leader.
    fn followed(&self) -> Option<(NodeId, SocketAddr)> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let leader = known_leader(&metrics).filter(|leader| *leader != self.node_id)?;
        let node = metrics.membership_config.membership().get_node(&leader)?;
        Some((leader, node.addr.parse().ok()?))
    }

    /// Ask, again and again, until dropped.
    pub(super) async fn run(self) {
        let mut conn = None;
        let mut metrics = self.raft.metrics();
        loop {
            let followed = self.followed();
            if let Some((leader, addr)) = followed {
                // Read before the question leaves, or the answer would prove
                // too much.
                let asked = self.lease.read().now();
                let answer = self.client.call(&mut conn, addr, RpcType::LeaseQuery, &());
                match tokio::time::timeout(ASK_TIMEOUT, answer).await {
                    Ok(Ok(LeaseLeft { millis })) => {
                        let until = asked + Duration::from_millis(millis);
                        self.lease.write().show_leader_lease(leader, until);
                    }
                    Ok(Err(e)) => {
                        tracing::debug!(leader, error = %e, "The leader did not answer for its lease");
                        conn = None;
                    }
                    Err(_) => {
                        tracing::debug!(leader, "The leader's answer for its lease is late");
                        conn = None;
                    }
                }
            }
            // A new leader is asked at once: sessions wait for it.
            let another = async {
                while self.followed() == followed {
                    if metrics.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            };
            if tokio::time::timeout(ASK_INTERVAL, another).await.is_ok() {
                conn = None;
            }
        }
    }
}
