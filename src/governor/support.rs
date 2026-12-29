//! What a voter could do for a primary now: the question that a leader, and
//! whoever might take over from it, ask every voter.
//!
//! Each answers for itself and from what it finds as it is asked. Nothing of it
//! is kept: a disk that hangs, a port cut off and a copy under way say nothing
//! of themselves, and heartbeats go on over all of them.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio::time::timeout;

use super::disk_watch::{NodeDisks, TakesAWrite, takes_a_write};
use super::state_machine::NodeId;
use crate::supervisor::{Holdings, Holds};

/// How long a voter takes to find out anything of itself.
pub(super) const BUDGET: Duration = Duration::from_secs(1);

/// What a voter could do for the primary at an address.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Support {
    /// Nothing: its disks take no write, or it does not reach that `PostgreSQL`.
    None,
    /// It could follow. What it holds says whether it needs a copy for that;
    /// without a word of it, as while its server is down, it does.
    Follows(Option<Holds>),
}

/// A voter that would lead: where its `PostgreSQL` answers, and the Raft of the
/// others it would count on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WouldBe {
    pub postgres: SocketAddr,
    pub others: BTreeMap<NodeId, SocketAddr>,
}

/// Who a voter that would lead could count on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backing {
    /// What it would lead with. `None` if it cannot say, and then cannot lead.
    pub holds: Option<Holds>,
    pub voters: BTreeMap<NodeId, Support>,
}

/// How a node finds out what it could do.
pub trait Means: Send + Sync {
    /// Whether its disks take a write.
    fn takes_a_write(&self) -> BoxFuture<'_, bool>;
    /// Whether it reaches the `PostgreSQL` there.
    fn reaches(&self, postgres: SocketAddr) -> BoxFuture<'_, bool>;
    fn holds(&self) -> BoxFuture<'_, Option<Holds>>;
}

/// What this node could do for the primary at `postgres`, over any link with that
/// `round_trip`.
pub(super) async fn support_for(
    means: &dyn Means,
    postgres: SocketAddr,
    round_trip: Duration,
) -> Support {
    let reaches = timeout(round_trip, means.reaches(postgres));
    let reaches = async { matches!(reaches.await, Ok(true)) };
    let holds = async { timeout(BUDGET, means.holds()).await.ok().flatten() };
    let (writes, reaches, holds) = tokio::join!(means.takes_a_write(), reaches, holds);
    if writes && reaches {
        Support::Follows(holds)
    } else {
        Support::None
    }
}

/// Whether anything answers there. One that refuses does: its server is down, as
/// while its directory is rewound, and comes up once it leads.
async fn is_reached(postgres: SocketAddr) -> bool {
    match TcpStream::connect(postgres).await {
        Ok(_) => true,
        Err(e) => e.kind() == std::io::ErrorKind::ConnectionRefused,
    }
}

/// The means of a node with a real server.
pub(crate) struct NodeMeans {
    disks: TakesAWrite,
    holdings: Holdings,
}

impl NodeMeans {
    pub(crate) fn new(disks: NodeDisks, holdings: Holdings) -> Self {
        let disks = takes_a_write(disks);
        Self { disks, holdings }
    }
}

impl Means for NodeMeans {
    fn takes_a_write(&self) -> BoxFuture<'_, bool> {
        (self.disks)()
    }

    fn reaches(&self, postgres: SocketAddr) -> BoxFuture<'_, bool> {
        Box::pin(is_reached(postgres))
    }

    fn holds(&self) -> BoxFuture<'_, Option<Holds>> {
        Box::pin(self.holdings.now())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
pub(super) mod tests {
    use std::future::{pending, ready};

    use super::*;

    /// A node whose means hang or say no.
    pub(in crate::governor) struct Fake {
        pub writes: bool,
        /// `None` if the connection hangs.
        pub reaches: Option<bool>,
        /// Its server does not answer.
        pub hangs: bool,
    }

    impl Means for Fake {
        fn takes_a_write(&self) -> BoxFuture<'_, bool> {
            Box::pin(ready(self.writes))
        }

        fn reaches(&self, _: SocketAddr) -> BoxFuture<'_, bool> {
            match self.reaches {
                Some(reaches) => Box::pin(ready(reaches)),
                None => Box::pin(pending()),
            }
        }

        fn holds(&self) -> BoxFuture<'_, Option<Holds>> {
            if self.hangs {
                Box::pin(pending())
            } else {
                Box::pin(ready(None))
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_supports_whom_it_reaches_if_its_disks_take_a_write() {
        let postgres = SocketAddr::from(([127, 0, 0, 1], 5_434));
        for (writes, reaches, hangs, follows) in [
            (true, Some(true), false, true),
            (true, Some(true), true, true),
            (false, Some(true), false, false),
            (true, Some(false), false, false),
            (true, None, false, false),
        ] {
            let node = Fake {
                writes,
                reaches,
                hangs,
            };
            let support = support_for(&node, postgres, BUDGET).await;
            assert_eq!(support == Support::Follows(None), follows, "{support:?}");
        }
    }

    #[tokio::test]
    async fn a_server_that_is_down_is_reached() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let there = listener.local_addr().unwrap();
        assert!(is_reached(there).await);
        drop(listener);
        assert!(is_reached(there).await);
    }
}
