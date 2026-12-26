//! A leader cut off from the standbys its commits wait for.
//!
//! A voter can answer Raft and stream nothing: it is being cloned, its server
//! is down, its disk hangs. It counts for the leader's quorum and for no commit.
//! With one like that a leader keeps its lease and acknowledges nothing, for as
//! long as the others are out of its reach. A standby it does have may reach
//! them.
//!
//! So it hands over to one that does, and stays if none does. Then nobody could
//! acknowledge more, and a hand-over would end the sessions that read, and cut
//! short the clone that would make it better: its source is the leader.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::time::sleep;
use tracing::{debug, warn};

use crate::config::constants::LEADER_YIELD_COOLDOWN_MS;
use crate::governor::network::RaftRpcClient;
use crate::governor::state_machine::NodeId;

/// How long a leader goes without the standbys its commits wait for before it
/// looks for a successor. A connection that died counts as streaming for
/// `PEER_LIVENESS_TIMEOUT` before that, and the election comes after.
pub(super) const PATIENCE: Duration = Duration::from_secs(10);

/// A standby this leader has, and what it takes for it to do better.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Successor {
    pub(super) id: NodeId,
    addr: SocketAddr,
    /// Every set of voters that may elect.
    voter_sets: Vec<BTreeSet<NodeId>>,
    /// It and this leader, which would stream from it.
    sure: BTreeSet<NodeId>,
    /// Who would count too, if it reaches them.
    others: BTreeSet<NodeId>,
}

impl Successor {
    /// `None` if it could not do better whomever it reaches. `idle` answer
    /// `leader` and stream nothing, which they would not do for another.
    pub(super) fn new(
        (id, addr): (NodeId, SocketAddr),
        leader: NodeId,
        voter_sets: &[BTreeSet<NodeId>],
        idle: &BTreeSet<NodeId>,
    ) -> Option<Self> {
        let sure = BTreeSet::from([id, leader]);
        let voters = voter_sets.iter().flatten().copied();
        let others = voters
            .filter(|voter| !sure.contains(voter) && !idle.contains(voter))
            .collect();
        let successor = Self {
            id,
            addr,
            voter_sets: voter_sets.to_vec(),
            sure,
            others,
        };
        successor
            .would_do_better(&successor.others)
            .then_some(successor)
    }

    /// Whether it and the voters that count are a majority. One is elected by
    /// that many, and has the standbys that a commit waits for with it.
    fn would_do_better(&self, reached: &BTreeSet<NodeId>) -> bool {
        let counts = |voter: &&NodeId| {
            self.sure.contains(voter) || self.others.contains(voter) && reached.contains(voter)
        };
        let majority = |set: &BTreeSet<NodeId>| 2 * set.iter().filter(counts).count() > set.len();
        self.voter_sets.iter().all(majority)
    }
}

/// Hand over to the first of `successors` that can do better, asking each when
/// it is its turn. After an attempt this does not end before another may be
/// made.
pub(super) async fn relieve<H: Future<Output = ()>>(
    peers: RaftRpcClient,
    successors: Vec<(Successor, H)>,
) {
    for (successor, hand_over) in successors {
        let reached = peers.who_answers(successor.addr, &successor.others).await;
        let (target, better) = (successor.id, successor.would_do_better(&reached));
        if !better {
            // Once a second for as long as it lasts.
            debug!(
                target,
                ?reached,
                "Commits wait for standbys, and this one has no more either"
            );
            continue;
        }
        warn!(
            target,
            ?reached,
            "Commits wait for standbys that this one has; yielding leadership"
        );
        metrics::counter!("pgbattery_leadership_yields_attempted").increment(1);
        hand_over.await;
        sleep(Duration::from_millis(LEADER_YIELD_COOLDOWN_MS)).await;
        return;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEADER: NodeId = 1;
    const TARGET: (NodeId, SocketAddr) = (
        2,
        SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 5_433),
    );

    /// Whether node 2 takes over from node 1, reaching `reached`.
    fn takes_over(voters: u64, idle: &[NodeId], reached: &[NodeId]) -> bool {
        let idle = idle.iter().copied().collect();
        let successor = Successor::new(TARGET, LEADER, &[(1..=voters).collect()], &idle);
        let reached = reached.iter().copied().collect();
        successor.is_some_and(|successor| successor.would_do_better(&reached))
    }

    #[test]
    fn a_standby_that_reaches_the_missing_ones_takes_over() {
        assert!(takes_over(5, &[3], &[3, 4, 5]));
        assert!(
            takes_over(5, &[3], &[4]),
            "and one is enough with this leader"
        );
        assert!(takes_over(7, &[4], &[3, 5]));
    }

    /// The voter that streams nothing here would stream nothing there.
    #[test]
    fn nobody_takes_over_for_a_voter_that_streams_nothing() {
        assert!(!takes_over(5, &[3], &[3]));
        assert!(!takes_over(5, &[3, 4, 5], &[3, 4, 5]));
    }

    /// A joint membership elects by a majority of each set.
    #[test]
    fn a_successor_needs_every_set_of_voters() {
        let sets = [BTreeSet::from([1, 2, 3]), BTreeSet::from([2, 4, 5, 6, 7])];
        let better = |reached: &[NodeId]| {
            Successor::new(TARGET, LEADER, &sets, &BTreeSet::new())
                .is_some_and(|it| it.would_do_better(&reached.iter().copied().collect()))
        };
        assert!(!better(&[3, 4]));
        assert!(better(&[4, 5]));
    }
}
