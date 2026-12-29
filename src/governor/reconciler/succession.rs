//! Whom a leader hands over to when it can acknowledge nothing.
//!
//! It lacks a primary, or the standbys its commits wait for. A voter can answer
//! Raft and confirm no commit: it is being cloned, its server is down, its disk
//! hangs. The leader keeps its lease by it for as long as that lasts. Or it is
//! answered too late for its lease and soon enough for Raft, and writes close
//! as soon as they open.
//!
//! One rule, whatever the reason: it hands over to a voter that would have the
//! standbys a commit needs, and stays if none would. A hand-over that brings
//! none ends the sessions that read, and cuts short the clone that would bring
//! one: its source is the leader.
//!
//! Leader and candidate ask the other voters the same question: could you
//! confirm a commit now? With a question each, a voter could count for one of
//! the two alone, and leadership would go round for as long as that lasts.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use tokio::time::sleep;
use tracing::{debug, warn};

use crate::governor::network::RaftRpcClient;
use crate::governor::state_machine::NodeId;

/// How long a leader goes without the standbys its commits wait for before it
/// looks for a successor. A connection that died counts as streaming for
/// `PEER_LIVENESS_TIMEOUT` before that, and the election comes after.
pub(super) const WITHOUT_STANDBYS: Duration = Duration::from_secs(10);

/// How long it goes without a primary: longer than any promotion takes. One
/// whose server does not start promotes nothing, and does not wait.
pub(super) const WITHOUT_PRIMARY: Duration = Duration::from_mins(1);

/// How long it goes without a steady lease (`LeaseState::unsteady_for`): longer
/// than one lapse takes to be made up for.
pub(super) const UNSTEADY: Duration = Duration::from_secs(15);

/// How long after an attempt the next one is made. A voter that could not take
/// over a moment ago usually still cannot.
const PAUSE: Duration = Duration::from_secs(15);

/// What a leader knows as it looks for a successor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Succession {
    pub(super) leader: NodeId,
    /// Every set of voters that may elect.
    pub(super) voter_sets: Vec<BTreeSet<NodeId>>,
    /// The other voters, and where their Raft answers.
    pub(super) others: BTreeMap<NodeId, SocketAddr>,
    /// Who streams from this leader. `None` if nobody can: it has no primary.
    pub(super) streaming: Option<BTreeSet<NodeId>>,
    /// Whether this leader keeps its lease. The link that is too slow for that
    /// is as slow for what it would confirm to a successor.
    pub(super) steady: bool,
    /// Who has a damaged page or may have, if this leader hands over for its own.
    /// They confirm commits as any other. For want of standbys one may lead.
    pub(super) damaged: BTreeSet<NodeId>,
    /// Whether this leader lacks the standbys its commits wait for.
    pub(super) waits: bool,
}

impl Succession {
    /// Who may take over. Of a primary only a standby has all it wrote.
    pub(super) fn candidates(&self) -> Vec<NodeId> {
        let others = self.others.keys().copied();
        let may = |id: &NodeId| self.does_its_part(*id) && !self.damaged.contains(id);
        others.filter(may).collect()
    }

    /// Whether `voter` streams from this leader, if anybody can.
    fn does_its_part(&self, voter: NodeId) -> bool {
        let streaming = self.streaming.as_ref();
        streaming.is_none_or(|streaming| streaming.contains(&voter))
    }

    /// Whether `candidate` would have a majority that confirms its commits.
    /// `here` could confirm one now as this leader reaches them, and `there` as
    /// the candidate does.
    ///
    /// This leader counts if it is steady: it has all the candidate has, or is
    /// cloned from it. One that could confirm and does not stream here is busy,
    /// with a clone or with WAL it has yet to replay, and would be there too.
    ///
    /// From a leader that has a damaged page and lacks standbys itself any good
    /// one does better: a node that has to be cloned can be, from there alone.
    fn does_better(
        &self,
        candidate: NodeId,
        here: &BTreeSet<NodeId>,
        there: &BTreeSet<NodeId>,
    ) -> bool {
        let busy = |voter: &NodeId| here.contains(voter) && !self.does_its_part(*voter);
        let counts = |voter: &&NodeId| match **voter {
            id if id == candidate => true,
            id if id == self.leader => self.steady,
            _ => there.contains(voter) && !busy(voter),
        };
        let majority = |set: &BTreeSet<NodeId>| 2 * set.iter().filter(counts).count() > set.len();
        let nobody_is_cloned_here = self.waits && !self.damaged.is_empty();
        nobody_is_cloned_here || self.voter_sets.iter().all(majority)
    }
}

/// Hand over to the first candidate that does better, by its future in
/// `attempts`, which says whether it took over. After an attempt this ends only
/// once another may be made.
pub(super) async fn look_for_one<F: Future<Output = bool>>(
    peers: RaftRpcClient,
    succession: Succession,
    attempts: Vec<(NodeId, F)>,
) {
    let here = peers.who_could_confirm(&succession.others).await;
    let mut tried = false;
    for (candidate, take_over) in attempts {
        let mut voters = succession.others.clone();
        let Some(addr) = voters.remove(&candidate) else {
            continue;
        };
        let there = peers.who_could_confirm_to(addr, &voters).await;
        let better = there.as_ref();
        if !better.is_some_and(|there| succession.does_better(candidate, &here, there)) {
            // Once a second for as long as it lasts.
            debug!(candidate, ?here, ?there, "Would confirm no more commits");
            continue;
        }
        warn!(
            candidate,
            ?here,
            ?there,
            primary = succession.streaming.is_some(),
            damaged = ?succession.damaged,
            "This leader can acknowledge nothing or has a damaged page, and a voter does better; \
             yielding leadership"
        );
        metrics::counter!("pgbattery_leadership_yields_attempted").increment(1);
        tried = true;
        if take_over.await {
            break;
        }
    }
    if tried {
        sleep(PAUSE).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEADER: NodeId = 1;

    /// Node 1 leads `voters`, of which some stream from it.
    fn led_by_1(voters: u64, streaming: Option<&[NodeId]>) -> Succession {
        let addr = SocketAddr::from(([127, 0, 0, 1], 5_433));
        Succession {
            leader: LEADER,
            voter_sets: vec![(1..=voters).collect()],
            others: (2..=voters).map(|id| (id, addr)).collect(),
            streaming: streaming.map(|ids| ids.iter().copied().collect()),
            steady: true,
            damaged: BTreeSet::new(),
            waits: false,
        }
    }

    fn does_better(it: &Succession, id: NodeId, here: &[NodeId], there: &[NodeId]) -> bool {
        let set = |ids: &[NodeId]| ids.iter().copied().collect();
        it.does_better(id, &set(here), &set(there))
    }

    #[test]
    fn a_standby_that_reaches_the_missing_ones_takes_over() {
        // Node 3 is being cloned, and nodes 4 and 5 are out of reach.
        let five = led_by_1(5, Some(&[2]));
        assert_eq!(five.candidates(), [2]);
        assert!(does_better(&five, 2, &[2, 3], &[3, 4, 5]));
        assert!(
            does_better(&five, 2, &[2, 3], &[4]),
            "and one is enough with this leader"
        );
    }

    /// One that is busy here would be there, and one whose disk hangs says to
    /// neither that it could confirm a commit.
    #[test]
    fn nobody_takes_over_for_a_voter_that_confirms_nothing() {
        let five = led_by_1(5, Some(&[2]));
        assert!(!does_better(&five, 2, &[2, 3], &[3]));
        assert!(!does_better(&five, 2, &[2, 3, 4, 5], &[3, 4, 5]));
        assert!(!does_better(&five, 2, &[2], &[]));
    }

    /// Nobody streams from a leader without a primary, so nobody is busy, and
    /// each of the others may take over.
    #[test]
    fn any_voter_that_has_a_majority_takes_over_from_one_without_a_primary() {
        let three = led_by_1(3, None);
        assert_eq!(three.candidates(), [2, 3]);
        assert!(does_better(&three, 2, &[2, 3], &[]), "with this leader");
        let five = led_by_1(5, None);
        assert!(does_better(&five, 2, &[2, 3], &[3]));
        assert!(!does_better(&five, 2, &[2, 3], &[]));
    }

    /// Node 3 streams from it over a slow link, and node 2 is out of its reach.
    /// With this leader alone node 3 would be as slow.
    #[test]
    fn a_leader_that_does_not_keep_its_lease_counts_for_nobody() {
        let mut three = led_by_1(3, Some(&[3]));
        assert!(does_better(&three, 3, &[3], &[]));
        three.steady = false;
        assert!(!does_better(&three, 3, &[3], &[]));
        assert!(does_better(&three, 3, &[3], &[2]));
    }

    /// Node 2 has a damaged page as well. It does not lead for it, and confirms
    /// what node 3 writes.
    #[test]
    fn who_has_a_damaged_page_confirms_and_does_not_lead_for_one() {
        let mut three = led_by_1(3, Some(&[2, 3]));
        three.damaged = BTreeSet::from([1, 2]);
        assert_eq!(three.candidates(), [3]);
        three.steady = false;
        assert!(does_better(&three, 3, &[2, 3], &[2]));
    }

    /// Nodes 4 and 5 are dead, and node 3 has to be cloned: from node 1, which has
    /// a damaged page, it never can be.
    #[test]
    fn a_damaged_leader_without_its_standbys_makes_way_for_any_good_one() {
        let mut five = led_by_1(5, Some(&[2]));
        assert!(!does_better(&five, 2, &[2, 3], &[3]));
        five.damaged = BTreeSet::from([1]);
        assert!(!does_better(&five, 2, &[2, 3], &[3]), "it serves as it is");
        five.waits = true;
        assert!(does_better(&five, 2, &[2, 3], &[3]));
    }

    /// A joint membership elects by a majority of each set.
    #[test]
    fn a_successor_needs_every_set_of_voters() {
        let mut joint = led_by_1(7, Some(&[2]));
        joint.voter_sets = vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([2, 4, 5, 6, 7])];
        assert!(!does_better(&joint, 2, &[2], &[3, 4]));
        assert!(does_better(&joint, 2, &[2], &[4, 5]));
    }
}
