//! Three Raft nodes in one process, over the real transport.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver as _;
use parking_lot::RwLock;
use tokio::sync::watch;

use super::SharedLeaseState;
use super::lease::LeaseState;
use super::membership::{admit, promote, remove};
use super::network::{RaftRpcClient, RaftRpcServer, RpcService};
use super::propose::commit_genesis_level;
use super::raft::{FenceState, Governor, Raft, age, answering, known_leader};
use super::state_machine::{ClusterState, FEATURE_LEVEL, NodeId};
use super::storage::RedbLogStorage;
use super::support::tests::Fake;
use super::voter_change::{Held, VoterChange};

const ELECTION_TIMEOUT_MS: u64 = 300;
const HEARTBEAT_MS: u64 = 50;
const PATIENCE: Duration = Duration::from_secs(10);

struct Node {
    id: NodeId,
    addr: SocketAddr,
    raft: Arc<Raft>,
    state: Arc<RwLock<ClusterState>>,
    lease: SharedLeaseState,
    fence: watch::Receiver<FenceState>,
    shutdown: watch::Sender<bool>,
    _dir: tempfile::TempDir,
}

impl Node {
    /// A node with an empty Raft store.
    async fn start(id: NodeId, addr: SocketAddr) -> Self {
        let (node, mut governor) = Self::before_it_governs(id, addr).await;
        tokio::spawn(async move { governor.run().await });
        node
    }

    /// Its Raft runs, and its governor has yet to.
    async fn before_it_governs(id: NodeId, addr: SocketAddr) -> (Self, Governor) {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let lease = Arc::new(RwLock::new(LeaseState::new()));
        let (fence_tx, fence) = watch::channel(FenceState::unfenced());
        let peers = RaftRpcClient::new(None, ELECTION_TIMEOUT_MS);
        let governor = Governor::new(
            id,
            addr,
            addr,
            addr,
            addr,
            Vec::new(),
            RedbLogStorage::new(dir.path().join("raft.db")).unwrap(),
            watch::channel(None).0,
            fence_tx,
            shutdown_rx.clone(),
            ELECTION_TIMEOUT_MS,
            HEARTBEAT_MS,
            Arc::clone(&lease),
            peers.clone(),
            "blue",
            None,
        )
        .await
        .unwrap();
        let raft = Arc::new(governor.raft().clone());
        let state = governor.cluster_state_ref();
        let service = RpcService {
            raft: Arc::clone(&raft),
            following: Arc::default(),
            lease: Arc::clone(&lease),
            peers,
            means: Box::new(Fake {
                writes: true,
                reaches: Some(true),
                hangs: false,
            }),
        };
        let server = RaftRpcServer::new_with_tls(addr, service, None, shutdown_rx);
        tokio::spawn(server.await.unwrap().run());
        let node = Self {
            id,
            addr,
            raft,
            state,
            lease,
            fence,
            shutdown,
            _dir: dir,
        };
        (node, governor)
    }

    /// Wait until this node has applied everything `leader` has in its log.
    async fn catches_up_with(&self, leader: &Self) {
        let end = leader.raft.metrics().borrow_watched().last_log_index;
        self.raft
            .wait(Some(PATIENCE))
            .applied_index_at_least(end, "the leader's log")
            .await
            .unwrap();
    }

    fn voters(&self) -> Vec<NodeId> {
        let metrics = self.raft.metrics();
        let membership = Arc::clone(&metrics.borrow_watched().membership_config);
        membership.voter_ids().collect()
    }

    fn term(&self) -> u64 {
        self.raft.metrics().borrow_watched().current_term
    }

    fn known_leader(&self) -> Option<NodeId> {
        known_leader(&self.raft.metrics().borrow_watched())
    }

    async fn sees_leader(&self, wanted: impl Fn(NodeId) -> bool + Send + Sync) -> NodeId {
        self.raft
            .wait(Some(PATIENCE))
            .metrics(|m| m.current_leader.is_some_and(&wanted), "a leader")
            .await
            .unwrap()
            .current_leader
            .unwrap()
    }

    /// Stop this node: no core and no RPC server.
    async fn kill(&self) {
        self.shutdown.send(true).unwrap();
        self.raft.shutdown().await.unwrap();
    }
}

/// Allow a change as the reconciler does: there is no `PostgreSQL` to ask here.
async fn weighed(change: &VoterChange, term: u64) -> Held<'_> {
    let allow = async { change.allow(&change.asked().unwrap()) };
    let (held, ()) = tokio::join!(change.hold(term, BTreeSet::new(), false), allow);
    held.unwrap()
}

async fn eventually(holds: impl Fn() -> bool + Send + Sync) {
    tokio::time::timeout(PATIENCE, async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

async fn free_addr() -> SocketAddr {
    tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
}

/// A formed cluster of nodes numbered from 1.
async fn cluster(size: NodeId) -> Vec<Node> {
    let mut nodes = Vec::new();
    let mut members = BTreeMap::new();
    for id in 1..=size {
        let node = Node::start(id, free_addr().await).await;
        members.insert(id, BasicNode::new(node.addr));
        nodes.push(node);
    }
    nodes
        .first()
        .unwrap()
        .raft
        .initialize(members)
        .await
        .unwrap();
    nodes
}

/// `(leader, followers)`, once every node has applied the leader's first entry
/// and with it the founding membership.
async fn led(nodes: Vec<Node>) -> (Node, Vec<Node>) {
    let leader = nodes.first().unwrap().sees_leader(|_| true).await;
    for node in &nodes {
        node.raft
            .wait(Some(PATIENCE))
            .applied_index_at_least(Some(1), "the leader's first entry")
            .await
            .unwrap();
    }
    let (mut leaders, followers): (Vec<_>, Vec<_>) =
        nodes.into_iter().partition(|node| node.id == leader);
    (leaders.pop().unwrap(), followers)
}

/// Its founder may look before the cluster is there to see, and does so before
/// it governs. At level 0 it would refuse everybody who joins, for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_cluster_can_take_others_in() {
    let (node, _governor) = Node::before_it_governs(1, free_addr().await).await;
    let alone = BTreeMap::from([(1, BasicNode::new(node.addr))]);
    // Polled in this order, so it looks first.
    let founded = async {
        tokio::join!(
            commit_genesis_level(&node.raft, &node.state, 1),
            node.raft.initialize(alone)
        )
    };
    let (set, founded) = tokio::time::timeout(PATIENCE, founded).await.unwrap();
    founded.unwrap();
    set.unwrap();
    assert_eq!(node.state.read().feature_level, FEATURE_LEVEL);
}

/// What the others support, one member does not know.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_of_several_members_raises_no_level() {
    let (leader, _followers) = led(cluster(3).await).await;
    let looks = commit_genesis_level(&leader.raft, &leader.state, leader.id);
    let looked = tokio::time::timeout(PATIENCE, looks).await;
    looked.unwrap().unwrap();
    assert_eq!(leader.state.read().feature_level, 0);
}

/// A transfer needs no silence: the target leads before any lease runs out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_hands_over_within_a_leader_lease() {
    let (leader, followers) = led(cluster(3).await).await;
    let target = followers.last().unwrap();
    let term = leader.term();

    let asked = tokio::time::Instant::now();
    leader
        .raft
        .trigger()
        .transfer_leader(target.id)
        .await
        .unwrap();
    assert_eq!(leader.sees_leader(|id| id != leader.id).await, target.id);
    let took = asked.elapsed();
    assert_eq!(target.term(), term + 1);
    assert!(
        took < Duration::from_millis(ELECTION_TIMEOUT_MS * 2),
        "took {took:?}"
    );
}

/// A joiner starts Raft only once its join is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_is_answered_before_the_new_node_runs() {
    let (leader, _followers) = led(cluster(3).await).await;
    let not_running = free_addr().await.to_string();
    let join = admit(&leader.raft, 4, &not_running, None);
    tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .unwrap()
        .unwrap();
}

/// Its Raft store lost, a voter must not go on being counted for a log it no
/// longer holds: the next node to fail would leave nothing able to commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_that_lost_its_log_holds_it_again_before_it_votes() {
    let (leader, mut followers) = led(cluster(3).await).await;
    let wiped = followers.pop().unwrap();
    wiped.kill().await;

    let change = VoterChange::default();
    let addr = wiped.addr.to_string();
    let held = weighed(&change, leader.term()).await;
    admit(&leader.raft, wiped.id, &addr, Some(&held))
        .await
        .unwrap();
    assert!(!leader.voters().contains(&wiped.id));
    let back = Node::start(wiped.id, wiped.addr).await;
    back.catches_up_with(&leader).await;
    promote(&leader.raft, [wiped.id].into(), &held)
        .await
        .unwrap();

    followers.pop().unwrap().kill().await;
    let newcomer = free_addr().await.to_string();
    let commit = admit(&leader.raft, 4, &newcomer, None);
    tokio::time::timeout(PATIENCE, commit)
        .await
        .unwrap()
        .unwrap();
}

/// Leadership lost and won again is another one: in between, another leader
/// may have acknowledged writes that nobody weighed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_weighed_under_an_earlier_leadership_is_not_made() {
    let (leader, followers) = led(cluster(3).await).await;
    let gone = followers.first().unwrap().id;
    let seen = Arc::clone(&leader.raft.metrics().borrow_watched().membership_config);
    let change = VoterChange::default();

    let held = weighed(&change, leader.term().saturating_sub(1)).await;
    let refused = remove(&leader.raft, gone, &seen, Some(&held)).await;
    assert!(refused.is_err(), "removed on an earlier leader's word");
    assert_eq!(leader.voters().len(), 3);
    drop(held);

    let held = weighed(&change, leader.term()).await;
    remove(&leader.raft, gone, &seen, Some(&held))
        .await
        .unwrap();
    assert!(!leader.voters().contains(&gone));
}

/// Why `VoterWatch::answer` asks who answers: with one of three voters dead, the
/// removal of the live one does not commit and ends the leader's quorum.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_to_voters_that_do_not_answer_takes_the_quorum_along() {
    let (leader, mut followers) = led(cluster(3).await).await;
    let (dead, live) = (followers.pop().unwrap(), followers.pop().unwrap());
    let answering = || answering(&leader.raft.metrics().borrow_watched());
    eventually(|| answering() == [1, 2, 3].into()).await;
    dead.kill().await;
    eventually(|| answering() == [leader.id, live.id].into()).await;
    eventually(|| leader.lease.read().is_valid()).await;

    let seen = Arc::clone(&leader.raft.metrics().borrow_watched().membership_config);
    let change = VoterChange::default();
    let held = weighed(&change, leader.term()).await;
    tokio::select! {
        removed = remove(&leader.raft, live.id, &seen, Some(&held)) => panic!("{removed:?}"),
        () = eventually(|| !leader.lease.read().is_valid()) => {}
    }
    assert!(!answering().contains(&dead.id));
}

/// Of two voters the leader alone holds every committed entry, and without the
/// other it could not commit a demotion either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_of_two_voters_returns_as_the_voter_it_was() {
    let leader = Node::start(1, free_addr().await).await;
    let founding = BTreeMap::from([(1, BasicNode::new(leader.addr))]);
    leader.raft.initialize(founding).await.unwrap();
    leader.sees_leader(|id| id == 1).await;
    let addr = free_addr().await;
    let joiner = addr.to_string();
    admit(&leader.raft, 2, &joiner, None).await.unwrap();
    let wiped = Node::start(2, addr).await;
    wiped.catches_up_with(&leader).await;
    let change = VoterChange::default();
    let held = weighed(&change, leader.term()).await;
    promote(&leader.raft, [2].into(), &held).await.unwrap();
    wiped.kill().await;

    admit(&leader.raft, 2, &joiner, None).await.unwrap();
    assert_eq!(leader.voters(), [1, 2]);
    let back = Node::start(2, addr).await;
    back.catches_up_with(&leader).await;
}

/// Promoted together, so one of them dying at that moment cannot take the
/// quorum with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learners_promoted_together_need_only_one_of_them() {
    let leader = Node::start(1, free_addr().await).await;
    let founding = BTreeMap::from([(1, BasicNode::new(leader.addr))]);
    leader.raft.initialize(founding).await.unwrap();
    leader.sees_leader(|id| id == 1).await;
    let third = Node::start(3, free_addr().await).await;
    let not_running = free_addr().await;
    for (id, addr) in [(2, not_running), (3, third.addr)] {
        let addr = addr.to_string();
        admit(&leader.raft, id, &addr, None).await.unwrap();
    }
    third.catches_up_with(&leader).await;
    let change = VoterChange::default();
    let held = weighed(&change, leader.term()).await;
    let promoted = promote(&leader.raft, [2, 3].into(), &held);
    tokio::time::timeout(PATIENCE, promoted)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(leader.voters(), [1, 2, 3]);
}

/// Of five nodes, a leader and one follower can be cut off together. The
/// follower goes on hearing from the leader, whose lease is gone and whose
/// `PostgreSQL` still answers reads: a new leader's writes would be missing
/// from them. Killing the other three leaves the two as a partition would.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_stops_relaying_to_a_leader_without_a_quorum() {
    let (leader, mut followers) = led(cluster(5).await).await;
    let mut kept = followers.pop().unwrap();
    eventually(|| kept.known_leader() == Some(leader.id) && leader.lease.read().is_valid()).await;
    assert!(!kept.lease.read().relays(), "its writes have yet to open");
    {
        let mut lease = leader.lease.write();
        let exposures = lease.exposures();
        lease.saw_writes_open(exposures);
    }
    eventually(|| kept.lease.read().relays()).await;
    tokio::time::timeout(PATIENCE, kept.fence.wait_for(|fence| !fence.fenced))
        .await
        .unwrap()
        .unwrap();

    for lost in &followers {
        lost.kill().await;
    }
    eventually(|| !leader.lease.read().is_valid()).await;
    assert!(
        !kept.lease.read().relays(),
        "the leader's fence is up and its follower still relays to it"
    );
    tokio::time::timeout(PATIENCE, kept.fence.wait_for(|fence| fence.fenced))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept.known_leader(), Some(leader.id), "it hears from it yet");
}

/// A voter neither votes nor campaigns while it hears its leader. Of five
/// nodes, the three that lost the leader may need the one that did not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_no_quorum_answers_falls_silent() {
    let (leader, mut followers) = led(cluster(5).await).await;
    let kept = followers.pop().unwrap();
    for lost in &followers {
        lost.kill().await;
    }
    let vote_lease = Duration::from_millis(ELECTION_TIMEOUT_MS * 2);
    eventually(|| {
        let heard = kept.raft.metrics().borrow_watched().last_leader_contact;
        age(heard).is_some_and(|age| age > vote_lease)
    })
    .await;
    assert_eq!(leader.term(), kept.term(), "nobody was elected meanwhile");
}

/// An isolated follower never sees a new term, and openraft goes on naming the
/// leader it lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_isolated_follower_forgets_its_leader_and_keeps_its_term() {
    let (leader, mut followers) = led(cluster(3).await).await;
    let isolated = followers.pop().unwrap();
    assert_eq!(isolated.known_leader(), Some(leader.id));
    let term = isolated.term();

    followers.pop().unwrap().kill().await;
    leader.kill().await;
    eventually(|| isolated.known_leader().is_none()).await;
    assert_eq!(isolated.term(), term);
}
