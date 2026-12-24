//! Three Raft nodes in one process, over the real transport and vote gate.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver as _;
use parking_lot::RwLock;
use tokio::sync::watch;

use super::SharedLeaseState;
use super::lease::LeaseState;
use super::membership::{admit, promote, remove};
use super::network::{LocalWal, RaftRpcClient, RaftRpcServer};
use super::raft::{FenceState, Governor, Raft, age, known_leader};
use super::state_machine::NodeId;
use super::storage::RedbLogStorage;
use super::voter_change::{Held, VoterChange};
use crate::supervisor::{Supervisor, SupervisorConfig};

type Leadership = openraft::impls::leader_id_adv::LeaderId<u64, NodeId>;

const ELECTION_TIMEOUT_MS: u64 = 300;
const HEARTBEAT_MS: u64 = 50;
const PATIENCE: Duration = Duration::from_secs(10);

struct Node {
    id: NodeId,
    addr: SocketAddr,
    raft: Arc<Raft>,
    lease: SharedLeaseState,
    fence: watch::Receiver<FenceState>,
    shutdown: watch::Sender<bool>,
    _dir: tempfile::TempDir,
}

impl Node {
    /// A node with an empty Raft store and its WAL ending at `wal_end`.
    async fn start(id: NodeId, addr: SocketAddr, wal_end: u32) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let local_wal = Arc::new(stopped_postgres(dir.path(), wal_end));
        // macOS vets a new executable for longer than a vote waits.
        tokio::time::timeout(PATIENCE, async {
            while local_wal.read().await.position().is_none() {}
        })
        .await
        .unwrap();
        let lease = Arc::new(RwLock::new(LeaseState::new()));
        let (fence_tx, fence) = watch::channel(FenceState::unfenced());
        let mut governor = Governor::new(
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
            RaftRpcClient::new(None),
            Arc::clone(&local_wal),
            "blue",
            None,
        )
        .await
        .unwrap();
        let raft = Arc::new(governor.raft().clone());
        let server = RaftRpcServer::new_with_tls(
            addr,
            Arc::clone(&raft),
            local_wal,
            Arc::clone(&lease),
            None,
            shutdown_rx,
        )
        .await
        .unwrap();
        tokio::spawn(server.run());
        tokio::spawn(async move { governor.run().await });
        Self {
            id,
            addr,
            raft,
            lease,
            fence,
            shutdown,
            _dir: dir,
        }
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

    /// Whom this node voted to lead: itself, on the leader.
    fn leadership(&self) -> Leadership {
        *self.raft.metrics().borrow_watched().vote.leader_id()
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

/// A cleanly stopped standby whose WAL ends at `lsn`.
fn stopped_postgres(dir: &Path, lsn: u32) -> LocalWal {
    let data = dir.join("data");
    std::fs::create_dir_all(data.join("global")).unwrap();
    std::fs::write(data.join("PG_VERSION"), "18").unwrap();
    std::fs::write(data.join("global/pg_control"), "").unwrap();
    let controldata = dir.join("pg_controldata");
    std::fs::write(
        &controldata,
        format!(
            "#!/bin/sh\ncat <<'EOF'\n\
             Database cluster state:               shut down in recovery\n\
             Latest checkpoint location:           0/{lsn:X}\n\
             Latest checkpoint's TimeLineID:       1\n\
             Minimum recovery ending location:     0/{lsn:X}\n\
             Min recovery ending loc's timeline:   1\nEOF\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&controldata, std::fs::Permissions::from_mode(0o755)).unwrap();
    let supervisor = Supervisor::new(SupervisorConfig {
        pg_bin_dir: dir.to_path_buf(),
        pg_data_dir: data,
        pg_port: 1,
        pg_user: "postgres".to_string(),
        wal_level: crate::config::WalLevel::Replica,
        node_id: 1,
        pg_auth_mode: crate::config::PgAuthMode::Trust,
        wal_archive_dir: None,
    });
    LocalWal::new(supervisor.fence_session())
}

/// Allow a change as the reconciler does: there is no `PostgreSQL` to ask here.
async fn weighed(change: &VoterChange, by: Leadership) -> Held<'_> {
    let allow = async { change.allow(&change.asked().unwrap()) };
    let (held, ()) = tokio::join!(change.hold(by, BTreeSet::new()), allow);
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

/// A formed cluster of nodes numbered from 1, each with its WAL ending at the
/// given position.
async fn cluster<const N: usize>(wal_ends: [u32; N]) -> Vec<Node> {
    let mut nodes = Vec::new();
    let mut members = BTreeMap::new();
    for (id, wal_end) in (1..).zip(wal_ends) {
        let node = Node::start(id, free_addr().await, wal_end).await;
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

/// The failover tail: the survivor missing WAL campaigns first. It is refused
/// before it can take a term, so the one holding the WAL wins at its first try.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_candidate_missing_wal_never_moves_the_term() {
    let nodes = cluster([0x200, 0x200, 0x100]).await;
    let (leader, mut followers) = led(nodes).await;
    let behind = followers.pop().unwrap();
    let caught_up = followers.pop().unwrap();
    assert_eq!(behind.id, 3, "only a node holding the WAL can have won");
    let term = leader.term();

    caught_up.raft.runtime_config().elect(false);
    leader.kill().await;
    tokio::time::sleep(Duration::from_millis(ELECTION_TIMEOUT_MS * 8)).await;
    assert_eq!(behind.term(), term, "the behind node's own term");
    assert_eq!(caught_up.term(), term, "the voter's term");

    caught_up.raft.runtime_config().elect(true);
    assert_eq!(behind.sees_leader(|id| id != leader.id).await, caught_up.id);
    assert_eq!(caught_up.term(), term + 1);
}

/// A transfer needs no silence: the target leads before any lease runs out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_hands_over_within_a_leader_lease() {
    let (leader, followers) = led(cluster([0x200; 3]).await).await;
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
    let (leader, _followers) = led(cluster([0x200; 3]).await).await;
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
    let (leader, mut followers) = led(cluster([0x200; 3]).await).await;
    let wiped = followers.pop().unwrap();
    wiped.kill().await;

    let change = VoterChange::default();
    let addr = wiped.addr.to_string();
    let held = weighed(&change, leader.leadership()).await;
    admit(&leader.raft, wiped.id, &addr, Some(&held))
        .await
        .unwrap();
    assert!(!leader.voters().contains(&wiped.id));
    let back = Node::start(wiped.id, wiped.addr, 0x200).await;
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
    let (leader, followers) = led(cluster([0x200; 3]).await).await;
    let gone = followers.first().unwrap().id;
    let seen = Arc::clone(&leader.raft.metrics().borrow_watched().membership_config);
    let change = VoterChange::default();
    let earlier = Leadership {
        term: leader.term().saturating_sub(1),
        ..leader.leadership()
    };

    let held = weighed(&change, earlier).await;
    let refused = remove(&leader.raft, gone, &seen, Some(&held)).await;
    assert!(refused.is_err(), "removed on an earlier leader's word");
    assert_eq!(leader.voters().len(), 3);
    drop(held);

    let held = weighed(&change, leader.leadership()).await;
    remove(&leader.raft, gone, &seen, Some(&held))
        .await
        .unwrap();
    assert!(!leader.voters().contains(&gone));
}

/// Of two voters the leader alone holds every committed entry, and without the
/// other it could not commit a demotion either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_of_two_voters_returns_as_the_voter_it_was() {
    let leader = Node::start(1, free_addr().await, 0x200).await;
    let founding = BTreeMap::from([(1, BasicNode::new(leader.addr))]);
    leader.raft.initialize(founding).await.unwrap();
    leader.sees_leader(|id| id == 1).await;
    let addr = free_addr().await;
    let joiner = addr.to_string();
    admit(&leader.raft, 2, &joiner, None).await.unwrap();
    let wiped = Node::start(2, addr, 0x200).await;
    wiped.catches_up_with(&leader).await;
    let change = VoterChange::default();
    let held = weighed(&change, leader.leadership()).await;
    promote(&leader.raft, [2].into(), &held).await.unwrap();
    wiped.kill().await;

    admit(&leader.raft, 2, &joiner, None).await.unwrap();
    assert_eq!(leader.voters(), [1, 2]);
    let back = Node::start(2, addr, 0x200).await;
    back.catches_up_with(&leader).await;
}

/// Promoted together, so one of them dying at that moment cannot take the
/// quorum with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learners_promoted_together_need_only_one_of_them() {
    let leader = Node::start(1, free_addr().await, 0x200).await;
    let founding = BTreeMap::from([(1, BasicNode::new(leader.addr))]);
    leader.raft.initialize(founding).await.unwrap();
    leader.sees_leader(|id| id == 1).await;
    let third = Node::start(3, free_addr().await, 0x200).await;
    let not_running = free_addr().await;
    for (id, addr) in [(2, not_running), (3, third.addr)] {
        let addr = addr.to_string();
        admit(&leader.raft, id, &addr, None).await.unwrap();
    }
    third.catches_up_with(&leader).await;
    let change = VoterChange::default();
    let held = weighed(&change, leader.leadership()).await;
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
    let (leader, mut followers) = led(cluster([0x200; 5]).await).await;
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
    let (leader, mut followers) = led(cluster([0x200; 5]).await).await;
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
    let (leader, mut followers) = led(cluster([0x200; 3]).await).await;
    let isolated = followers.pop().unwrap();
    assert_eq!(isolated.known_leader(), Some(leader.id));
    let term = isolated.term();

    followers.pop().unwrap().kill().await;
    leader.kill().await;
    tokio::time::sleep(super::DEFAULT_LEASE_DURATION + Duration::from_millis(200)).await;
    assert_eq!(isolated.known_leader(), None);
    assert_eq!(isolated.term(), term);
}
