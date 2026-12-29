//! How a node that starts finds its place: back in the cluster its Raft store
//! names, taken in by one that runs, or founding its own.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};

use crate::cluster::MemberRole;
use crate::governor::state_machine::NodeId;
use crate::observability::management_api::MemberInfo;

pub(crate) mod http;

/// How long a node that starts waits for one peer to answer a question. It may
/// be the leader that the others wait for this node to replace.
const PATIENCE: Duration = Duration::from_secs(3);

/// Between two rounds of asking for a leader, and how many of them pass each time
/// before the log says what is wrong.
const RETRY: Duration = Duration::from_secs(2);
const SAYS_SO_EVERY: u32 = 15;

/// How this process came to run the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    /// Founds a cluster by itself if no peer lists this node.
    Bootstrap,
    Resume,
    /// The leader has just taken this node in with an empty log, or an operator
    /// vouches that it may vote with one.
    Joined,
}

/// What `pgbattery join` was told.
#[derive(Debug, Clone, Default)]
pub struct JoinOptions {
    /// The management address of a member.
    pub peer: String,
    /// Have the leader promote this node once it is caught up.
    pub voter: bool,
    /// An operator vouches that `peer` and this node, which lost its Raft log,
    /// are all the voters there are.
    pub one_of_two: bool,
    /// And that whoever else the peer lists is gone for good, with what only
    /// that node holds.
    pub accept_write_loss: bool,
}

/// What a node says that is in no cluster yet, and has no database for one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Blank {
    pub(crate) node_id: NodeId,
    /// Who is to found the cluster, by its configuration: the lowest id.
    pub(crate) founder: NodeId,
}

/// What a starting node asks of the members already running. A peer is named by
/// its management address.
pub(crate) trait Peers: Sync {
    /// Which node `peer` is.
    fn id(&self, peer: &str) -> impl Future<Output = Result<NodeId>> + Send;

    /// The members of the cluster `peer` is in, as that peer knows them.
    fn members(&self, peer: &str) -> impl Future<Output = Result<Vec<MemberInfo>>> + Send;

    /// The leader's address, as `peer` knows it. Knowing none is an error.
    fn leader(&self, peer: &str) -> impl Future<Output = Result<String>> + Send;

    /// The `PostgreSQL` lineage `peer` holds, `None` when it does not say.
    fn lineage(&self, peer: &str) -> impl Future<Output = Option<u64>> + Send;

    /// Ask the leader to take this node in. It fills its Raft log.
    fn register(&self, leader: &str, voter: bool) -> impl Future<Output = Result<()>> + Send;

    /// What `peer` says if it is in no cluster either.
    fn blank(&self, peer: &str) -> impl Future<Output = Option<Blank>> + Send;

    /// Say `blank` to whoever asks, until dropped. It ends only if it cannot.
    fn say_blank(&self, blank: Blank) -> impl Future<Output = anyhow::Error> + Send;
}

/// What this node's disks hold from before it started.
pub(crate) trait Remains: Sync {
    /// Whether the Raft store says what cluster this node is in. A store
    /// without a membership is as good as none.
    fn has_raft_membership(&self) -> Result<bool>;

    fn data_dir(&self) -> &Path;

    fn holds_database(&self) -> Result<bool>;

    /// The database's lineage, `None` when there is none or it cannot be read.
    fn lineage(&self) -> impl Future<Output = Option<u64>> + Send;
}

/// `pgbattery join`: resume with the Raft log this node has, or have the
/// leader take it in with none.
///
/// A log is never dropped. The others may need this node's vote with it, and if
/// they removed the node, Raft overwrites what they did not commit.
///
/// The leader may be known to the peer it is `told` to join through, or to one
/// of the `others` its configuration names.
///
/// Whatever database there is stays. It may be the last to hold an acknowledged
/// write: the reconciler goes on from it, rewinds it or replaces it, once a
/// leader has opened, as for any node that comes back.
///
/// # Errors
/// The leader did not take this node in, its database is not shown to be the
/// cluster's, or the peer's list contradicts the operator who vouches for it.
pub(crate) async fn join(
    peers: &impl Peers,
    remains: &impl Remains,
    node_id: NodeId,
    told: &JoinOptions,
    others: &[String],
) -> Result<Start> {
    let peer = told.peer.as_str();
    if remains.has_raft_membership()? {
        // One that was removed loses every pre-vote, so it does no harm until
        // then.
        if let Err(e) = ask_back_in(peers, remains, node_id, told).await {
            warn!(
                node_id,
                error = %e,
                "Resuming, though no leader confirms that this node is a member. If it was \
                 removed, start it again once there is a leader."
            );
        }
        return Ok(Start::Resume);
    }

    info!(node_id, %peer, "Starting pgbattery join process");
    let named = Some(peer);
    if told.one_of_two && leader_by(peers, named, others, node_id).await.is_none() {
        check_one_of_two(peers, node_id, told, others).await?;
        refuse_foreign_database(remains, peers.lineage(peer).await).await?;
        warn!(node_id, %peer, "Returning without a leader's word, on an operator's");
        return Ok(Start::Joined);
    }
    let leader = wait_for_leader(peers, named, others, node_id).await;
    let leader_lineage = peers.lineage(&leader).await;
    refuse_foreign_database(remains, leader_lineage).await?;
    peers.register(&leader, told.voter).await?;
    Ok(Start::Joined)
}

/// Have the leader that the peer names take this node in again if it does not
/// list it: it was removed. And have it note that a learner is to vote, which the
/// node may not have asked for when it was taken in.
async fn ask_back_in(
    peers: &impl Peers,
    remains: &impl Remains,
    node_id: NodeId,
    told: &JoinOptions,
) -> Result<()> {
    let leader = tokio::time::timeout(PATIENCE, peers.leader(&told.peer)).await??;
    let members = listing(peers, &leader).await?;
    let listed = members.iter().find(|m| m.node_id == node_id);
    if listed.is_some_and(|m| m.role == MemberRole::Voter || !told.voter) {
        return Ok(());
    }
    // The real cluster is still out there, and this node is still in it.
    anyhow::ensure!(
        speaks_for_our_cluster(peers, remains, &leader).await,
        "{leader} leads a different cluster"
    );
    refuse_foreign_database(remains, peers.lineage(&leader).await).await?;
    peers.register(&leader, told.voter).await
}

/// The leader, by the peer an operator `named` or by one of the `others` that
/// lists this node. One that does not may have founded a cluster of its own
/// under a member's id.
async fn leader_by(
    peers: &impl Peers,
    named: Option<&str>,
    others: &[String],
    node_id: NodeId,
) -> Option<String> {
    for addr in named.into_iter().chain(others.iter().map(String::as_str)) {
        if named != Some(addr) && !lists(peers, addr, node_id).await {
            continue;
        }
        if let Ok(Ok(leader)) = tokio::time::timeout(PATIENCE, peers.leader(addr)).await {
            return Some(leader);
        }
    }
    None
}

async fn wait_for_leader(
    peers: &impl Peers,
    named: Option<&str>,
    others: &[String],
    node_id: NodeId,
) -> String {
    let mut rounds = 0u32;
    loop {
        if let Some(leader) = leader_by(peers, named, others, node_id).await {
            return leader;
        }
        rounds = rounds.wrapping_add(1);
        // The nodes of a new cluster start at once, and the founder takes a while.
        if rounds == 1 {
            info!(node_id, ?named, ?others, "Waiting for a leader");
        }
        if rounds.is_multiple_of(SAYS_SO_EVERY) {
            warn!(
                ?named,
                ?others,
                "No leader takes node {node_id} in, and without its Raft log it may not vote \
                 before one does. It goes on asking. If only two nodes vote, the other one cannot \
                 lead without this one, and an operator has to vouch for it. First make sure of what \
                 no list shows: since the other voter last heard from this node, was it removed, or \
                 was anybody added or promoted? If neither, and if the other voter has its data, \
                 start this node once with `pgbattery join --peer <the other voter> --node-id \
                 {node_id} --one-of-two`."
            );
        }
        tokio::time::sleep(RETRY).await;
    }
}

/// Whether anybody contradicts the operator who vouches that there are only the
/// two voters, this node and the one it is told of.
///
/// The other voter's list proves nothing. This node may have led on without its
/// hearing of it, with a third one that is the last to hold what was
/// acknowledged since. That one has it in its own log, so all are asked, and a
/// learner of the other voter has to answer.
async fn check_one_of_two(
    peers: &impl Peers,
    node_id: NodeId,
    told: &JoinOptions,
    others: &[String],
) -> Result<()> {
    let peer = &told.peer;
    let (other, voters, learners) = views(peers, peer).await?;
    anyhow::ensure!(
        other != node_id && voters == BTreeSet::from([node_id, other]),
        "--one-of-two is for two voters, with the other one as the peer. {peer} is node {other} \
         and lists the voters {voters:?}; this is node {node_id}."
    );
    let mut unheard: BTreeSet<NodeId> = learners.iter().map(|m| m.node_id).collect();
    // One that joined after this node was configured is known to the peer alone.
    let known = learners.iter().filter_map(|m| m.mgmt_addr.as_ref());
    for addr in others.iter().chain(known) {
        let Ok((id, theirs, _)) = views(peers, addr).await else {
            continue;
        };
        if theirs.is_empty() {
            continue;
        }
        anyhow::ensure!(
            theirs == voters,
            "Node {id} at {addr} lists the voters {theirs:?}, not just {voters:?}. If it is a \
             member, start this node without --one-of-two. Only if it was removed, stop it and \
             repeat this."
        );
        unheard.remove(&id);
    }
    anyhow::ensure!(
        unheard.is_empty() || told.accept_write_loss,
        "Node {other} also lists {unheard:?}, which may have become a voter without node {other} \
         hearing of it, and be the last to hold acknowledged writes. It does not answer. Bring it \
         back and repeat this. Only if it is gone for good, add --accept-write-loss."
    );
    Ok(())
}

/// Which node `peer` is, and the voters and the learners it lists.
async fn views(
    peers: &impl Peers,
    peer: &str,
) -> Result<(NodeId, BTreeSet<NodeId>, Vec<MemberInfo>)> {
    let id = tokio::time::timeout(PATIENCE, peers.id(peer)).await??;
    let members = listing(peers, peer).await?.into_iter();
    let (voters, learners): (Vec<_>, Vec<_>) = members.partition(|m| m.role == MemberRole::Voter);
    Ok((id, voters.iter().map(|m| m.node_id).collect(), learners))
}

/// Refuse to join with a database that is not shown to be this cluster's: the
/// reconciler would replace it by a clone of the leader's.
async fn refuse_foreign_database(
    remains: &impl Remains,
    leader_lineage: Option<u64>,
) -> Result<()> {
    if !remains.holds_database()? {
        return Ok(());
    }
    let lineage = remains.lineage().await;
    anyhow::ensure!(
        clone_supersedes_local_data(lineage, leader_lineage),
        "Data directory {} is not empty: it holds a database of lineage {lineage:?}, and nothing \
         proves that the leader's ({leader_lineage:?}) replaces it. Remove it first or use an \
         empty directory.",
        remains.data_dir().display()
    );
    Ok(())
}

/// What a node about to start is to the cluster. `PostgreSQL` and Raft both go
/// by this one answer: a peer asked twice may be gone the second time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    /// Its store names it, or a leader has taken it in. The cluster has the
    /// database that it may be missing.
    Member,
    /// No cluster knows it, and it may found one, with a database of its own.
    Founder,
}

/// Let a node start only with a membership in its store, right after a join, or
/// as the founder of a cluster no peer knows.
///
/// A node whose store is gone while a live cluster still counts on it is taken
/// in anew: founding a second cluster would put an impostor under its id, and
/// mint a lineage that no member follows. It waits for as long as there is no
/// leader to do that, whatever the lists say of who votes.
///
/// `founder` founds the cluster that this node and its peers are to be, by this
/// node's configuration.
///
/// # Errors
/// No cluster lists this node, and it knows nobody to found one with; or its
/// database is not that of the cluster it would join.
pub(crate) async fn place(
    peers: &impl Peers,
    remains: &impl Remains,
    addrs: &[String],
    (node_id, founder): (NodeId, NodeId),
    is_member: bool,
    start: Start,
) -> Result<Place> {
    if is_member || start == Start::Joined {
        return Ok(Place::Member);
    }
    for peer in addrs {
        if lists(peers, peer, node_id).await {
            warn!(
                node_id,
                %peer,
                "No Raft state, and a peer's cluster lists this node; joining it anew"
            );
            start_over(peers, addrs, node_id).await;
            return Ok(Place::Member);
        }
    }
    if start == Start::Bootstrap {
        return Ok(Place::Founder);
    }
    anyhow::ensure!(
        !addrs.is_empty(),
        "No Raft state, and no peers in the configuration. Name the other nodes there, or use \
         one of:\n\
         - `pgbattery join --peer <addr>` to join an existing cluster\n\
         - `pgbattery run --bootstrap` to found one of this node alone"
    );
    let blank = Blank { node_id, founder };
    // It may be the last to have what was acknowledged, and nobody may found a
    // cluster without knowing. Only the founder brings a database along.
    let says_so = node_id == founder || !remains.holds_database()?;
    tokio::select! {
        place = settle_with(peers, remains, addrs, blank) => place,
        ended = peers.say_blank(blank), if says_so => {
            Err(ended.context("The other nodes cannot ask this one whether it is new"))
        }
    }
}

/// What one of the others says to a node that nobody lists.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Word {
    Blank(Blank),
    /// It is in a cluster, with this leader.
    Follows(String),
    /// Nothing that shows where it belongs.
    None,
}

/// What `blank` does by the word of all the others: `None` as long as they do not
/// settle it.
///
/// One that says nothing may be what is left of a cluster that counts on this
/// node, and has to be heard before there is another. That holds for a leader
/// too: it may have lost its disks and founded a cluster of its own.
fn settled(blank: Blank, others: &[Word]) -> Option<Next> {
    let mut leaders = BTreeSet::new();
    for word in others {
        match word {
            Word::Follows(leader) => {
                leaders.insert(leader);
            }
            // Two of the same id would each be the founder.
            Word::Blank(other)
                if other.node_id != blank.node_id && other.founder == blank.founder => {}
            Word::Blank(_) | Word::None => return None,
        }
    }
    let mut leaders = leaders.into_iter();
    match (leaders.next(), leaders.next()) {
        (Some(leader), None) => Some(Next::Join(leader.clone())),
        (None, _) if blank.node_id == blank.founder => Some(Next::Found),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Next {
    Found,
    Join(String),
}

/// Find the place of a node that no peer lists, among peers that may be as new.
async fn settle_with(
    peers: &impl Peers,
    remains: &impl Remains,
    addrs: &[String],
    blank: Blank,
) -> Result<Place> {
    let mut rounds = 0u32;
    loop {
        let mut words = Vec::with_capacity(addrs.len());
        for addr in addrs {
            words.push(word_of(peers, addr).await);
        }
        match settled(blank, &words) {
            Some(Next::Found) => {
                info!(
                    node_id = blank.node_id,
                    "Every peer is new; founding the cluster"
                );
                return Ok(Place::Founder);
            }
            Some(Next::Join(leader)) => {
                refuse_foreign_database(remains, peers.lineage(&leader).await).await?;
                match peers.register(&leader, true).await {
                    Ok(()) => return Ok(Place::Member),
                    Err(e) => warn!(%leader, error = %e, "Not taken in; asking again"),
                }
            }
            None => {}
        }
        rounds = rounds.wrapping_add(1);
        if rounds == 1 {
            info!(?blank, "In no cluster yet; asking the peers");
        }
        if rounds.is_multiple_of(SAYS_SO_EVERY) {
            let said: Vec<_> = addrs.iter().zip(&words).collect();
            warn!(
                ?blank,
                ?said,
                "This node has nothing that says which cluster it is in, and no peer lists it. A \
                 new cluster begins once every peer in the configuration says that it is new too, \
                 with the same node to found it. One that is in a cluster has to name its leader, \
                 and all of them the same. It goes on asking. To join a cluster of which not every \
                 peer is up, use `pgbattery join --peer <addr>`."
            );
        }
        tokio::time::sleep(RETRY).await;
    }
}

async fn word_of(peers: &impl Peers, addr: &str) -> Word {
    if let Ok(Some(blank)) = tokio::time::timeout(PATIENCE, peers.blank(addr)).await {
        return Word::Blank(blank);
    }
    match tokio::time::timeout(PATIENCE, peers.leader(addr)).await {
        Ok(Ok(leader)) => Word::Follows(leader),
        _ => Word::None,
    }
}

/// The members `peer` lists, if it answers soon.
async fn listing(peers: &impl Peers, peer: &str) -> Result<Vec<MemberInfo>> {
    tokio::time::timeout(PATIENCE, peers.members(peer)).await?
}

/// Whether `peer` says that this node is in its cluster.
async fn lists(peers: &impl Peers, peer: &str, node_id: NodeId) -> bool {
    let members = listing(peers, peer).await.unwrap_or_default();
    members.iter().any(|m| m.node_id == node_id)
}

/// Have the leader take this node in with an empty log, before Raft starts
/// here: until then the cluster counts this node for a log it lost. It may
/// refuse for reasons outside this node, and is asked again then.
async fn start_over(peers: &impl Peers, addrs: &[String], node_id: NodeId) {
    loop {
        let leader = wait_for_leader(peers, None, addrs, node_id).await;
        match peers.register(&leader, false).await {
            Ok(()) => return,
            Err(e) => warn!(node_id, %leader, error = %e, "Not taken in; asking again"),
        }
        tokio::time::sleep(RETRY).await;
    }
}

/// Whether `peer` speaks for the cluster this node's data belongs to.
///
/// A node that lost its state and bootstrapped again answers membership
/// questions under the same id and address for a cluster of one. Believing it
/// costs a healthy member its Raft state, and it cannot rejoin afterwards,
/// because the only peer it knows is the impostor.
async fn speaks_for_our_cluster(peers: &impl Peers, remains: &impl Remains, peer: &str) -> bool {
    let local = remains.lineage().await;
    let theirs = peers.lineage(peer).await;
    if peer_speaks_for_lineage(local, theirs) {
        return true;
    }
    metrics::counter!("pgbattery_foreign_cluster_answers").increment(1);
    error!(
        %peer,
        local_lineage = local,
        peer_lineage = theirs,
        "Peer answers for a different PostgreSQL cluster than this node's data belongs to; \
         its membership answers are not about us and will not be acted on"
    );
    false
}

/// Whether a peer's answer is about the cluster this node's data belongs to.
///
/// Two nodes share a `PostgreSQL` system identifier exactly when they share a
/// data history: `initdb` mints it once and `pg_basebackup` carries it.
///
/// Unknown on either side is not a mismatch. A witness has no data directory,
/// an older peer serves no identity endpoint, and a node that has never been
/// provisioned has no history to protect: treating any of those as an impostor
/// would strand a legitimate rejoin.
const fn peer_speaks_for_lineage(local: Option<u64>, peer: Option<u64>) -> bool {
    match (local, peer) {
        (Some(local), Some(peer)) => local == peer,
        _ => true,
    }
}

/// Whether a clone from `leader` may replace local data of lineage `local`.
///
/// Only a proven match qualifies. This is the strict counterpart of
/// [`peer_speaks_for_lineage`], and the asymmetry is the point: refusing to act
/// on an unknown lineage costs a stalled membership answer there, and a wiped
/// data directory here, so unknown resolves the safe way in each.
const fn clone_supersedes_local_data(local: Option<u64>, leader: Option<u64>) -> bool {
    matches!((local, leader), (Some(local), Some(leader)) if local == leader)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// Peers behind a link that is cut: nothing refuses, and nothing answers.
    struct CutOff;

    impl Peers for CutOff {
        async fn id(&self, _: &str) -> Result<NodeId> {
            std::future::pending().await
        }

        async fn members(&self, _: &str) -> Result<Vec<MemberInfo>> {
            std::future::pending().await
        }

        async fn leader(&self, _: &str) -> Result<String> {
            std::future::pending().await
        }

        async fn lineage(&self, _: &str) -> Option<u64> {
            std::future::pending().await
        }

        async fn register(&self, _: &str, _: bool) -> Result<()> {
            std::future::pending().await
        }

        async fn blank(&self, _: &str) -> Option<Blank> {
            std::future::pending().await
        }

        async fn say_blank(&self, _: Blank) -> anyhow::Error {
            std::future::pending().await
        }
    }

    /// The disks of a member that restarts, with its database, and with its Raft
    /// log or without.
    struct Disks {
        have_the_log: bool,
    }

    const EMPTIED: Disks = Disks {
        have_the_log: false,
    };

    impl Remains for Disks {
        fn has_raft_membership(&self) -> Result<bool> {
            Ok(self.have_the_log)
        }

        fn data_dir(&self) -> &Path {
            Path::new("data")
        }

        fn holds_database(&self) -> Result<bool> {
            Ok(true)
        }

        fn lineage(&self) -> impl Future<Output = Option<u64>> + Send {
            std::future::ready(Some(42))
        }
    }

    fn through(peer: &str) -> JoinOptions {
        JoinOptions {
            peer: peer.to_string(),
            ..JoinOptions::default()
        }
    }

    /// The others may need this one's vote to replace the very peer it asks.
    #[tokio::test(start_paused = true)]
    async fn a_member_does_not_wait_for_a_peer_that_is_cut_off() {
        let (whole, told) = (Disks { have_the_log: true }, through("peer"));
        let join = join(&CutOff, &whole, 2, &told, &[]);
        let start = tokio::time::timeout(PATIENCE * 2, join).await;
        assert!(matches!(start, Ok(Ok(Start::Resume))), "{start:?}");
    }

    const DOWN: &str = "a peer that is down";
    const THIRD: &str = "node 3";

    /// A node, and what it knows of the cluster.
    #[derive(Default)]
    struct Peer {
        id: NodeId,
        voters: Vec<NodeId>,
        learners: Vec<NodeId>,
        /// The voters that node 3 lists, at an address of its own.
        third_lists: Vec<NodeId>,
        /// How often it is asked for a leader before it knows one. Without a
        /// number it never does.
        leads_after: Mutex<Option<u32>>,
        /// Whether those it took in asked to vote.
        took_in: Mutex<Vec<bool>>,
        /// It leads nobody any more, though it may not know that yet.
        commits_nothing: bool,
    }

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "it answers at once, where a real peer is waited for"
    )]
    impl Peers for Peer {
        async fn id(&self, peer: &str) -> Result<NodeId> {
            Ok(if peer == THIRD { 3 } else { self.id })
        }

        async fn members(&self, peer: &str) -> Result<Vec<MemberInfo>> {
            anyhow::ensure!(peer != DOWN, "connection refused");
            let voters = if peer == THIRD {
                &self.third_lists
            } else {
                &self.voters
            };
            let voters = voters.iter().map(|id| (*id, MemberRole::Voter));
            let learners = self.learners.iter().map(|id| (*id, MemberRole::Learner));
            let listed = voters.chain(learners).map(|(node_id, role)| MemberInfo {
                node_id,
                addr: String::new(),
                role,
                mgmt_addr: (node_id == 3).then(|| THIRD.to_string()),
            });
            Ok(listed.collect())
        }

        async fn leader(&self, peer: &str) -> Result<String> {
            anyhow::ensure!(peer != DOWN, "connection refused");
            let mut left = self.leads_after.lock().unwrap();
            let known = *left == Some(0);
            *left = left.map(|left| left.saturating_sub(1));
            drop(left);
            anyhow::ensure!(known, "no leader");
            Ok(peer.to_string())
        }

        async fn lineage(&self, _: &str) -> Option<u64> {
            Some(42)
        }

        async fn register(&self, _: &str, voter: bool) -> Result<()> {
            anyhow::ensure!(!self.commits_nothing, "not committed");
            self.took_in.lock().unwrap().push(voter);
            Ok(())
        }

        async fn blank(&self, _: &str) -> Option<Blank> {
            None
        }

        async fn say_blank(&self, _: Blank) -> anyhow::Error {
            std::future::pending().await
        }
    }

    /// It asks to be taken in again if the leader does not list it, and goes on
    /// whatever comes of it. The list of a peer may be out of date, and so may a
    /// leader that was replaced: the others may need this node's vote.
    #[tokio::test(start_paused = true)]
    async fn a_node_with_its_log_goes_on() {
        for (voters, leads_after, commits_nothing, asks) in [
            (vec![1, 2, 3], Some(0), false, false),
            (vec![1, 3], None, false, false),
            (vec![1, 3], Some(0), true, false),
            (vec![1, 3], Some(0), false, true),
        ] {
            let peer = Peer {
                voters,
                leads_after: Mutex::new(leads_after),
                commits_nothing,
                ..Peer::default()
            };
            let (whole, told) = (Disks { have_the_log: true }, through("peer"));
            let start = join(&peer, &whole, 2, &told, &[]).await;
            assert!(matches!(start, Ok(Start::Resume)), "{start:?}");
            assert_eq!(peer.took_in.lock().unwrap().len(), usize::from(asks));
        }
    }

    /// Taken in without a wish to vote, it is started with one.
    #[tokio::test(start_paused = true)]
    async fn a_learner_that_is_started_to_vote_says_so() {
        for voter in [false, true] {
            let peer = Peer {
                voters: vec![1, 3],
                learners: vec![2],
                leads_after: Mutex::new(Some(0)),
                ..Peer::default()
            };
            let whole = Disks { have_the_log: true };
            let told = JoinOptions {
                voter,
                ..through("peer")
            };
            let start = join(&peer, &whole, 2, &told, &[]).await;
            assert!(matches!(start, Ok(Start::Resume)), "{start:?}");
            assert_eq!(peer.took_in.lock().unwrap().contains(&true), voter);
        }
    }

    /// The other of two voters says that there are the two of them, and no leader
    /// ever answers. A third voter can have been added without its hearing of
    /// it, and be the only one that has what was acknowledged since.
    #[tokio::test(start_paused = true)]
    async fn no_list_brings_a_voter_back_without_its_log() {
        let peer = Peer {
            id: 1,
            voters: vec![1, 2],
            ..Peer::default()
        };
        let (day, told) = (Duration::from_hours(24), through("peer"));
        let joined = tokio::time::timeout(day, join(&peer, &EMPTIED, 2, &told, &[])).await;
        assert!(joined.is_err(), "{joined:?}");
        for start in [Start::Bootstrap, Start::Resume] {
            let addrs = ["peer".to_string()];
            let place = place(&peer, &EMPTIED, &addrs, (2, 1), false, start);
            let place = tokio::time::timeout(day, place).await;
            assert!(place.is_err(), "{place:?}");
        }
    }

    /// The list has to agree with the operator, and be the other voter's own.
    #[tokio::test(start_paused = true)]
    async fn an_operator_brings_one_of_two_voters_back() {
        for (id, voters, learners, third_lists, accept_write_loss, returns) in [
            (1, vec![1, 2], vec![], vec![], false, true),
            (3, vec![1, 2], vec![], vec![], true, false),
            (1, vec![1, 2, 3], vec![], vec![], true, false),
            // It may be a voter by now, with the only copy, and says nothing.
            (1, vec![1, 2], vec![3], vec![], false, false),
            (1, vec![1, 2], vec![3], vec![], true, true),
            // It says which.
            (1, vec![1, 2], vec![3], vec![1, 2], false, true),
            (1, vec![1, 2], vec![3], vec![1, 2, 3], true, false),
            // Node 2 removed the other voter and went on with one it never knew.
            (1, vec![1, 2], vec![], vec![2, 3], false, false),
            (1, vec![1, 2], vec![], vec![2, 3], true, false),
        ] {
            // The other voter knows where its learner is; the configuration may
            // be older.
            let configured = learners.is_empty().then(|| THIRD.to_string());
            let others: Vec<String> = configured.into_iter().collect();
            let peer = Peer {
                id,
                voters,
                learners,
                third_lists,
                ..Peer::default()
            };
            let told = JoinOptions {
                one_of_two: true,
                accept_write_loss,
                ..through("peer")
            };
            let start = join(&peer, &EMPTIED, 2, &told, &others).await;
            assert_eq!(matches!(start, Ok(Start::Joined)), returns, "{start:?}");
        }
    }

    /// Not every peer has to be up, and there may be no leader yet. Where there is
    /// one, no operator is asked.
    #[tokio::test(start_paused = true)]
    async fn a_node_joins_through_whoever_knows_the_leader() {
        for (voter, one_of_two, leads_after) in [(true, false, 20), (false, true, 0)] {
            let peer = Peer {
                voters: vec![1, 2],
                leads_after: Mutex::new(Some(leads_after)),
                ..Peer::default()
            };
            let told = JoinOptions {
                voter,
                one_of_two,
                ..through(DOWN)
            };
            let start = join(&peer, &EMPTIED, 2, &told, &["peer".to_string()]).await;
            assert!(matches!(start, Ok(Start::Joined)), "{start:?}");
            assert_eq!(*peer.took_in.lock().unwrap(), [voter]);
        }
    }

    /// A member that lost its store and founded a cluster leads that one, and no
    /// operator named it.
    #[tokio::test(start_paused = true)]
    async fn a_leader_that_does_not_list_this_node_is_not_followed() {
        let peer = Peer {
            voters: vec![1],
            leads_after: Mutex::new(Some(0)),
            ..Peer::default()
        };
        let (told, others) = (through(DOWN), ["peer".to_string()]);
        let join = join(&peer, &EMPTIED, 2, &told, &others);
        let joined = tokio::time::timeout(Duration::from_hours(24), join).await;
        assert!(joined.is_err(), "{joined:?}");
    }

    /// The cluster that lists it has to take it in first.
    #[tokio::test(start_paused = true)]
    async fn a_founder_that_a_peer_lists_founds_no_second_cluster() {
        let addrs = [DOWN.to_string(), "peer".to_string()];
        for (voters, founds) in [(vec![1, 2, 3], false), (vec![2, 3], true)] {
            let peer = Peer {
                voters,
                leads_after: Mutex::new(Some(20)),
                ..Peer::default()
            };
            let place = place(&peer, &EMPTIED, &addrs, (1, 1), false, Start::Bootstrap).await;
            assert_eq!(matches!(place, Ok(Place::Founder)), founds, "{place:?}");
            assert_eq!(peer.took_in.lock().unwrap().is_empty(), founds);
        }
    }

    /// Started to resume with nothing to resume and nobody to ask, it founds
    /// nothing either: its disks may not have been mounted.
    #[tokio::test(start_paused = true)]
    async fn only_a_founder_founds() {
        let peer = Peer::default();
        for (is_member, start, starts) in [
            (true, Start::Resume, true),
            (false, Start::Joined, true),
            (false, Start::Resume, false),
        ] {
            let place = place(&peer, &EMPTIED, &[], (1, 1), is_member, start).await;
            assert_eq!(matches!(place, Ok(Place::Member)), starts, "{start:?}");
            assert!(!matches!(place, Ok(Place::Founder)), "{start:?}");
        }
    }

    const fn blank(node_id: NodeId) -> Word {
        Word::Blank(Blank {
            node_id,
            founder: 1,
        })
    }

    fn follows(leader: &str) -> Word {
        Word::Follows(leader.to_string())
    }

    /// The nodes of a new cluster are started alike, and one of them founds it.
    #[test]
    fn one_node_founds_a_cluster_once_all_are_new() {
        let other = |node_id, founder| Word::Blank(Blank { node_id, founder });
        let founds = |node_id, others: &[Word]| {
            let me = Blank {
                node_id,
                founder: 1,
            };
            settled(me, others) == Some(Next::Found)
        };
        assert!(founds(1, &[blank(2), blank(3)]));
        assert!(!founds(2, &[blank(1), blank(3)]), "node 1 is to found it");
        assert!(
            !founds(1, &[blank(2), Word::None]),
            "node 3 may have the data"
        );
        assert!(!founds(1, &[blank(2), other(3, 2)]), "node 3 awaits node 2");
        assert!(!founds(1, &[blank(2), blank(1)]), "another is node 1 too");
        assert!(!founds(1, &[blank(2), follows("node 3")]), "there is one");
    }

    /// A node that lost its disks may have founded a cluster of its own, which
    /// does not have what the others acknowledged.
    #[test]
    fn a_new_node_joins_the_only_cluster_there_is() {
        let me = Blank {
            node_id: 1,
            founder: 1,
        };
        let joins = |others: &[Word]| settled(me, others);
        let node_3 = Some(Next::Join("node 3".to_string()));
        assert_eq!(joins(&[blank(2), follows("node 3")]), node_3);
        assert_eq!(joins(&[follows("node 3"), follows("node 3")]), node_3);
        assert_eq!(joins(&[Word::None, follows("node 3")]), None);
        assert_eq!(joins(&[follows("node 2"), follows("node 3")]), None);
    }

    mod superseding_lineage {
        use super::clone_supersedes_local_data;

        #[test]
        fn a_proven_match_supersedes() {
            assert!(clone_supersedes_local_data(Some(42), Some(42)));
        }

        #[test]
        fn a_different_lineage_never_supersedes() {
            // The impostor case: a node that lost its state directory
            // re-bootstraps under the same id and mints a new identifier.
            // Cloning from it would destroy the only copy of real data.
            assert!(!clone_supersedes_local_data(Some(42), Some(43)));
        }

        #[test]
        fn an_unknown_lineage_never_supersedes() {
            // Strictly the opposite of `peer_speaks_for_lineage`, which treats
            // unknown as "no evidence of a mismatch". Here unknown must mean
            // "no evidence it is safe" — the cost of being wrong is the data.
            assert!(!clone_supersedes_local_data(None, Some(42)));
            assert!(!clone_supersedes_local_data(Some(42), None));
            assert!(!clone_supersedes_local_data(None, None));
        }

        #[test]
        fn unknown_is_read_the_other_way_by_the_membership_guard() {
            use super::peer_speaks_for_lineage;
            assert!(peer_speaks_for_lineage(None, Some(42)));
            assert!(!clone_supersedes_local_data(None, Some(42)));
        }
    }

    /// A node that lost its state directory re-bootstraps under the same id
    /// and address and answers membership for a cluster of one. Acting on that
    /// answer costs a healthy member its Raft state, and it cannot rejoin
    /// afterwards because the impostor is the only peer it knows.
    #[test]
    fn test_a_different_lineage_does_not_speak_for_us() {
        assert!(!peer_speaks_for_lineage(
            Some(7_675_741_024_400_711_708),
            Some(7_675_750_886_508_929_058)
        ));
    }

    #[test]
    fn test_the_same_lineage_speaks_for_us() {
        let lineage = 7_675_741_024_400_711_708;
        assert!(peer_speaks_for_lineage(Some(lineage), Some(lineage)));
    }

    /// Unknown is not evidence of a mismatch: a witness has no data directory
    /// and an unprovisioned node has no history to protect. Refusing those
    /// would strand every legitimate rejoin.
    #[test]
    fn test_an_unknown_lineage_is_not_a_mismatch() {
        assert!(peer_speaks_for_lineage(
            None,
            Some(7_675_741_024_400_711_708)
        ));
        assert!(peer_speaks_for_lineage(
            Some(7_675_741_024_400_711_708),
            None
        ));
        assert!(peer_speaks_for_lineage(None, None));
    }
}
