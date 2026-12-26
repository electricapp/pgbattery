//! How a node that starts finds its place: back in the cluster its Raft store
//! names, taken in by one that runs, or founding its own.

use std::path::Path;
use std::time::Duration;

use anyhow::Result;
use tracing::{error, info, warn};

use crate::cluster::MemberRole;
use crate::governor::state_machine::NodeId;
use crate::observability::management_api::MemberInfo;

pub(crate) mod http;

/// Attempts a node gets to be taken in anew before its start fails.
const JOIN_ATTEMPTS: u32 = 12;
const JOIN_RETRY: Duration = Duration::from_secs(2);

/// How long a node that starts waits for one peer to list its members.
const LISTING_PATIENCE: Duration = Duration::from_secs(3);

/// How this process came to run the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    /// May found a cluster if there is none to return to.
    Bootstrap,
    Resume,
    /// The leader has just taken this node in with an empty log.
    Joined,
}

/// What a starting node asks of the members already running. A peer is named by
/// its management address.
pub(crate) trait Peers: Sync {
    /// The members of the cluster `peer` is in, as that peer knows them.
    fn members(&self, peer: &str) -> impl Future<Output = Result<Vec<MemberInfo>>> + Send;

    /// The leader's address, as `peer` knows it. Knowing none is an error.
    fn leader(&self, peer: &str) -> impl Future<Output = Result<String>> + Send;

    /// The `PostgreSQL` lineage `peer` holds, `None` when it does not say.
    fn lineage(&self, peer: &str) -> impl Future<Output = Option<u64>> + Send;

    /// Ask the leader to take this node in with an empty Raft log.
    fn register(&self, leader: &str, voter: bool) -> impl Future<Output = Result<()>> + Send;
}

/// What this node's disks hold from before it started.
pub(crate) trait Remains: Sync {
    /// Whether the Raft store says what cluster this node is in. A store
    /// without a membership is as good as none.
    fn has_raft_membership(&self) -> Result<bool>;

    /// Forget the cluster this node was in, and a database that only the store
    /// says is no longer one.
    fn wipe_raft_state(&self) -> Result<()>;

    fn data_dir(&self) -> &Path;

    fn holds_database(&self) -> Result<bool>;

    /// The database's lineage, `None` when there is none or it cannot be read.
    fn lineage(&self) -> impl Future<Output = Option<u64>> + Send;
}

/// `pgbattery join`: resume with the Raft log this node has, or have the
/// leader that `peer` names take it in with none.
///
/// Resuming is right only while the cluster still lists this node. Removed, its
/// log is stale against the cluster's committed term and it would refuse every
/// heartbeat, so the log goes first.
///
/// The `others` are the peers its configuration names. A voter without its log
/// returns through any of them while `peer` is down: that one may be waiting for
/// this node, as the peer it was itself started with.
///
/// Whatever database there is stays. It may be the last to hold an acknowledged
/// write: the reconciler goes on from it, rewinds it or replaces it, once a
/// leader has opened, as for any node that comes back.
///
/// # Errors
/// No leader took this node in, or its database is not shown to be the
/// cluster's.
pub(crate) async fn join(
    peers: &impl Peers,
    remains: &impl Remains,
    node_id: NodeId,
    peer: &str,
    others: &[String],
    voter: bool,
) -> Result<Start> {
    if remains.has_raft_membership()? {
        let members = listing(peers, peer).await;
        match members.map(|members| members.iter().any(|m| m.node_id == node_id)) {
            Ok(true) => {
                info!(
                    node_id,
                    "Existing Raft state matches committed membership - resuming"
                );
                return Ok(Start::Resume);
            }
            Ok(false) if !speaks_for_our_cluster(peers, remains, peer).await => {
                // "You were removed" is not about us: the real cluster is
                // still out there, and this node is still in it.
                warn!(
                    %peer,
                    node_id,
                    "Ignoring a membership answer from a different cluster and resuming \
                     with local Raft state"
                );
                return Ok(Start::Resume);
            }
            Ok(false) => remains.wipe_raft_state()?,
            Err(e) => {
                // A removed node loses every pre-vote, so it cannot disrupt
                // the cluster.
                warn!(
                    node_id,
                    error = %e,
                    "Could not verify membership; resuming with existing Raft state"
                );
                return Ok(Start::Resume);
            }
        }
    }

    info!(node_id, %peer, "Starting pgbattery join process");
    let leader = match peers.leader(peer).await {
        Ok(leader) => leader,
        // There may be none until this node votes, or `peer` may be down.
        // `place` settles that with whoever answers.
        Err(e) if is_voter(peers, peer, others, node_id).await => {
            warn!(node_id, error = %e, "A voter without its Raft log finds no leader");
            return Ok(Start::Resume);
        }
        Err(e) => return Err(e),
    };
    let leader_lineage = peers.lineage(&leader).await;
    refuse_foreign_database(remains, leader_lineage).await?;
    peers.register(&leader, voter).await?;
    Ok(Start::Joined)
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
/// mint a lineage that no member follows.
///
/// # Errors
/// The cluster that lists this node did not take it in, or none lists it and
/// it may not found one.
pub(crate) async fn place(
    peers: &impl Peers,
    addrs: &[String],
    node_id: NodeId,
    is_member: bool,
    start: Start,
) -> Result<Place> {
    if is_member || start == Start::Joined {
        return Ok(Place::Member);
    }
    if let Some((peer, voters)) = listed_by(peers, addrs, node_id).await {
        warn!(
            node_id,
            %peer,
            "No Raft state, and a peer's cluster lists this node; joining it anew"
        );
        start_over(peers, peer, voters).await?;
        return Ok(Place::Member);
    }
    if start == Start::Bootstrap {
        return Ok(Place::Founder);
    }
    anyhow::bail!(
        "No Raft state, and no reachable peer lists this node. Use one of:\n\
         - `pgbattery join --peer <addr>` to join an existing cluster\n\
         - `pgbattery run --bootstrap` to found a new one"
    )
}

/// The members `peer` lists, if it answers soon. It may be the leader that the
/// others wait for this node to replace.
async fn listing(peers: &impl Peers, peer: &str) -> Result<Vec<MemberInfo>> {
    tokio::time::timeout(LISTING_PATIENCE, peers.members(peer)).await?
}

/// Whether `peer`, or one of the `others`, lists this node as a voter.
async fn is_voter(peers: &impl Peers, peer: &str, others: &[String], node_id: NodeId) -> bool {
    for addr in std::iter::once(peer).chain(others.iter().map(String::as_str)) {
        let members = listing(peers, addr).await.unwrap_or_default();
        let mut voters = members.iter().filter(|m| m.role == MemberRole::Voter);
        if voters.any(|m| m.node_id == node_id) {
            return true;
        }
    }
    false
}

/// The first of `addrs` whose cluster lists this node, and how many voters that
/// has.
async fn listed_by<'a>(
    peers: &impl Peers,
    addrs: &'a [String],
    node_id: NodeId,
) -> Option<(&'a str, usize)> {
    for addr in addrs {
        let Ok(members) = listing(peers, addr).await else {
            continue;
        };
        if members.iter().any(|m| m.node_id == node_id) {
            let voters = members.iter().filter(|m| m.role == MemberRole::Voter);
            return Some((addr, voters.count()));
        }
    }
    None
}

/// Have the leader take this node in with an empty log, before Raft starts
/// here: until then the cluster counts this node for a log it lost.
async fn start_over(peers: &impl Peers, peer: &str, voters: usize) -> Result<()> {
    let joined = retry_join_step(JOIN_ATTEMPTS, JOIN_RETRY, || async {
        let leader = peers.leader(peer).await?;
        peers.register(&leader, false).await
    });
    match joined.await {
        // The other of two voters holds everything that committed, and cannot
        // lead without this one's vote.
        Err(e) if voters == 2 => {
            warn!(error = %e, "Returning as one of two voters without a leader's word");
            Ok(())
        }
        joined => joined,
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

/// Run `attempt` until it succeeds, up to `attempts` times, pausing `delay`
/// between tries. The caller sees the last failure.
async fn retry_join_step<F, Fut>(attempts: u32, delay: Duration, mut attempt: F) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let attempts = attempts.max(1);
    let mut last = None;
    for n in 1..=attempts {
        match attempt().await {
            Ok(()) => return Ok(()),
            Err(e) => last = Some(e),
        }
        if n < attempts {
            tokio::time::sleep(delay).await;
        }
    }
    Err(last.unwrap_or_else(|| anyhow::anyhow!("no attempt was made")))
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
    }

    /// The disks of a member that restarts, with its database, and with its Raft
    /// log or without.
    struct Disks {
        have_the_log: bool,
    }

    impl Remains for Disks {
        fn has_raft_membership(&self) -> Result<bool> {
            Ok(self.have_the_log)
        }

        fn wipe_raft_state(&self) -> Result<()> {
            anyhow::bail!("nobody said that this node was removed")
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

    /// The others may need this one's vote to replace the very peer it asks.
    #[tokio::test(start_paused = true)]
    async fn a_member_does_not_wait_for_a_peer_that_is_cut_off() {
        let whole = Disks { have_the_log: true };
        let join = join(&CutOff, &whole, 2, "peer", &[], true);
        let start = tokio::time::timeout(LISTING_PATIENCE * 2, join).await;
        assert!(matches!(start, Ok(Ok(Start::Resume))), "{start:?}");
    }

    fn voter(node_id: NodeId) -> MemberInfo {
        MemberInfo {
            node_id,
            addr: String::new(),
            role: MemberRole::Voter,
        }
    }

    /// It led, and the other one cannot win without its vote: no leader ever
    /// answers. Of three, the two others elect one, which takes it in.
    #[tokio::test(start_paused = true)]
    async fn one_of_two_voters_returns_without_its_log_though_nobody_leads() {
        let disks = Disks {
            have_the_log: false,
        };
        let addrs = ["peer".to_string()];
        for (voters, starts) in [
            (vec![voter(1), voter(2)], true),
            ((1..=3).map(voter).collect(), false),
        ] {
            let peer = Peer(Mutex::new(vec![voters; 2]));
            let start = join(&peer, &disks, 2, &addrs[0], &[], true).await.unwrap();
            let place = place(&peer, &addrs, 2, false, start).await;
            assert_eq!(matches!(place, Ok(Place::Member)), starts, "{place:?}");
        }
    }

    /// The peer it was once started with may be waiting for this very node.
    #[tokio::test(start_paused = true)]
    async fn a_voter_without_its_log_returns_through_any_peer() {
        let disks = Disks {
            have_the_log: false,
        };
        let peer = Peer(Mutex::new(vec![vec![voter(1), voter(2)]]));
        let start = join(&peer, &disks, 2, DOWN, &["peer".to_string()], true).await;
        assert!(matches!(start, Ok(Start::Resume)), "{start:?}");
        let nobody = join(&peer, &disks, 2, DOWN, &[], true).await;
        assert!(nobody.is_err(), "{nobody:?}");
    }

    const DOWN: &str = "a peer that is down";

    /// The members a peer answers with, one answer at a time, and then silence.
    struct Peer(Mutex<Vec<Vec<MemberInfo>>>);

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "it answers at once, where a real peer is waited for"
    )]
    impl Peers for Peer {
        async fn members(&self, peer: &str) -> Result<Vec<MemberInfo>> {
            anyhow::ensure!(peer != DOWN, "connection refused");
            let answer = self.0.lock().unwrap().pop();
            answer.ok_or_else(|| anyhow::anyhow!("connection refused"))
        }

        async fn leader(&self, _: &str) -> Result<String> {
            anyhow::bail!("connection refused")
        }

        async fn lineage(&self, _: &str) -> Option<u64> {
            None
        }

        async fn register(&self, _: &str, _: bool) -> Result<()> {
            anyhow::bail!("connection refused")
        }
    }

    /// The peer that listed it goes down right after. Founding one then puts a
    /// second cluster under an id the first counts on.
    #[tokio::test(start_paused = true)]
    async fn a_founder_that_a_peer_listed_founds_no_second_cluster() {
        let listing = vec![voter(1), voter(2), voter(3)];
        let addrs = ["peer".to_string()];
        for (listings, founds) in [(vec![listing], false), (Vec::new(), true)] {
            let peer = Peer(Mutex::new(listings));
            let place = place(&peer, &addrs, 1, false, Start::Bootstrap).await;
            assert_eq!(matches!(place, Ok(Place::Founder)), founds, "{place:?}");
        }
    }

    /// Started to resume with nothing to resume, it founds nothing either.
    #[tokio::test(start_paused = true)]
    async fn only_a_founder_founds() {
        let peer = Peer(Mutex::default());
        for (is_member, start, starts) in [
            (true, Start::Resume, true),
            (false, Start::Joined, true),
            (false, Start::Resume, false),
        ] {
            let place = place(&peer, &["peer".to_string()], 1, is_member, start).await;
            assert_eq!(matches!(place, Ok(Place::Member)), starts, "{start:?}");
            assert!(!matches!(place, Ok(Place::Founder)), "{start:?}");
        }
    }

    /// Being taken in anew fails for reasons outside this node, such as a
    /// cluster between leaders, so a first refusal must not end the process.
    mod join_retry {
        use super::{Duration, retry_join_step};
        use std::cell::Cell;

        const NONE: Duration = Duration::ZERO;

        #[tokio::test]
        async fn a_step_that_fails_once_is_tried_again() {
            let attempts = Cell::new(0);
            let seen = &attempts;
            let result = retry_join_step(12, NONE, || async move {
                seen.set(seen.get() + 1);
                if seen.get() < 2 {
                    anyhow::bail!("No leader found in cluster");
                }
                Ok(())
            })
            .await;

            assert!(result.is_ok());
            assert_eq!(
                attempts.get(),
                2,
                "the second attempt is the one that joins"
            );
        }

        #[tokio::test]
        async fn a_step_that_never_succeeds_spends_the_budget_and_reports_the_last_failure() {
            let attempts = Cell::new(0);
            let seen = &attempts;
            let result = retry_join_step(4, NONE, || async move {
                seen.set(seen.get() + 1);
                Err(anyhow::anyhow!("attempt {} failed", seen.get()))
            })
            .await;

            assert_eq!(attempts.get(), 4);
            assert_eq!(result.unwrap_err().to_string(), "attempt 4 failed");
        }

        #[tokio::test]
        async fn a_step_that_works_first_time_is_not_retried() {
            let attempts = Cell::new(0);
            let seen = &attempts;
            retry_join_step(12, NONE, || async move {
                seen.set(seen.get() + 1);
                Ok(())
            })
            .await
            .unwrap();

            assert_eq!(attempts.get(), 1);
        }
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
