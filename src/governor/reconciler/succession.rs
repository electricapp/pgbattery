//! Whom a leader hands over to when it can acknowledge nothing.
//!
//! It lacks a primary, or the standbys its commits wait for. A voter can answer
//! Raft and confirm no commit: it is being cloned, it does not reach this
//! `PostgreSQL`, its disk hangs. The leader keeps its lease by it for as long as
//! that lasts. Or it is answered too late for its lease and soon enough for
//! Raft, and writes close as soon as they open.
//!
//! One rule, whatever the reason: every voter says what it could do for a leader
//! (`support`), and this one hands over to a voter that would bring a better
//! [`Service`] than it does itself, and to no other. A hand-over that betters
//! nothing ends the sessions that read, and cuts short the clone that would
//! bring a standby: its source is the leader. Leader and candidate are measured
//! alike, or leadership would go round for as long as the trouble lasts.
//!
//! No write rests on it. Whoever takes over is cleared before it opens like any
//! other leader (`settlement`), and one that a majority follows as it is has all
//! that majority holds.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt as _};
use tokio::time::sleep;
use tracing::{debug, warn};

use crate::governor::network::RaftRpcClient;
use crate::governor::settlement::covers;
use crate::governor::state_machine::NodeId;
use crate::governor::support::{Backing, Support, WouldBe};
use crate::supervisor::Holds;

/// How long a leader goes without the standbys its commits wait for before it
/// looks for a successor. A connection that died counts as streaming for
/// `PEER_LIVENESS_TIMEOUT` before that, and the election comes after. One that
/// is about to stream again counts for this leader, so this only spares asking.
pub(super) const WITHOUT_STANDBYS: Duration = Duration::from_secs(3);

/// How long it goes without a primary: longer than any promotion takes. One
/// whose server does not start promotes nothing, and does not wait.
pub(super) const WITHOUT_PRIMARY: Duration = Duration::from_mins(1);

/// How long it goes without a steady lease (`LeaseState::unsteady_for`): longer
/// than one lapse takes to be made up for.
pub(super) const UNSTEADY: Duration = Duration::from_secs(15);

/// How long after an attempt the next one is made. A voter that could not take
/// over a moment ago usually still cannot.
const PAUSE: Duration = Duration::from_secs(15);

/// What a leader brings, the better the greater.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Service {
    /// No majority would ever confirm its commits.
    Nothing,
    /// One does once enough of it have copied the leader's database.
    AfterCopies,
    /// One does as it is, but clients are refused what is on a damaged page, and
    /// nobody can be cloned.
    ButForAPage,
    /// One does as it is.
    AsItIs,
}

/// What a candidate brings, and whether by itself.
type Brings = (Service, bool);

/// Where a voter's Raft and its `PostgreSQL` answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Voter {
    pub(super) raft: SocketAddr,
    pub(super) postgres: SocketAddr,
}

/// What a leader knows as it looks for a successor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Succession {
    /// The cluster's database, once the log names it.
    pub(super) lineage: Option<u64>,
    pub(super) leader: NodeId,
    /// Every set of voters that may elect.
    pub(super) voter_sets: Vec<BTreeSet<NodeId>>,
    /// Every voter there is, this leader too.
    pub(super) voters: BTreeMap<NodeId, Voter>,
    /// Those of them that could lead in its place. Of two that would do as well
    /// the first does.
    pub(super) others: Vec<NodeId>,
    /// Who streams from this leader. `None` if nobody can: it has no primary.
    pub(super) streaming: Option<BTreeSet<NodeId>>,
    /// What this leader holds, if it can say.
    pub(super) holds: Option<Holds>,
    /// Whether this leader keeps its lease. The link that is too slow for that
    /// is as slow for what it would confirm to a successor.
    pub(super) steady: bool,
}

impl Succession {
    /// Whether `voter` streams from this leader. One that did a moment ago and
    /// does not reach it any more does not.
    fn streams(&self, voter: NodeId, now: &Account) -> bool {
        let streaming = self.streaming.as_ref();
        streaming.is_some_and(|it| it.contains(&voter)) && now.here.contains(&voter)
    }

    /// The best service that a majority of every set of voters brings about, if
    /// `voter` says how one of them takes part.
    fn service(&self, voter: impl Fn(NodeId) -> Service) -> Service {
        let brings = |least: Service| {
            let majority = |set: &BTreeSet<NodeId>| {
                let with = set.iter().filter(|id| voter(**id) >= least).count();
                2 * with > set.len()
            };
            self.voter_sets.iter().all(majority)
        };
        let mut best = [Service::AsItIs, Service::AfterCopies].into_iter();
        let best = best.find(|service| brings(*service));
        best.unwrap_or(Service::Nothing)
    }

    /// What `leader`, this one or a candidate, brings with those who `reach` it.
    /// `None` if it cannot say what it holds.
    fn brings(&self, leader: NodeId, reach: &BTreeSet<NodeId>, now: &Account) -> Option<Service> {
        // All of these have what this leader holds once it hands over: its WAL
        // is drained to the candidate first.
        let level = |id: NodeId| id == self.leader || self.streams(id, now);
        let holds = now.holds.get(&leader)?;
        let ours = now.holds.get(&self.leader).filter(|_| level(leader));
        let its = Holds {
            history: ours.unwrap_or(holds).history.clone(),
            ..*holds
        };
        let service = self.service(|id| match now.holds.get(&id) {
            _ if id == leader => Service::AsItIs,
            _ if !reach.contains(&id) => Service::Nothing,
            _ if level(leader) && level(id) => Service::AsItIs,
            Some(holds) if holds.follows(&its) => Service::AsItIs,
            // It would lead in a candidate's place. This leader is cleared.
            Some(more) if leader != self.leader && !covers(its.end(), Some(more.end())) => {
                Service::Nothing
            }
            // A base backup fails at the first damaged page.
            _ if its.damaged => Service::Nothing,
            _ => Service::AfterCopies,
        });
        let but_for_a_page = its.damaged && service == Service::AsItIs;
        Some(if but_for_a_page {
            Service::ButForAPage
        } else {
            service
        })
    }

    /// What `candidate` brings, if that is better than what this leader does, and
    /// whether by itself. `None` if this one cannot say what it holds.
    ///
    /// The candidate counts by the best of those it reaches: elected, it hands on
    /// to whoever has more, which this leader may not reach.
    fn betters(&self, candidate: NodeId, now: &Account) -> Option<Brings> {
        let here = if self.streaming.is_some() && self.steady {
            self.brings(self.leader, &now.here, now)?
        } else {
            Service::Nothing
        };
        let mut group = now.there.clone();
        group.insert(candidate);
        let others = group.iter().filter(|id| **id != self.leader);
        let there = others
            .filter_map(|id| self.brings(*id, &group, now))
            .max()?;
        let by_itself = self.brings(candidate, &group, now) == Some(there);
        (there > here).then_some((there, by_itself))
    }

    /// Whom `candidate` would count on: a leader that does not keep its lease is
    /// no standby either.
    fn would_be(&self, candidate: NodeId, its: Voter) -> WouldBe {
        let counts = |id: &NodeId| *id != candidate && (self.steady || *id != self.leader);
        let others = self.voters.iter().filter(|(id, _)| counts(id));
        WouldBe {
            postgres: its.postgres,
            others: others.map(|(id, voter)| (*id, voter.raft)).collect(),
        }
    }
}

/// What the voters just said. One account of what each holds, for this leader
/// and the candidate: a copy of either can be done at any moment, and only one
/// of them would be measured by it.
#[derive(Debug, Default)]
struct Account {
    /// The cluster's database, once the log names it.
    lineage: Option<u64>,
    /// The newest word of each that could say.
    holds: BTreeMap<NodeId, Holds>,
    /// Who could follow this leader.
    here: BTreeSet<NodeId>,
    /// Who could follow the candidate.
    there: BTreeSet<NodeId>,
}

impl Account {
    /// What is held of another database than the cluster's counts for nothing: it
    /// takes a copy to follow with that, and nobody leads with it.
    fn says(&mut self, voter: NodeId, holds: Option<Holds>) {
        let ours = |it: &Holds| self.lineage.is_none_or(|lineage| it.lineage == lineage);
        let holds = holds.filter(ours);
        self.holds.remove(&voter);
        self.holds.extend(holds.map(|holds| (voter, holds)));
    }

    /// Note what voters said of themselves. Returns those that could follow whom
    /// they were asked for.
    fn hear(&mut self, said: BTreeMap<NodeId, Support>) -> BTreeSet<NodeId> {
        let mut follow = BTreeSet::new();
        for (voter, support) in said {
            if let Support::Follows(holds) = support {
                self.says(voter, holds);
                follow.insert(voter);
            }
        }
        follow
    }
}

/// The hand-over to one candidate, which says whether it took over: once it has
/// all that this leader wrote, or with what it has.
pub(super) struct Attempt<F> {
    pub(super) to: NodeId,
    pub(super) drained: F,
    pub(super) as_it_is: F,
}

impl<F: Future<Output = bool>> Attempt<F> {
    /// Make it, by what the voters just said. Whether it took over.
    async fn make(self, succession: &Succession, brings: Brings, now: &Account) -> bool {
        let candidate = self.to;
        let (service, by_itself) = brings;
        warn!(
            candidate,
            ?service,
            by_itself,
            ?now,
            primary = succession.streaming.is_some(),
            "This leader can acknowledge nothing or has a damaged page, and a voter does better; \
             yielding leadership"
        );
        metrics::counter!("pgbattery_leadership_yields_attempted").increment(1);
        if succession.streams(candidate, now) {
            self.drained.await
        } else {
            self.as_it_is.await
        }
    }
}

/// Hand over to the candidate that brings the best service, if it does better.
/// After attempts in vain this ends only once another may be made.
///
/// Every voter is asked at once, and one that is gone or on a slow link takes its
/// time not to answer. So what nobody can better is tried as soon as one brings
/// it, and what is better than this leader waits for the others no longer than
/// one round trip takes.
pub(super) async fn look_for_one<F: Future<Output = bool>>(
    peers: RaftRpcClient,
    succession: Succession,
    attempts: Vec<Attempt<F>>,
) {
    let leader = succession.leader;
    let Some(own) = succession.voters.get(&leader).copied() else {
        return;
    };
    let others = succession.would_be(leader, own).others;
    let support = async {
        // Nobody could follow a leader without a primary.
        match succession.streaming {
            Some(_) => peers.supporters_of(own.postgres, &others).await,
            None => BTreeMap::new(),
        }
    };
    let mut support = pin!(support);
    let asked = attempts.into_iter().map(async |attempt| {
        let its = succession.voters.get(&attempt.to)?;
        let would_be = succession.would_be(attempt.to, *its);
        Some((attempt, peers.backing_of(its.raft, &would_be).await?))
    });
    let mut asked: FuturesUnordered<_> = asked.collect();
    let (mut here, mut answers) = (None, Vec::new());
    let mut better: BTreeMap<(Reverse<Brings>, NodeId), (Attempt<F>, Account)> = BTreeMap::new();
    let mut no_longer = pin!(sleep(Duration::MAX));
    let mut tried = false;
    loop {
        if let Some(((Reverse(brings), _), _)) = better.first_key_value()
            && (brings.0 == Service::AsItIs || no_longer.is_elapsed() || asked.is_empty())
            && let Some(((Reverse(brings), _), (attempt, now))) = better.pop_first()
        {
            tried = true;
            if attempt.make(&succession, brings, &now).await {
                return;
            }
            continue;
        }
        tokio::select! {
            biased;
            support = &mut support, if here.is_none() => here = Some(support),
            Some(answer) = asked.next() => answers.extend(answer),
            () = &mut no_longer, if !better.is_empty() => {}
            else => break,
        }
        let Some(support) = &here else {
            continue;
        };
        for (attempt, Backing { holds, voters }) in std::mem::take(&mut answers) {
            let candidate = attempt.to;
            let mut now = Account {
                lineage: succession.lineage,
                ..Account::default()
            };
            now.says(leader, succession.holds.clone());
            now.here = now.hear(support.clone());
            // This leader is among those that a candidate asks. It says anew then
            // what it holds: no less than the candidate can have from it.
            now.there = now.hear(voters);
            now.says(candidate, holds);
            if let Some(brings) = succession.betters(candidate, &now) {
                if better.is_empty() && !tried {
                    no_longer.set(sleep(peers.round_trip()));
                }
                better.insert((Reverse(brings), candidate), (attempt, now));
            } else {
                // Once a second for as long as it lasts.
                debug!(candidate, ?now, "Would serve no better");
            }
        }
    }
    if tried {
        sleep(PAUSE).await;
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use pgbattery_core::WalEnd;

    use super::*;
    use crate::supervisor::WalHistory;

    const LEADER: NodeId = 1;

    const ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 5_433);
    const NOWHERE: Voter = Voter {
        raft: ADDR,
        postgres: ADDR,
    };

    /// Node 1 leads `voters`, of which some stream from it.
    fn led_by_1(voters: u64, streaming: Option<&[NodeId]>) -> Succession {
        Succession {
            lineage: None,
            leader: LEADER,
            voter_sets: vec![(1..=voters).collect()],
            voters: (1..=voters).map(|id| (id, NOWHERE)).collect(),
            others: (2..=voters).collect(),
            streaming: streaming.map(|ids| ids.iter().copied().collect()),
            holds: Some(on_1(120)),
            steady: true,
        }
    }

    /// All WAL of timeline 1 up to `lsn`.
    fn on_1(lsn: u64) -> Holds {
        Holds {
            lineage: 7_000,
            history: WalHistory {
                left: Vec::new(),
                end: WalEnd { timeline: 1, lsn },
            },
            crashed: false,
            recovered_from: None,
            since: 0,
            damaged: false,
        }
    }

    /// The same, and timeline 2 from there on.
    fn on_2_from(fork: u64) -> Holds {
        let mut holds = on_1(fork + 10);
        holds.history.end.timeline = 2;
        holds.history.left.push(WalEnd {
            timeline: 1,
            lsn: fork,
        });
        holds
    }

    /// Whether node `id`, with timeline 1 up to 100, does better than node 1, whom
    /// `here` could follow, if `there` could follow it. Node 1 has timeline 1 up
    /// to 120 unless it says otherwise there.
    fn does_better(
        it: &Succession,
        id: NodeId,
        here: &[NodeId],
        there: &[(NodeId, Option<Holds>)],
    ) -> bool {
        let mut now = Account {
            here: here.iter().copied().collect(),
            ..Account::default()
        };
        now.says(LEADER, it.holds.clone());
        let there = there.iter().cloned();
        now.there = now.hear(there.map(|(id, it)| (id, Support::Follows(it))).collect());
        now.says(id, Some(on_1(100)));
        it.betters(id, &now).is_some()
    }

    #[test]
    fn a_standby_that_reaches_the_missing_ones_takes_over() {
        // Node 3 is being cloned, and nodes 4 and 5 are out of reach.
        let five = led_by_1(5, Some(&[2]));
        let leader = (1, Some(on_1(120)));
        assert!(does_better(
            &five,
            2,
            &[2, 3],
            &[
                (3, None),
                (4, Some(on_1(90))),
                (5, Some(on_1(100))),
                leader.clone()
            ]
        ));
        let one_is_enough_with_this_leader = [(4, Some(on_1(90))), leader];
        assert!(does_better(
            &five,
            2,
            &[2, 3],
            &one_is_enough_with_this_leader
        ));
    }

    /// One that has to be cloned here has to be there, and a hand-over would only
    /// begin the copy anew.
    #[test]
    fn nobody_takes_over_for_a_copy_that_it_takes_there_too() {
        let five = led_by_1(5, Some(&[2]));
        let leader = (1, Some(on_1(120)));
        for busy in [None, Some(on_2_from(50))] {
            let there = [(3, busy), leader.clone()];
            assert!(!does_better(&five, 2, &[2, 3], &there), "{there:?}");
        }
        assert!(!does_better(&five, 2, &[2], &[]));
    }

    /// Node 1 began timeline 2 where node 3 had more, which streamed from the
    /// leader before as node 2 did. Node 1 does not reach node 2.
    #[test]
    fn who_was_left_past_the_fork_takes_over_with_those_who_have_the_same() {
        let three = led_by_1(3, Some(&[]));
        let leader = (1, Some(on_2_from(80)));
        let with_node_2 = [(2, Some(on_1(90))), leader.clone()];
        assert!(does_better(&three, 3, &[3], &with_node_2));
        assert!(
            !does_better(&three, 3, &[3], &[leader]),
            "it would be alone"
        );
    }

    /// Nobody can stream from node 1, whose port is cut off, and those two could
    /// go on. The one with more leads.
    #[test]
    fn two_that_do_not_reach_the_leaders_server_go_on_without_it() {
        let three = led_by_1(3, Some(&[]));
        assert!(does_better(&three, 2, &[], &[(3, Some(on_1(90)))]));
        assert!(does_better(&three, 2, &[], &[(3, Some(on_1(100)))]));
    }

    /// Node 3 has more than node 2, and node 1 does not reach it. Node 2 hands on
    /// to it.
    #[test]
    fn a_candidate_counts_by_the_best_of_those_it_reaches() {
        let three = led_by_1(3, Some(&[]));
        assert!(does_better(&three, 2, &[], &[(3, Some(on_1(110)))]));
        assert!(does_better(&three, 2, &[], &[(3, Some(on_2_from(100)))]));
        let past = [(3, Some(on_2_from(90)))];
        assert!(does_better(&three, 2, &[], &past), "after a copy");
        assert!(
            !does_better(&three, 2, &[2], &past),
            "it takes one here too"
        );
    }

    /// From a leader without a primary any of the others may take over, if a
    /// majority follows, however long that takes.
    #[test]
    fn any_voter_that_has_a_majority_takes_over_from_one_without_a_primary() {
        let three = led_by_1(3, None);
        assert!(does_better(&three, 2, &[2, 3], &[(1, None)]), "a clone");
        let five = led_by_1(5, None);
        assert!(does_better(&five, 2, &[2, 3], &[(1, None), (3, None)]));
        assert!(!does_better(&five, 2, &[2, 3], &[(3, None)]));
        let cannot_say = Account {
            there: BTreeSet::from([1, 3]),
            ..Account::default()
        };
        assert_eq!(five.betters(2, &cannot_say), None);
    }

    /// Node 2 has just cloned node 1, and has yet to stream from it.
    #[test]
    fn nobody_takes_over_from_a_leader_whose_copy_is_done() {
        let three = led_by_1(3, Some(&[]));
        let mut now = Account {
            here: BTreeSet::from([2]),
            there: BTreeSet::from([1]),
            ..Account::default()
        };
        now.says(1, Some(on_2_from(80)));
        now.says(2, Some(on_1(100)));
        assert_eq!(three.betters(2, &now), None, "it is about to clone");
        now.says(2, Some(on_2_from(80)));
        assert_eq!(three.betters(2, &now), None, "it did");
    }

    /// Node 2 led, and wrote on after nobody reached its server any more. Node 1
    /// took over with less, and has yet to hear from node 3.
    #[test]
    fn whoever_could_not_serve_is_not_handed_the_lead_back_for_having_more() {
        let mut three = led_by_1(3, None);
        three.others = vec![2];
        three.holds = Some(on_1(90));
        let one = Some(on_1(90));
        assert!(!does_better(&three, 2, &[3], &[]));
        assert!(does_better(&three, 2, &[3], &[(1, one)]), "it is reached");
    }

    /// Node 1 was upgraded to another `PostgreSQL`, and the others wait to be
    /// cloned. By its positions each could follow the other as it is.
    #[test]
    fn what_is_held_of_another_database_counts_for_nothing() {
        let upgraded = |lsn| Holds {
            lineage: 8_000,
            ..on_1(lsn)
        };
        let mut three = led_by_1(3, Some(&[]));
        three.holds = Some(upgraded(170));
        let mut now = Account {
            lineage: Some(8_000),
            here: BTreeSet::from([2, 3]),
            there: BTreeSet::from([1, 3]),
            ..Account::default()
        };
        now.says(1, three.holds.clone());
        now.says(2, Some(on_1(100)));
        now.says(3, Some(on_1(100)));
        assert_eq!(three.betters(2, &now), None);
        three.streaming = None;
        assert_eq!(three.betters(2, &now), None, "nor without a primary");
        now.says(2, Some(upgraded(170)));
        let cloned = Some((Service::AsItIs, true));
        assert_eq!(three.betters(2, &now), cloned, "node 1 could follow it");
    }

    /// Node 3 streams from it over a slow link, and node 2 is out of its reach.
    /// With this leader alone node 3 would be as slow.
    #[test]
    fn a_leader_that_does_not_keep_its_lease_counts_for_nobody() {
        let mut three = led_by_1(3, Some(&[3]));
        let others = |it: &Succession| {
            let others = it.would_be(3, NOWHERE).others;
            others.into_keys().collect::<Vec<_>>()
        };
        assert_eq!(others(&three), [1, 2]);
        three.steady = false;
        assert_eq!(others(&three), [2]);
        assert!(!does_better(&three, 3, &[3], &[]));
        assert!(does_better(&three, 3, &[3], &[(2, Some(on_1(100)))]));
    }

    fn with_a_damaged_page(holds: Holds) -> Holds {
        Holds {
            damaged: true,
            ..holds
        }
    }

    /// Node 2 has a damaged page as well. It does not lead for it, and confirms
    /// what node 3 writes.
    #[test]
    fn who_has_a_damaged_page_confirms_and_does_not_lead_for_one() {
        let three = led_by_1(3, Some(&[2, 3]));
        let mut now = Account {
            here: BTreeSet::from([2, 3]),
            there: BTreeSet::from([1, 2]),
            ..Account::default()
        };
        now.says(1, Some(on_1(120)));
        now.says(2, Some(with_a_damaged_page(on_1(100))));
        now.says(3, Some(on_1(100)));
        assert_eq!(three.betters(3, &now), None);
        now.says(1, Some(with_a_damaged_page(on_1(120))));
        assert_eq!(three.betters(3, &now), Some((Service::AsItIs, true)));
        now.there = BTreeSet::from([1, 3]);
        let hands_on = Some((Service::AsItIs, false));
        assert_eq!(three.betters(2, &now), hands_on, "to node 3");
        now.says(3, Some(with_a_damaged_page(on_1(100))));
        assert_eq!(three.betters(2, &now), None);
    }

    /// Nodes 4 and 5 are dead, and node 3 has to be cloned: from node 1, which has
    /// a damaged page, it never can be.
    #[test]
    fn a_damaged_leader_without_its_standbys_makes_way_for_any_good_one() {
        let mut five = led_by_1(5, Some(&[2]));
        let good = [(1, Some(on_1(120))), (3, None)];
        assert!(!does_better(&five, 2, &[2, 3], &good));
        let leader = (1, Some(with_a_damaged_page(on_1(120))));
        let damaged = [leader.clone(), (3, None)];
        assert!(does_better(&five, 2, &[2, 3], &damaged));
        five.streaming = Some(BTreeSet::from([2, 3]));
        assert!(does_better(&five, 2, &[2, 3], &damaged), "both stream");
        let serves_as_it_is = !does_better(&five, 2, &[2, 3], &[leader]);
        assert!(serves_as_it_is, "node 2 does not reach node 3");
    }

    /// A joint membership elects by a majority of each set.
    #[test]
    fn a_successor_needs_every_set_of_voters() {
        let mut joint = led_by_1(7, Some(&[2]));
        joint.voter_sets = vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([2, 4, 5, 6, 7])];
        let with = |others: [NodeId; 2]| {
            let [one, other] = others.map(|id| (id, Some(on_1(100))));
            [(1, Some(on_1(120))), one, other]
        };
        assert!(!does_better(&joint, 2, &[2], &with([3, 4])));
        assert!(does_better(&joint, 2, &[2], &with([4, 5])));
    }
}
