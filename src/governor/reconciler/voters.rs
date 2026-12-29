//! Whose copies a commit waits for, also while the voters change.
//!
//! An acknowledged write is on a majority of the voters
//! ([`required_sync_standbys`]): on two servers of two or three voters, on three
//! of four or five. So a voter that leaves four can take a copy along, and one
//! that leaves three or five may take one that the others need. In the same way
//! a second, fourth or sixth voter needs one more copy.

use std::collections::BTreeSet;

use super::replication::{application_names, first, parse_replica_node_id, required_sync_standbys};
use crate::governor::state_machine::NodeId;
use crate::governor::voter_change::{Asked, Behind, SharedVoterChange, VoterChange};
use crate::supervisor::{ReplicationStat, ReplicationState};

#[cfg(kani)]
mod proofs;

/// How many voters a commit that waited for `required` of a list is on at the
/// least besides the leader, with `strangers` on that list who are none.
const fn still_required(required: usize, strangers: usize) -> usize {
    required.saturating_sub(strangers)
}

/// Commits wait for `required` of `standbys`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SyncQuorum {
    pub(super) standbys: BTreeSet<NodeId>,
    pub(super) required: usize,
}

impl SyncQuorum {
    fn of(leader: NodeId, voters: &BTreeSet<NodeId>) -> Self {
        let others = voters.iter().copied().filter(|id| *id != leader);
        let standbys: BTreeSet<NodeId> = others.collect();
        // One that does not vote takes the place of no voter's copy.
        let voteless = usize::from(!voters.contains(&leader));
        Self {
            required: required_sync_standbys(standbys.len() + voteless),
            standbys,
        }
    }

    /// Whether a commit that waited for this is in every majority of `voters`,
    /// however few of those it waited for are among them.
    fn serves(&self, leader: NodeId, voters: &BTreeSet<NodeId>) -> bool {
        let strangers = self.standbys.difference(voters).count();
        still_required(self.required, strangers) >= Self::of(leader, voters).required
    }

    /// Those that serve every one of `sets`: a list made for one of them, the
    /// earliest first, or else one of the voters that all have.
    fn serving(leader: NodeId, sets: &[BTreeSet<NodeId>]) -> Vec<Self> {
        let mut quorums: Vec<Self> = sets.iter().map(|set| Self::of(leader, set)).collect();
        let needy = quorums.iter().filter(|quorum| quorum.required > 0);
        let common = needy.cloned().reduce(|common, other| Self {
            standbys: &common.standbys & &other.standbys,
            required: common.required.max(other.required),
        });
        quorums.extend(common);
        quorums.retain(|quorum| {
            quorum.required <= quorum.standbys.len()
                && sets.iter().all(|set| quorum.serves(leader, set))
        });
        quorums
    }

    /// `synchronous_standby_names` for it.
    pub(super) fn list(&self) -> String {
        first(self.required, &application_names(self.standbys.iter()))
    }

    /// How many of its standbys `stats` shows with what `has` asks.
    fn count(&self, stats: &[ReplicationStat], has: impl Fn(&ReplicationStat) -> bool) -> usize {
        let nodes = stats.iter().filter(|stat| has(stat));
        let nodes = nodes.filter_map(|stat| parse_replica_node_id(&stat.application_name));
        let nodes: BTreeSet<NodeId> = nodes.filter(|id| self.standbys.contains(id)).collect();
        nodes.len()
    }

    /// Whether `PostgreSQL` goes by this list: enough standbys are `sync`, and
    /// none that is not on it.
    fn in_force(&self, stats: &[ReplicationStat]) -> bool {
        let sync = |stat: &ReplicationStat| stat.sync_state.is_sync();
        let designated = stats.iter().filter(|stat| sync(stat)).count();
        let ours = self.count(stats, sync);
        ours >= self.required && ours == designated
    }
}

/// What a pass makes the sync list for.
#[derive(Debug)]
pub(super) struct Plan {
    pub(super) quorum: SyncQuorum,
    /// Sync may not return yet: a change was allowed under async, and too few
    /// standbys stream for the list it needs.
    pub(super) stays_async: bool,
    change: Option<(Asked, Cost)>,
}

/// What the change asked for costs, with the planned list in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cost {
    /// Every commit is where the new voters need it already.
    Nothing,
    /// The new voters have to flush what this primary has.
    Flush,
    /// Too few standbys stream to even ask it of them.
    TooMuch,
}

/// The reconciler's side of a change of voters.
#[derive(Debug, Default)]
pub(super) struct VoterWatch {
    change: SharedVoterChange,
    /// The change the list in force serves, and how far this primary had
    /// flushed when it was first seen to be in force.
    proving: Option<(Asked, Option<u64>)>,
}

impl VoterWatch {
    pub(super) const fn new(change: SharedVoterChange) -> Self {
        Self {
            change,
            proving: None,
        }
    }

    /// Whether somebody waits for an answer.
    pub(super) fn is_asked(&self) -> bool {
        self.change.asked().is_some()
    }

    /// What is asked of the leader of `term`, and where its answer goes.
    pub(super) fn asked_in(&self, term: u64) -> Option<(&VoterChange, Asked)> {
        let asked = self.change.asked().filter(|asked| asked.term == term)?;
        Some((self.change.as_ref(), asked))
    }

    /// An operator lets go of these voters still, and of no other.
    pub(super) fn only_accept(&self, let_go: &BTreeSet<NodeId>) {
        self.change.only_accept(let_go);
    }

    /// Start over: this node leads no primary.
    pub(super) fn reset(&mut self) {
        self.proving = None;
    }

    /// The list for the voters of `sets`, whichever of them Raft ends up with,
    /// and for those of a change asked for in `term`.
    pub(super) fn plan(
        &self,
        leader: NodeId,
        sets: &[BTreeSet<NodeId>],
        term: u64,
        stats: &[ReplicationStat],
        committed_async: bool,
    ) -> Plan {
        let none = BTreeSet::new();
        let latest = sets.last().unwrap_or(&none);
        let mut serving = SyncQuorum::serving(leader, sets).into_iter();
        let now = serving
            .next()
            .unwrap_or_else(|| SyncQuorum::of(leader, latest));
        let plan = |quorum, change| Plan {
            quorum,
            stays_async: false,
            change,
        };
        let Some((_, asked)) = self.asked_in(term) else {
            return plan(now, None);
        };
        if now.serves(leader, &asked.voters) {
            return plan(now, Some((asked, Cost::Nothing)));
        }
        let mut sets = sets.to_vec();
        sets.push(asked.voters.clone());
        let mut both = SyncQuorum::serving(leader, &sets).into_iter();
        let streams = |stat: &ReplicationStat| stat.state == ReplicationState::Streaming;
        let met = |quorum: &SyncQuorum| quorum.count(stats, streams) >= quorum.required;
        if let Some(quorum) = both.clone().find(met) {
            return plan(quorum, Some((asked, Cost::Flush)));
        }
        // A list its standbys do not meet stops every write, which a change is
        // not owed before it is allowed.
        match both.next().filter(|_| self.change.is_allowed()) {
            Some(quorum) => Plan {
                stays_async: committed_async,
                ..plan(quorum, Some((asked, Cost::Flush)))
            },
            None => plan(now, Some((asked, Cost::TooMuch))),
        }
    }

    /// Answer who asked, once the list of `plan` is installed and has
    /// `delivered`: commits wait for it, and the standbys have those that did
    /// not. A leader that `fell_back` to async has no standby to ask.
    pub(super) fn answer(
        &mut self,
        leader: NodeId,
        plan: Plan,
        answering: &BTreeSet<NodeId>,
        stats: &[ReplicationStat],
        delivered: bool,
        fell_back: bool,
    ) {
        let Some((asked, cost)) = plan.change else {
            self.proving = None;
            return;
        };
        // Raft goes by the new voters as soon as it takes the change. Without a
        // majority of them it commits neither that nor anything after it.
        let silent = &asked.voters - answering;
        if silent.len() * 2 >= asked.voters.len() {
            self.change.stay_with_a_quorum(&asked, silent);
            return;
        }
        let costless = cost == Cost::Nothing && (delivered || plan.quorum.required == 0);
        if fell_back || costless {
            self.proving = None;
            self.change.allow(&asked);
            return;
        }
        // The list was in force before this sample if an earlier pass put it
        // there and `PostgreSQL` says so.
        let through = match &self.proving {
            Some((of, through)) if *of == asked && plan.quorum.in_force(stats) => {
                through.or_else(|| stats.iter().map(|stat| stat.primary_flushed).max())
            }
            _ => None,
        };
        let new = SyncQuorum::of(leader, &asked.voters);
        let holds = |stat: &ReplicationStat| through.is_some_and(|through| stat.flushed >= through);
        if new.count(stats, holds) >= new.required {
            self.change.allow(&asked);
        } else {
            self.change.wait_for(&asked, behind(&new, stats, through));
        }
        self.proving = (cost == Cost::Flush && delivered).then_some((asked, through));
    }
}

/// Which of `voters` lack what this primary has flushed `through`, or has now.
fn behind(voters: &SyncQuorum, stats: &[ReplicationStat], through: Option<u64>) -> Vec<Behind> {
    let of = |node: NodeId| {
        let name =
            |stat: &&ReplicationStat| parse_replica_node_id(&stat.application_name) == Some(node);
        let streams = stats.iter().find(name);
        let streams = streams.filter(|stat| stat.state == ReplicationState::Streaming);
        let lacks = |stat: &ReplicationStat| {
            let through = through.unwrap_or(stat.primary_flushed);
            through.saturating_sub(stat.flushed)
        };
        Behind {
            node,
            bytes: streams.map(lacks),
        }
    };
    let voters = voters.standbys.iter().copied().map(of);
    voters.filter(|behind| behind.bytes != Some(0)).collect()
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::supervisor::SyncState;

    const TERM: u64 = 3;

    const fn majority(voters: usize) -> usize {
        voters / 2 + 1
    }

    fn with_leader(mut voters: BTreeSet<NodeId>) -> BTreeSet<NodeId> {
        voters.insert(1);
        voters
    }

    proptest! {
        /// Whoever acknowledges for it, a write is with some voter of every
        /// majority of every set the list serves.
        #[test]
        fn prop_a_commit_is_in_every_majority_of_every_set(
            sets in prop::collection::vec(prop::collection::btree_set(2u64..=9, 0..8), 1..4),
            backwards: bool,
        ) {
            let sets: Vec<_> = sets.into_iter().map(with_leader).collect();
            for quorum in SyncQuorum::serving(1, &sets) {
                let mut standbys: Vec<NodeId> = quorum.standbys.iter().copied().collect();
                // The strangers to a set acknowledge first, or last.
                standbys.sort_by_key(|id| sets.iter().filter(|set| set.contains(id)).count());
                if backwards {
                    standbys.reverse();
                }
                let mut holders: BTreeSet<NodeId> = [1].into();
                holders.extend(standbys.iter().take(quorum.required));
                for voters in &sets {
                    let lacking = voters.difference(&holders).count();
                    prop_assert!(lacking < majority(voters.len()), "{holders:?} of {voters:?}");
                }
            }
        }

        /// A commit is on a majority of the voters. A leader that is none of them,
        /// elected while its own removal was under way, holds a copy besides.
        #[test]
        fn prop_a_commit_is_on_a_majority_of_the_voters(
            others in prop::collection::btree_set(2u64..=9, 1..8),
            votes: bool,
        ) {
            let voters = if votes { with_leader(others) } else { others };
            let required = SyncQuorum::of(1, &voters).required;
            prop_assert_eq!(required + usize::from(votes), majority(voters.len()));
        }

        /// Taking a voter out of an even number needs no other list and no
        /// proof, as a majority of the rest is one less; out of an odd number it
        /// does.
        #[test]
        fn prop_only_an_odd_number_of_voters_pays_for_a_removal(voters in 2u64..=9, gone in 2u64..=9) {
            prop_assume!(gone <= voters);
            let before: BTreeSet<NodeId> = (1..=voters).collect();
            let mut after = before.clone();
            after.remove(&gone);
            let costless = SyncQuorum::of(1, &before).serves(1, &after);
            prop_assert_eq!(costless, voters % 2 == 0);
        }

        /// While one change has yet to commit, some list serves the voters
        /// before it and after it: one more or less, or any number from one, which
        /// needs no copies.
        #[test]
        fn prop_one_change_at_a_time_always_has_a_list(voters in 1u64..=9, more in 1u64..=6) {
            let before: BTreeSet<NodeId> = (1..=voters).collect();
            let more = if voters == 1 { more } else { 1 };
            let after: BTreeSet<NodeId> = (1..=voters + more).collect();
            prop_assert!(!SyncQuorum::serving(1, &[before.clone(), after.clone()]).is_empty());
            prop_assert!(!SyncQuorum::serving(1, &[after, before]).is_empty());
        }
    }

    /// Why no two changes may overlap, nor one replace several voters.
    #[test]
    fn voters_replaced_at_once_can_have_no_list() {
        let sets = [[1, 2, 3].into(), [1, 4, 5].into()];
        assert_eq!(SyncQuorum::serving(1, &sets), []);
    }

    /// A standby that streams and has flushed so far, of a primary at `at`.
    fn standby(id: NodeId, sync_state: SyncState, flushed: u64, at: u64) -> ReplicationStat {
        ReplicationStat {
            application_name: format!("pgbattery_node_{id}"),
            state: ReplicationState::Streaming,
            lag_bytes: 0,
            lag_seconds: 0.0,
            sync_state,
            flushed,
            primary_flushed: at,
        }
    }

    /// Node 1 leads and is asked for a change of voters.
    struct Leader {
        watch: VoterWatch,
        sets: Vec<BTreeSet<NodeId>>,
        term: u64,
        committed_async: bool,
        list: String,
        /// Voters whose Raft does not answer.
        dead: BTreeSet<NodeId>,
    }

    impl Leader {
        fn asked(from: &[NodeId], to: &[NodeId]) -> Self {
            let watch = VoterWatch::default();
            watch.change.ask(Asked {
                term: TERM,
                voters: to.iter().copied().collect(),
                // Means nothing to a leader that is cleared, as this one is.
                accept_write_loss: true,
            });
            Self {
                watch,
                sets: vec![from.iter().copied().collect()],
                term: TERM,
                committed_async: false,
                list: String::new(),
                dead: BTreeSet::new(),
            }
        }

        /// One pass over a sample. Returns whether the change is allowed.
        fn pass(&mut self, stats: &[ReplicationStat]) -> bool {
            let plan = self
                .watch
                .plan(1, &self.sets, self.term, stats, self.committed_async);
            self.list = plan.quorum.list();
            let answering = (1..=9).filter(|id| !self.dead.contains(id)).collect();
            self.watch
                .answer(1, plan, &answering, stats, true, self.committed_async);
            self.watch.change.is_allowed()
        }
    }

    /// Of `voters`, those in `dead` are. Whether `gone` may be removed.
    fn may_leave(voters: &[NodeId], gone: NodeId, dead: &[NodeId]) -> bool {
        let stay: Vec<NodeId> = voters.iter().copied().filter(|id| *id != gone).collect();
        let mut leader = Leader::asked(voters, &stay);
        leader.dead = dead.iter().copied().collect();
        // Who answers matters whatever the mode, and async asks for no proof.
        leader.committed_async = true;
        leader.pass(&[])
    }

    /// Raft would take it and never commit it, nor anything after it: the voters
    /// left have no majority that answers. A dead one may always go.
    #[test]
    fn no_voter_leaves_the_rest_without_a_quorum() {
        assert!(!may_leave(&[1, 2, 3], 2, &[3]));
        assert!(may_leave(&[1, 2, 3], 3, &[3]));
        assert!(!may_leave(&[1, 2, 3, 4, 5], 3, &[4, 5]));
        assert!(may_leave(&[1, 2, 3, 4, 5], 4, &[4, 5]));
        assert!(may_leave(&[1, 2, 3, 4, 5], 3, &[5]));
        assert!(!may_leave(&[1, 2, 3, 4], 2, &[3, 4]));
    }

    /// One voter of three leaves with a copy of what node 4 lacks. Without it the
    /// leader's disk is the only one that has the write.
    #[test]
    fn a_voter_leaves_three_once_the_other_holds_the_wal() {
        let mut leader = Leader::asked(&[1, 3, 4], &[1, 4]);
        assert!(!leader.pass(&[standby(4, SyncState::Async, 50, 100)]));
        assert_eq!(
            leader.list, "FIRST 1 (pgbattery_node_4)",
            "node 3 may no longer acknowledge alone"
        );
        assert!(!leader.pass(&[standby(4, SyncState::Sync, 50, 100)]));
        // What the primary has written since is waited for by the new list.
        assert!(leader.pass(&[standby(4, SyncState::Sync, 100, 120)]));
    }

    /// As long as `PostgreSQL` still goes by the list with node 3 on it, the
    /// next commit can be on nodes 1 and 3 alone.
    #[test]
    fn a_list_not_yet_in_force_proves_nothing() {
        let mut leader = Leader::asked(&[1, 3, 4], &[1, 4]);
        let old = [
            standby(3, SyncState::Sync, 100, 100),
            standby(4, SyncState::Async, 100, 100),
        ];
        for _ in 0..3 {
            assert!(!leader.pass(&old));
        }
    }

    /// Two of five are gone for good. The first leaves once two of the others
    /// hold everything, the second at once: three voters need one copy less.
    #[test]
    fn dead_voters_leave_five_and_then_four() {
        let one = [standby(2, SyncState::Sync, 100, 100)];
        let two = [
            standby(2, SyncState::Sync, 100, 100),
            standby(3, SyncState::Sync, 100, 100),
        ];
        let mut leader = Leader::asked(&[1, 2, 3, 4, 5], &[1, 2, 3, 4]);
        for _ in 0..3 {
            assert!(!leader.pass(&one), "on two of four voters");
        }
        assert!(!leader.pass(&two));
        assert!(leader.pass(&two), "nodes 2 and 3 hold everything");
        assert!(Leader::asked(&[1, 2, 3, 4], &[1, 2, 3]).pass(&one));
    }

    #[test]
    fn a_dead_voter_leaves_four_though_no_standby_streams() {
        assert!(Leader::asked(&[1, 2, 3, 4], &[1, 2, 3]).pass(&[]));
    }

    /// Nobody streams to prove anything, and the change is not refused for
    /// good where the leader falls back to async, which promises no standby.
    #[test]
    fn async_lets_every_change_go() {
        let mut leader = Leader::asked(&[1, 2, 3], &[1, 2]);
        assert!(!leader.pass(&[]));
        assert_eq!(leader.list, "FIRST 1 (pgbattery_node_2, pgbattery_node_3)");
        leader.committed_async = true;
        assert!(leader.pass(&[]));
    }

    /// Three voters need a write on two of them, and four on three. The fourth
    /// may be one of the three: whoever replaces a dead voter does not wait for
    /// it.
    #[test]
    fn a_fourth_voter_raises_the_list_first() {
        let mut leader = Leader::asked(&[1, 2, 3], &[1, 2, 3, 4]);
        let node_3 = |sync| {
            [
                standby(3, SyncState::Sync, 100, 100),
                standby(4, sync, 100, 100),
            ]
        };
        assert!(!leader.pass(&node_3(SyncState::Async)));
        assert!(leader.list.starts_with("FIRST 2 ("), "{}", leader.list);
        assert!(
            !leader.pass(&node_3(SyncState::Async)),
            "two have to be sync"
        );
        assert!(leader.pass(&node_3(SyncState::Sync)));
    }

    #[test]
    fn a_fifth_voter_needs_nothing_more() {
        let mut leader = Leader::asked(&[1, 2, 3, 4], &[1, 2, 3, 4, 5]);
        assert!(leader.pass(&[standby(3, SyncState::Sync, 40, 100)]));
    }

    /// Raft's log has the removal and no majority of the old voters does. Those
    /// can still elect, so the list has to go on serving them.
    #[test]
    fn a_change_that_has_not_committed_is_planned_for_both_ways() {
        let four: BTreeSet<NodeId> = (1..=4).collect();
        let three: BTreeSet<NodeId> = [1, 3, 4].into();
        let watch = VoterWatch::default();
        let list = |sets: &[BTreeSet<NodeId>]| {
            let plan = watch.plan(1, sets, TERM, &[], false);
            plan.quorum.list()
        };
        let both = list(&[four.clone(), three.clone()]);
        assert!(both.starts_with("FIRST 2 ("), "{both}");
        let done = list(std::slice::from_ref(&three));
        assert!(done.starts_with("FIRST 1 ("), "{done}");
        // As in the two halves of a joint membership.
        let grown = list(&[three, four]);
        assert!(grown.starts_with("FIRST 2 ("), "{grown}");
    }

    /// Another leader may have acknowledged writes in between, and this one
    /// weighed none of them.
    #[test]
    fn a_proof_is_worth_nothing_in_a_later_term() {
        let mut leader = Leader::asked(&[1, 3, 4], &[1, 4]);
        let caught_up = [standby(4, SyncState::Sync, 100, 100)];
        assert!(!leader.pass(&caught_up));
        leader.term = TERM + 2;
        for _ in 0..3 {
            assert!(!leader.pass(&caught_up));
        }
    }

    #[test]
    fn whoever_is_behind_is_named() {
        let four = SyncQuorum::of(1, &[1, 3, 4, 5].into());
        let stats = [
            standby(3, SyncState::Sync, 100, 100),
            standby(4, SyncState::Async, 60, 100),
        ];
        let behind_now = behind(&four, &stats, None);
        let of = |node, bytes| Behind { node, bytes };
        assert_eq!(behind_now, [of(4, Some(40)), of(5, None)]);
    }
}
