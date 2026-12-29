//! Clearing a primary to open: what this node answers the leader it follows,
//! and what the members answered this node when it leads.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;

use parking_lot::Mutex;
use pgbattery_core::WalEnd;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use super::View;
use crate::governor::network::RaftRpcClient;
use crate::governor::pg_control::PgControl;
use crate::governor::settlement::{
    Answer, AskSettled, Judgement, SharedFollowing, Unsettled, judge,
};
use crate::governor::state_machine::NodeId;
use crate::governor::voter_change::{Asked, VoterChange};
use crate::observability::spec_trace::{self, SpecEvent};
use crate::supervisor::SettledWal;

/// The answers in one term. One that has settled stays so: only the leader
/// of that term can add to its WAL. One that gave its WAL up may turn out to
/// have it after all, once its server has started.
#[derive(Debug, Default)]
struct Heard {
    term: u64,
    answers: BTreeMap<NodeId, Answer>,
    /// Who left the last question unanswered, whatever it said before.
    silent: BTreeSet<NodeId>,
    /// Those of them an operator said are lost for good.
    let_go: BTreeSet<NodeId>,
    /// This leader is cleared, and stays so: all that is acknowledged from then
    /// on is its own. A voter that attached to it settles no more in this term,
    /// so none could be asked again.
    cleared: bool,
    /// The log says who this leader waits for, as they last answered.
    told: bool,
}

impl Heard {
    /// Forget what an earlier term's voters answered.
    fn enter(&mut self, term: u64) {
        if self.term != term {
            *self = Self {
                term,
                ..Self::default()
            };
        }
    }

    /// Take a voter's answer to the question of `term`; whether it is news.
    fn hear(&mut self, term: u64, voter: NodeId, answer: Answer) -> bool {
        if self.term != term {
            return false;
        }
        if answer == Answer::Silent {
            self.silent.insert(voter);
        } else {
            // It is not lost.
            self.silent.remove(&voter);
            if self.let_go.remove(&voter) {
                // And may have what this leader was cleared without.
                self.cleared = false;
            }
        }
        let before = self.answers.get(&voter).copied();
        let settled = matches!(before, Some(Answer::Settled(_)));
        let news = !settled && before != Some(answer);
        if news {
            self.answers.insert(voter, answer);
            self.told = false;
        }
        news
    }

    /// What a leader whose WAL ends at `own` can tell an operator of the writes
    /// it may lack.
    fn known(&self, own: Option<WalEnd>, others: &[NodeId]) -> Vec<String> {
        let own = own.map_or_else(
            || "It cannot say where its own WAL ends.".to_string(),
            |end| format!("Its own WAL ends at {}.", at(end)),
        );
        std::iter::once(own).chain(self.said(others)).collect()
    }

    /// What is given up for good if a leader whose WAL ends at `own` opens, and
    /// whose word it was.
    fn given_up(&self, own: WalEnd, others: &[NodeId]) -> String {
        let said: Vec<String> = self.said(others).collect();
        format!(
            "Every acknowledged write past {} is given up, where the WAL of the leader ended that \
             opened without them. Whose word that was: {}",
            at(own),
            said.join(" ")
        )
    }

    /// What each of `others` said it has or had.
    fn said(&self, others: &[NodeId]) -> impl Iterator<Item = String> {
        others.iter().map(|id| {
            let said = match self.answers.get(id) {
                Some(Answer::Settled(Some(end))) => format!("holds WAL up to {}", at(*end)),
                Some(Answer::Settled(None)) => "holds nothing that counts".to_string(),
                Some(Answer::GaveUp(end) | Answer::Gone(Some(end))) => {
                    format!("gave up its data and had confirmed WAL up to {}", at(*end))
                }
                Some(Answer::Gone(None)) => {
                    "gave up its data and cannot say what it had confirmed".to_string()
                }
                Some(Answer::NotYet(why)) => format!("has yet to say what it holds ({why:?})"),
                Some(Answer::Silent) | None => {
                    "does not answer, and nobody knows what it had confirmed".to_string()
                }
            };
            format!("Node {id} {said}.")
        })
    }
}

fn at(WalEnd { timeline, lsn }: WalEnd) -> String {
    let (high, low) = (lsn >> 32, lsn & 0xFFFF_FFFF);
    format!("{high:X}/{low:X} on timeline {timeline}")
}

#[derive(Debug, Default)]
pub(super) struct Clearance {
    pub(super) following: SharedFollowing,
    heard: Arc<Mutex<Heard>>,
    /// Wakes the loop when an answer came.
    news: Arc<Notify>,
    /// One question at a time to each member: a dead one takes its budget.
    asking: HashMap<NodeId, JoinHandle<()>>,
    /// Whom this node handed the leadership to, by the term it had it in, since
    /// a leader was last cleared. Those of earlier terms could not win: it
    /// leads again.
    handed_to: BTreeMap<u64, NodeId>,
}

impl Clearance {
    pub(super) fn new(following: SharedFollowing) -> Self {
        Self {
            following,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(super) fn hear(&self, term: u64, voter: NodeId, answer: Answer) {
        let mut heard = self.heard.lock();
        heard.enter(term);
        let news = heard.hear(term, voter, answer);
        drop(heard);
        assert!(news);
    }

    pub(super) fn news(&self) -> Arc<Notify> {
        Arc::clone(&self.news)
    }

    /// Who of those `ahead` is handed the leadership of `term`: the first that
    /// was not in vain already, and one after the other again once all were.
    /// Whoever holds the most may reach this node and too few others to win.
    pub(super) fn hands_to(&mut self, term: u64, ahead: &[NodeId]) -> Option<NodeId> {
        let cleared = self.following.read().cleared;
        self.handed_to.retain(|handed_in, _| *handed_in > cleared);
        let begun = self.handed_to.get(&term).copied();
        if let Some(begun) = begun.filter(|target| ahead.contains(target)) {
            return Some(begun);
        }
        let tried: BTreeSet<NodeId> = self.handed_to.values().copied().collect();
        let mut target = ahead.iter().find(|id| !tried.contains(id));
        if target.is_none() {
            self.handed_to.clear();
            target = ahead.first();
        }
        self.handed_to.extend(target.map(|target| (term, *target)));
        target.copied()
    }

    /// Whom an operator said is lost for good, and who has not answered since.
    pub(super) fn let_go(&self) -> BTreeSet<NodeId> {
        self.heard.lock().let_go.clone()
    }

    /// Whether the leader of `term` told this node it is cleared.
    pub(super) fn may_attach(&self, term: u64) -> bool {
        self.following.read().cleared == term
    }

    /// Record where this node's WAL ends under the leader of `term`, once it
    /// takes none from any before. The reconciler alone attaches this node,
    /// and reads the term it acts on under the supervisor lock, so no later
    /// pass follows an older leader.
    pub(super) async fn settle<P: PgControl>(&self, pg: &P, leader: SocketAddr, term: u64) {
        let settled = |answer| self.has_settled(term, answer);
        let unsettled = match pg.settled_wal(leader).await {
            Ok(SettledWal::Ends(end)) => return settled(Answer::Settled(Some(end))),
            Ok(SettledWal::GaveUp(end)) => return settled(Answer::GaveUp(end)),
            Ok(SettledWal::Gone(end)) => return settled(Answer::Gone(end)),
            Ok(SettledWal::Attached) => Unsettled::Attached,
            Ok(SettledWal::Replaying) => Unsettled::Replaying,
            Err(_) if pg.has_yet_to_be_consistent().await => Unsettled::Replaying,
            Err(e) => {
                warn!(error = %e, "Could not tell where this node's WAL ends");
                Unsettled::NoServer
            }
        };
        self.following.write().unsettled = unsettled;
    }

    pub(super) fn has_settled(&self, term: u64, answer: Answer) {
        let mut following = self.following.write();
        if following.settled.is_none_or(|(old, _)| old != term) {
            info!(term, ?answer, "Takes WAL from no older leader");
            let (wal, gone) = match answer {
                Answer::Settled(wal) => (wal, false),
                Answer::GaveUp(wal) => (Some(wal), false),
                Answer::Gone(wal) => (wal, true),
                Answer::NotYet(_) | Answer::Silent => return,
            };
            spec_trace::record(SpecEvent::Settled { term, wal, gone });
        }
        following.settled = Some((term, answer));
        following.unsettled = Unsettled::default();
    }

    /// Answer a change of voters asked of this leader, which is not cleared and
    /// whose WAL ends at `own`. If an operator accepts that what a voter to go
    /// holds is lost, let go of that voter. One that still answers is not lost.
    pub(super) fn stay_closed(
        &self,
        change: &VoterChange,
        asked: &Asked,
        own: Option<WalEnd>,
        others: &[NodeId],
    ) {
        let mut heard = self.heard.lock();
        let mut known = heard.known(own, others);
        let going = others.iter().filter(|id| !asked.voters.contains(id));
        let (lost, there): (Vec<NodeId>, Vec<NodeId>) =
            going.partition(|id| heard.silent.contains(id));
        if asked.accept_write_loss {
            let answer = there.iter().map(|id| format!("But node {id} answers."));
            known.extend(answer);
        }
        let known = known.join(" ");
        let accepted = own.filter(|_| asked.accept_write_loss && there.is_empty());
        let let_go = accepted.is_some();
        if let Some(own) = accepted {
            let given_up = heard.given_up(own, others);
            for node in lost {
                change.accept(node, &given_up);
                if heard.let_go.insert(node) {
                    warn!(node, %given_up, "An operator lets go of this node");
                    metrics::counter!("pgbattery_write_loss_accepted").increment(1);
                }
            }
        }
        drop(heard);
        change.stay_closed(asked, known, let_go);
    }

    /// Judge this leader, whose own `PostgreSQL` is at `addr`, by what its
    /// voters have answered; `None` while it cannot place its own WAL. A standby
    /// that has yet to be consistent may never be: whoever has settled leads
    /// before it does.
    pub(super) async fn judge<P: PgControl>(
        &mut self,
        pg: &P,
        node_id: NodeId,
        addr: SocketAddr,
        view: &View,
    ) -> Option<Judgement> {
        let term = view.term;
        let wal = pg.wal_end().await.ok().flatten();
        let holds_none = wal.is_none()
            && (pg.has_yet_to_be_consistent().await
                || matches!(
                    pg.settled_wal(addr).await,
                    Ok(SettledWal::GaveUp(_) | SettledWal::Gone(_))
                ));
        let mut heard = self.heard.lock();
        heard.enter(term);
        let before = heard.cleared;
        let judgement = (wal.is_some() || holds_none).then(|| {
            if before && wal.is_some() {
                return Judgement::Cleared;
            }
            let (sets, answers) = (&view.voter_sets, &heard.answers);
            judge(node_id, wal, sets, answers, &heard.let_go)
        });
        let cleared = judgement == Some(Judgement::Cleared);
        heard.cleared = cleared || (before && judgement.is_none());
        let told = std::mem::replace(&mut heard.told, true);
        let news = !cleared && !told && !heard.answers.is_empty();
        let answers = news.then(|| format!("{:?}", heard.answers));
        let still_there = view.voter_sets.iter().map(|set| set - &heard.let_go);
        let voter_sets = still_there.collect();
        drop(heard);
        if cleared {
            self.handed_to.clear();
        }
        if let Some(answers) = answers {
            info!(term, ?wal, %answers, "Not cleared to open: waits for all the WAL of a majority");
        }
        if let Some(wal) = wal.filter(|_| cleared && !before) {
            info!(term, ?wal, "Cleared to open");
            spec_trace::record(SpecEvent::Cleared {
                term,
                wal,
                voter_sets,
            });
        }
        judgement
    }

    /// Ask every member with no question outstanding. A new answer is noted
    /// and wakes the loop, which waits for none of them.
    pub(super) fn ask(
        &mut self,
        peers: &RaftRpcClient,
        members: BTreeMap<NodeId, SocketAddr>,
        ask: AskSettled,
    ) {
        self.asking.retain(|_, asking| !asking.is_finished());
        self.heard.lock().enter(ask.term);
        for (id, addr) in members {
            let (peers, heard) = (peers.clone(), Arc::clone(&self.heard));
            let news = self.news();
            self.asking.entry(id).or_insert_with(|| {
                tokio::spawn(async move {
                    let answer = peers.ask_settled(addr, ask).await;
                    if heard.lock().hear(ask.term, id, answer) {
                        news.notify_one();
                    }
                })
            });
        }
    }
}
