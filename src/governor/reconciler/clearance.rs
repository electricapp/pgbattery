//! Clearing a primary to open: what this node answers the leader it follows,
//! and what the members answered this node when it leads.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use super::View;
use crate::governor::network::RaftRpcClient;
use crate::governor::pg_control::PgControl;
use crate::governor::settlement::{
    Answer, AskSettled, Judgement, Settled, SharedFollowing, Unsettled, judge,
};
use crate::governor::state_machine::NodeId;
use crate::observability::spec_trace::{self, SpecEvent};
use crate::supervisor::SettledWal;

/// The answers in one term. One that has settled stays so: only the leader
/// of that term can add to its WAL. One that gave its WAL up may turn out to
/// have it after all, once its server has started.
#[derive(Debug, Default)]
struct Heard {
    term: u64,
    answers: BTreeMap<NodeId, Answer>,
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
        let before = self.answers.get(&voter).copied();
        let settled = matches!(before, Some(Answer::Settled(_)));
        let news = self.term == term && !settled && before != Some(answer);
        if news {
            self.answers.insert(voter, answer);
            self.told = false;
        }
        news
    }
}

#[derive(Debug, Default)]
pub(super) struct Clearance {
    pub(super) following: SharedFollowing,
    heard: Arc<Mutex<Heard>>,
    /// Wakes the loop when an answer came.
    news: Arc<Notify>,
    /// One question at a time to each member: a dead one takes its budget.
    asking: HashMap<NodeId, JoinHandle<()>>,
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

    /// Whether the leader of `term` told this node it is cleared.
    pub(super) fn may_attach(&self, term: u64) -> bool {
        self.following.read().cleared == term
    }

    /// Record where this node's WAL ends under the leader of `term`, once it
    /// takes none from any before. The reconciler alone attaches this node,
    /// and reads the term it acts on under the supervisor lock, so no later
    /// pass follows an older leader.
    pub(super) async fn settle<P: PgControl>(&self, pg: &P, leader: SocketAddr, term: u64) {
        let settled = |wal, given_up| {
            self.has_settled(Settled {
                term,
                wal,
                given_up,
            });
        };
        let unsettled = match pg.settled_wal(leader).await {
            Ok(SettledWal::Nothing) => return settled(None, false),
            Ok(SettledWal::Ends(end)) => return settled(Some(end), false),
            Ok(SettledWal::GaveUp(end)) => return settled(Some(end), true),
            Ok(SettledWal::Attached) => Unsettled::Attached,
            Ok(SettledWal::Replaying) => Unsettled::Replaying,
            Err(e) => {
                warn!(error = %e, "Could not tell where this node's WAL ends");
                Unsettled::NoServer
            }
        };
        self.following.write().unsettled = unsettled;
    }

    pub(super) fn has_settled(&self, settled: Settled) {
        let mut following = self.following.write();
        if following.settled.is_none_or(|old| old.term != settled.term) {
            info!(term = settled.term, wal = ?settled.wal, "Takes WAL from no older leader");
            spec_trace::record(SpecEvent::Settled {
                term: settled.term,
                wal: settled.wal,
            });
        }
        following.settled = Some(settled);
        following.unsettled = Unsettled::default();
    }

    /// Judge this leader by what its voters have answered; `None` while it
    /// cannot place its own WAL.
    pub(super) async fn judge<P: PgControl>(
        &self,
        pg: &P,
        node_id: NodeId,
        view: &View,
    ) -> Option<Judgement> {
        let term = view.term;
        let wal = pg.wal_end().await.ok().flatten();
        let gave_up = wal.is_none() && pg.given_up().await.is_ok_and(|end| end.is_some());
        let mut heard = self.heard.lock();
        heard.enter(term);
        let judgement = (wal.is_some() || gave_up)
            .then(|| judge(node_id, wal, &view.voter_sets, &heard.answers));
        let cleared = judgement == Some(Judgement::Cleared);
        let before = std::mem::replace(&mut heard.cleared, cleared);
        let told = std::mem::replace(&mut heard.told, true);
        let news = !cleared && !told && !heard.answers.is_empty();
        let answers = news.then(|| format!("{:?}", heard.answers));
        drop(heard);
        if let Some(answers) = answers {
            info!(term, ?wal, %answers, "Not cleared to open: waits for all the WAL of a majority");
        }
        if let Some(wal) = wal.filter(|_| cleared && !before) {
            info!(term, ?wal, "Has all the WAL of a majority");
            let voter_sets = view.voter_sets.clone();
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
