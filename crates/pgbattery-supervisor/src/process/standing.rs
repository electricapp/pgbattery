//! Where this node's WAL stands against a leader's history.
//!
//! `PostgreSQL` counts a standby before it has compared the two. A walreceiver
//! opens by reporting its own position as flushed, and the primary releases
//! every commit up to there before it tells a standby that is past the fork
//! that its timeline ended earlier. So a standby gets the name a sync list
//! counts it by only where [`Supervisor::standing_against`] has found it on
//! the leader's history, and only for that leader's timeline (`sync_name`).

use std::net::SocketAddr;
use std::path::Path;

use pgbattery_core::{WalEnd, parse_hex32, parse_lsn};
use serde::{Deserialize, Serialize};
use tokio::fs;

use super::Supervisor;
use super::controldata::{read_pages_end, read_stopped_wal_end};
use super::timelines::history_file_name;

#[cfg(kani)]
mod proofs;

/// The way a server's WAL came: where it left each earlier timeline, oldest
/// first, and where it ends now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalHistory {
    pub left: Vec<WalEnd>,
    pub end: WalEnd,
}

impl WalHistory {
    /// What a primary is asked for: its timeline and position on the first
    /// line, and below them that timeline's history file, which timeline 1
    /// does not have.
    const SQL: &'static str = "SELECT left(file, 8) || '|' || lsn || E'\\n' || \
         coalesce(pg_read_file('pg_wal/' || left(file, 8) || '.history', 0, 1048576, true), '') \
         FROM (SELECT pg_current_wal_lsn() AS lsn, pg_walfile_name(pg_current_wal_lsn()) AS file) \
         AS at;";

    fn parse(reply: &str) -> Option<Self> {
        let (at, file) = reply.split_once('\n').unwrap_or((reply, ""));
        let (timeline, lsn) = at.split_once('|')?;
        let end = WalEnd {
            timeline: parse_hex32(timeline)?,
            lsn: parse_lsn(lsn)?,
        };
        Self::ending_at(end, file)
    }

    /// The history that leads to `end` in the directory `data`.
    pub(super) async fn to(end: WalEnd, data: &Path) -> Option<Self> {
        let file = if end.timeline == 1 {
            String::new()
        } else {
            let name = history_file_name(end.timeline);
            let path = data.join("pg_wal").join(name);
            fs::read_to_string(path).await.ok()?
        };
        Self::ending_at(end, &file)
    }

    /// The history that the history file of `end`'s timeline leads to it.
    pub(super) fn ending_at(end: WalEnd, file: &str) -> Option<Self> {
        let written = file
            .lines()
            .filter(|line| !line.trim().is_empty() && !line.starts_with('#'));
        let left = written.map(|line| {
            let mut fields = line.split_whitespace();
            Some(WalEnd {
                timeline: fields.next()?.parse().ok()?,
                lsn: parse_lsn(fields.next()?)?,
            })
        });
        let left: Vec<WalEnd> = left.collect::<Option<_>>()?;
        // Without its file a later timeline's past is unknown, not empty.
        (end.timeline == 1 || !left.is_empty()).then_some(Self { left, end })
    }

    /// Where this history leaves `timeline`, or ends on it.
    ///
    /// The lowest position from there on. A server that is headed for a newer
    /// timeline and promotes before it gets there writes down where that one
    /// began, further on than where it turned away itself.
    pub(super) fn until(&self, timeline: u32) -> Option<WalEnd> {
        let ends = self.left.iter().chain([&self.end]);
        let from = ends.skip_while(|end| end.timeline != timeline);
        let lsn = from.map(|end| end.lsn).min()?;
        Some(WalEnd { timeline, lsn })
    }

    /// The timeline the WAL just before `lsn` was written on: the newest that
    /// began before it.
    pub(super) fn timeline_before(&self, lsn: u64) -> u32 {
        let later = self.left.iter().rev().take_while(|left| left.lsn >= lsn);
        later.last().map_or(self.end.timeline, |left| left.timeline)
    }

    /// The last position both histories went through, on the newest timeline
    /// they share.
    #[must_use]
    pub fn fork_with(&self, other: &Self) -> Option<WalEnd> {
        let mut newest_first = std::iter::once(&self.end).chain(self.left.iter().rev());
        newest_first.find_map(|ours| {
            let (ours, theirs) = (self.until(ours.timeline)?, other.until(ours.timeline)?);
            Some(ours.min(theirs))
        })
    }

    /// Whether this ends before the point where `other` leaves its timeline.
    #[must_use]
    pub fn is_short_of(&self, other: &Self) -> bool {
        let left = other.until(self.end.timeline);
        left.is_some_and(|left| self.end < left)
    }
}

/// WAL of this node's that the leader's history does not have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Divergence {
    pub held: WalEnd,
    pub fork: WalEnd,
}

/// Where a node stands against a leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalStanding {
    /// All of its WAL is on the history of the leader, which writes on this
    /// timeline.
    On(u32),
    /// It runs past the point where the two part.
    Past(Divergence),
    /// It has received WAL past that point and replayed none of it. That may be
    /// the beginning of a record whose primary died, which counts as received,
    /// holds nothing, and is forgotten with a restart. Whole records are replayed
    /// then, and it is [`Self::Past`].
    Unreplayed,
    /// It crashed as a primary, and ends before the point where the leader left
    /// its timeline. A standby is sent only what its primary has flushed, so
    /// this node lost WAL, and what its files hold past there is not the
    /// leader's.
    Short,
    /// Where its own WAL ends is not known until it has replayed it.
    Unplaced,
    /// The leader's history could not be read, or a node that crashed as a
    /// primary has yet to replay its own.
    Unknown,
}

impl WalStanding {
    /// Where a node stands whose WAL came by `ours`. One that `crashed` as a
    /// primary and has followed nobody since may have lost some; if it recovered
    /// in place, that ended where it `recovered_from`.
    #[must_use]
    pub fn of_node(
        ours: &WalHistory,
        crashed: bool,
        recovered_from: Option<WalEnd>,
        leaders: &WalHistory,
    ) -> Self {
        if crashed {
            Self::of_crashed_primary(ours, recovered_from, leaders)
        } else {
            Self::of(ours, leaders)
        }
    }

    pub(super) fn of(ours: &WalHistory, leaders: &WalHistory) -> Self {
        match ours.fork_with(leaders) {
            Some(fork) if fork == ours.end => Self::On(leaders.end.timeline),
            Some(fork) => Self::Past(Divergence {
                held: ours.end,
                fork,
            }),
            // Every history begins on timeline 1.
            None => Self::Unknown,
        }
    }

    /// The same of a node that crashed as a primary. If it recovered in place,
    /// what it had ended where it `recovered_from`, and all past that is its own.
    fn of_crashed_primary(
        ours: &WalHistory,
        recovered_from: Option<WalEnd>,
        leaders: &WalHistory,
    ) -> Self {
        let left = ours.left.clone();
        let end = recovered_from.unwrap_or(ours.end);
        if (WalHistory { left, end }).is_short_of(leaders) {
            Self::Short
        } else {
            Self::of(ours, leaders)
        }
    }
}

impl Supervisor {
    /// Compare this node's WAL, its server running or stopped, with the
    /// history of the primary at `leader`.
    pub(super) async fn standing_against(&self, leader: SocketAddr) -> WalStanding {
        // Ours first: the leader's only grows.
        let ours = self.own_history().await;
        let Some(leaders) = self.history_of(leader).await else {
            return WalStanding::Unknown;
        };
        let crashed_as_primary = self.crashed_as_primary().await;
        let Some(ours) = ours else {
            if crashed_as_primary {
                return WalStanding::Unknown;
            }
            // Received and not replayed yet. Startup asks for a timeline only
            // when all it holds is on the way there, so nothing else does: a
            // start sees to that too (`forget_timelines_outrun`).
            let received = self.timeline_received_from(leader).await;
            return if received == Some(leaders.end.timeline) {
                WalStanding::On(leaders.end.timeline)
            } else {
                WalStanding::Unplaced
            };
        };
        let Ok(recovered_from) = self.recovered_from().await else {
            return WalStanding::Unknown;
        };
        let standing = WalStanding::of_node(&ours, crashed_as_primary, recovered_from, &leaders);
        if let WalStanding::Past(Divergence { held, fork }) = standing {
            tracing::warn!(%leader, ?held, ?fork, "This node's WAL runs past the leader's history");
            if self.has_replayed_nothing_past(fork.lsn).await {
                return WalStanding::Unreplayed;
            }
        }
        if standing == WalStanding::Short {
            let end = ours.end;
            tracing::error!(%leader, ?end, "This crashed primary lost WAL that it had sent");
        }
        standing
    }

    /// Whether this is a running standby whose replay is no further than `lsn`.
    async fn has_replayed_nothing_past(&self, lsn: u64) -> bool {
        // A primary goes on naming where its replay as a standby ended.
        let sql = "SELECT pg_last_wal_replay_lsn() WHERE pg_is_in_recovery();";
        let replayed = self.execute_sql(sql).await.ok();
        let replayed = replayed.and_then(|at| parse_lsn(at.trim()));
        replayed.is_some_and(|replayed| replayed <= lsn)
    }

    /// The timelines newer than this node's own that it has a history of, and
    /// that the leader's went past without: promotions that came to nothing.
    ///
    /// Startup heads for the newest timeline it hears of, and from there only
    /// for one that branched off that. A standby that heard of one of these
    /// gets nothing from `leader` before it restarts without the file.
    pub(super) async fn dead_branches(&self, leader: SocketAddr) -> Vec<u32> {
        let (Some(ours), Some(leaders)) = (self.own_history().await, self.history_of(leader).await)
        else {
            return Vec::new();
        };
        self.dead_after(ours.end.timeline, &leaders).await
    }

    /// The same of a node on timeline `own`.
    pub(super) async fn dead_after(&self, own: u32, leaders: &WalHistory) -> Vec<u32> {
        let mut dead = Vec::new();
        for timeline in own + 1..leaders.end.timeline {
            let passed = leaders.left.iter().any(|left| left.timeline == timeline);
            if !passed && self.knows_history_of(timeline).await {
                dead.push(timeline);
            }
        }
        dead
    }

    /// The history of the primary at `leader`; `None` if there is none that
    /// answers.
    pub(super) async fn history_of(&self, leader: SocketAddr) -> Option<WalHistory> {
        let reply = self.query_peer(leader, WalHistory::SQL).await;
        reply.as_deref().and_then(WalHistory::parse)
    }

    pub(super) async fn own_history(&self) -> Option<WalHistory> {
        let end = if self.has_postmaster() {
            self.session.wal_end().await.ok()??
        } else {
            let stopped = read_stopped_wal_end(&self.config.pg_bin_dir, &self.config.pg_data_dir);
            stopped.await.ok()??
        };
        WalHistory::to(end, &self.config.pg_data_dir).await
    }

    /// The way to where the pages of this directory go. A standby that has yet
    /// to be consistent holds WAL up to there, or has lost it.
    pub(super) async fn pages_history(&self) -> Option<WalHistory> {
        let end = read_pages_end(&self.config.pg_bin_dir, &self.config.pg_data_dir);
        WalHistory::to(end.await.ok()??, &self.config.pg_data_dir).await
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    const fn at(timeline: u32, lsn: u64) -> WalEnd {
        WalEnd { timeline, lsn }
    }

    fn history(left: &[WalEnd], end: WalEnd) -> WalHistory {
        WalHistory {
            left: left.to_vec(),
            end,
        }
    }

    /// Word for word what `psql` prints for a primary on its third timeline.
    #[test]
    fn a_history_reads_from_the_leaders_answer() {
        let reply = "00000003|0/5003A10\n\
                     1\t0/4001EF0\tno recovery target specified\n\n\
                     2\t0/5000148\tno recovery target specified";
        assert_eq!(
            WalHistory::parse(reply),
            Some(history(
                &[at(1, 0x0400_1EF0), at(2, 0x0500_0148)],
                at(3, 0x0500_3A10)
            ))
        );
        assert_eq!(
            WalHistory::parse("00000001|0/5003A10"),
            Some(history(&[], at(1, 0x0500_3A10)))
        );
    }

    #[test]
    fn an_unreadable_history_is_no_history() {
        for reply in [
            "",
            "00000003",
            "00000003|",
            // Its history file is gone, or holds a placeholder.
            "00000003|0/5003A10",
            "00000003|0/5003A10\n# pgbattery: timeline 3 is held",
            "00000003|0/5003A10\n1\t0/4001EF0\treason\n2",
        ] {
            assert_eq!(WalHistory::parse(reply), None, "{reply}");
        }
    }

    /// The point that counts is where the leader left the timeline this node
    /// is on, however many timelines ago, and never the leader's position.
    #[test]
    fn a_node_is_on_a_history_up_to_where_that_left_its_timeline() {
        let leaders = history(&[at(1, 100), at(2, 200)], at(4, 900));
        for ours in [
            history(&[], at(1, 100)),
            history(&[], at(1, 7)),
            history(&[at(1, 100)], at(2, 200)),
            history(&[at(1, 100), at(2, 200)], at(4, 900)),
        ] {
            assert_eq!(
                WalStanding::of(&ours, &leaders),
                WalStanding::On(4),
                "{ours:?}"
            );
        }
        // All of them behind the leader's position, but the last.
        for (ours, fork) in [
            (history(&[], at(1, 101)), at(1, 100)),
            (history(&[at(1, 100)], at(2, 201)), at(2, 200)),
            // Headed for timeline 2 and promoted before it got there: the file
            // it wrote says both.
            (history(&[at(1, 100), at(2, 80)], at(5, 85)), at(2, 80)),
            // Its own promotion, onto a timeline the leader never had.
            (history(&[at(1, 90)], at(3, 95)), at(1, 90)),
            (history(&[at(1, 100), at(2, 150)], at(3, 160)), at(2, 150)),
            (history(&[at(1, 100), at(2, 200)], at(4, 901)), at(4, 900)),
        ] {
            assert_eq!(
                WalStanding::of(&ours, &leaders),
                WalStanding::Past(Divergence {
                    held: ours.end,
                    fork
                }),
                "{ours:?}"
            );
        }
    }

    /// Node 1 stopped on timeline 1, and the leader came to 4 from there by
    /// 3. What it has of 2 is a dead end, a placeholder of 2 is not, and 3 is
    /// on the way.
    #[tokio::test]
    async fn a_timeline_the_leader_went_past_without_is_a_dead_branch() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = super::super::fakes::supervisor_running(dir.path(), &[]);
        let forks = [at(1, 0x0400_1EF0), at(3, 0x0500_0148)];
        let leaders = history(&forks, at(4, 0x0500_3A10));
        let pg_wal = dir.path().join("data/pg_wal");
        std::fs::create_dir(&pg_wal).unwrap();
        for timeline in [2, 3] {
            let history = pg_wal.join(history_file_name(timeline));
            std::fs::write(history, "1\t0/4001EF0\treason\n").unwrap();
        }
        assert_eq!(supervisor.dead_after(1, &leaders).await, [2]);

        supervisor.forget_history_of(2).await.unwrap();
        assert_eq!(supervisor.dead_after(1, &leaders).await, [0; 0]);
        supervisor.prepare_promotion_onto(3).await.unwrap();
        assert_eq!(supervisor.dead_after(1, &leaders).await, [0; 0]);
    }

    /// A crashed primary with everything it sent ends at the fork or past it. A
    /// standby is often behind, and streams the rest.
    #[test]
    fn a_crashed_primary_short_of_the_fork_lost_wal() {
        let leaders = history(&[at(1, 100)], at(2, 900));
        let standing =
            |lsn, from| WalStanding::of_crashed_primary(&history(&[], at(1, lsn)), from, &leaders);
        assert_eq!(standing(99, None), WalStanding::Short);
        assert_eq!(standing(100, None), WalStanding::On(2));
        let (held, fork) = (at(1, 101), at(1, 100));
        let past = WalStanding::Past(Divergence { held, fork });
        assert_eq!(standing(101, None), past);
        // It recovered in place, and wrote on from there.
        assert_eq!(standing(101, Some(at(1, 100))), past);
        assert_eq!(standing(101, Some(at(1, 99))), WalStanding::Short);
        let standby = history(&[], at(1, 99));
        assert_eq!(WalStanding::of(&standby, &leaders), WalStanding::On(2));
    }

    /// The same of a leader. It has nothing of timeline 1 past 80, whatever
    /// position it says it left that at.
    #[test]
    fn a_leader_left_a_timeline_where_it_was_when_it_turned_away() {
        let leaders = history(&[at(1, 100), at(2, 80)], at(3, 900));
        let ours = history(&[], at(1, 90));
        assert_eq!(
            WalStanding::of(&ours, &leaders),
            WalStanding::Past(Divergence {
                held: at(1, 90),
                fork: at(1, 80)
            })
        );
        let ours = history(&[], at(1, 80));
        assert_eq!(WalStanding::of(&ours, &leaders), WalStanding::On(3));
    }
}
