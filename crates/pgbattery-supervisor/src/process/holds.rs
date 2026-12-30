//! What a node holds, for whoever has to tell which node could follow which.
//!
//! It stays the same while the node copies a database, which can take hours and
//! keeps the supervisor busy: the copy is made beside what is there.

use std::io;
use std::path::Path;
use std::sync::Arc;

use pgbattery_core::{GaveWayTo, GivenUp, WalEnd};
use serde::{Deserialize, Serialize};

use super::controldata::{read_stopped_wal_end, read_system_identifier};
use super::former_primary::is_marked_crashed;
use super::given_up::{GivenUpStore, load};
use super::standing::{WalHistory, WalStanding};
use super::whereabouts::Whereabouts;
use super::{Supervisor, damage};
use crate::session::SqlSession;

/// What a node's directory holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Holds {
    /// Of which database it is (`read_system_identifier`). An upgrade of
    /// `PostgreSQL` makes another one, whose positions mean something else.
    pub lineage: u64,
    pub history: WalHistory,
    /// Whether it crashed as a primary, and has followed nobody since.
    pub crashed: bool,
    /// Where its WAL ended as it did, if it recovered in place.
    pub recovered_from: Option<WalEnd>,
    /// Where the oldest WAL begins that it still has.
    pub since: u64,
    /// Whether it is known to have a damaged page: nobody can be cloned from it.
    pub damaged: bool,
}

impl Holds {
    /// Where the WAL ends that counts: not what a recovery in place wrote.
    #[must_use]
    pub fn end(&self) -> WalEnd {
        let recovered_from = self.recovered_from.filter(|_| self.crashed);
        recovered_from.unwrap_or(self.history.end)
    }

    /// Whether this node could stream from `leader` without a copy: all it holds
    /// is on that one's history, which goes on from there without a gap. A leader
    /// answers for what counts, and is not cleared if somebody has more.
    #[must_use]
    pub fn follows(&self, leader: &Self) -> bool {
        let ours = &self.history;
        let theirs = WalHistory {
            left: leader.history.left.clone(),
            end: leader.end(),
        };
        let standing = WalStanding::of_node(ours, self.crashed, self.recovered_from, &theirs);
        matches!(standing, WalStanding::On(_)) && leader.since <= ours.end.lsn
    }
}

/// Where the WAL in the oldest segment in `pg_wal` begins, whatever its timeline.
fn oldest(pg_wal: &Path) -> io::Result<Option<u64>> {
    let mut oldest: Option<(u64, u64, u64)> = None;
    for entry in std::fs::read_dir(pg_wal)? {
        let entry = entry?;
        let name = entry.file_name();
        let hex = |digits| u64::from_str_radix(name.to_str()?.get(digits)?, 16).ok();
        if name.len() == 24
            && let (Some(id), Some(segment)) = (hex(8..16), hex(16..24))
            && oldest.is_none_or(|(old_id, old, _)| (id, segment) < (old_id, old))
        {
            oldest = Some((id, segment, entry.metadata()?.len()));
        }
    }
    Ok(oldest.map(|(id, segment, length)| (id << 32) + segment * length))
}

/// Says what a node holds, to whoever cannot be lent its supervisor.
pub struct Holdings {
    session: SqlSession,
    home: Whereabouts,
    given_up: Arc<dyn GivenUpStore>,
}

impl std::fmt::Debug for Holdings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Holdings").finish_non_exhaustive()
    }
}

impl Holdings {
    /// `None` if it cannot say, or has yet to get back what it gave up.
    pub async fn now(&self) -> Option<Holds> {
        let recovered_from = match load(&self.given_up).await.ok()? {
            None => None,
            Some(GivenUp { end, to }) => match to {
                GaveWayTo::Backup => return None,
                GaveWayTo::Recovery => Some(end),
            },
        };
        let place = self.home.place();
        let end = match self.session.wal_end().await {
            Ok(end) => end?,
            Err(_) => read_stopped_wal_end(&place.programs, &place.data_dir)
                .await
                .ok()??,
        };
        let damaged = match self.session.execute_sql(&damage::has_met_one()).await {
            Ok(answer) => answer.trim() == "t",
            Err(_) => damage::is_marked(&place.data_dir),
        };
        let lineage = read_system_identifier(&place.programs, &place.data_dir).await;
        let history = WalHistory::to(end, &place.data_dir).await?;
        let pg_wal = place.data_dir.join("pg_wal");
        let since = tokio::task::spawn_blocking(move || oldest(&pg_wal));
        Some(Holds {
            lineage: lineage.ok()??,
            history,
            crashed: is_marked_crashed(&place.data_dir).await,
            recovered_from,
            since: since.await.ok()?.ok()??,
            damaged,
        })
    }
}

impl Supervisor {
    /// Says what this node holds while this supervisor is busy.
    #[must_use]
    pub fn holdings(&self) -> Holdings {
        Holdings {
            session: SqlSession::new(Arc::clone(self.session.target())),
            home: self.home.whereabouts(),
            given_up: Arc::clone(&self.given_up),
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    const fn end(timeline: u32, lsn: u64) -> WalEnd {
        WalEnd { timeline, lsn }
    }

    fn holds(left: &[WalEnd], end: WalEnd) -> Holds {
        Holds {
            lineage: 7_000,
            history: WalHistory {
                left: left.to_vec(),
                end,
            },
            crashed: false,
            recovered_from: None,
            since: 0,
            damaged: false,
        }
    }

    /// Node 1 led timeline 1 and wrote on after node 3 had begun timeline 2, and
    /// node 2 has all of it but the end.
    #[test]
    fn who_wrote_past_the_fork_is_followed_by_who_streamed_from_it() {
        let (first, second) = (holds(&[], end(1, 500)), holds(&[], end(1, 400)));
        let third = holds(&[end(1, 300)], end(2, 350));
        assert!(second.follows(&first));
        assert!(!first.follows(&second), "it would have to give up the end");
        for node in [&first, &second] {
            assert!(!node.follows(&third) && !third.follows(node));
        }
    }

    /// A disk lost WAL that it had sent: what is there now ends before the fork.
    #[test]
    fn a_crashed_primary_that_lost_wal_follows_nobody_as_it_is() {
        let leader = holds(&[end(1, 300)], end(2, 350));
        let mut behind = holds(&[], end(1, 200));
        assert!(behind.follows(&leader));
        behind.crashed = true;
        assert!(!behind.follows(&leader));
    }

    /// It crashed at 200 and wrote up to 500 as it recovered. Whoever has more than
    /// 200 has WAL that it lacks.
    #[test]
    fn what_a_recovery_in_place_wrote_does_not_count() {
        let mut recovered = holds(&[], end(1, 500));
        recovered.crashed = true;
        recovered.recovered_from = Some(end(1, 200));
        assert_eq!(recovered.end(), end(1, 200));
        assert!(holds(&[], end(1, 200)).follows(&recovered));
        assert!(!holds(&[], end(1, 300)).follows(&recovered));
        recovered.crashed = false;
        assert_eq!(
            recovered.end(),
            end(1, 500),
            "it has followed a leader since"
        );
    }

    #[test]
    fn nobody_follows_a_node_that_has_recycled_what_comes_next() {
        let behind = holds(&[], end(1, 200));
        let mut leader = holds(&[], end(1, 500));
        leader.since = 200;
        assert!(behind.follows(&leader));
        leader.since = 201;
        assert!(!behind.follows(&leader));
    }

    /// Segments go by their number: a later timeline has the older one here.
    #[test]
    fn the_oldest_wal_is_told_from_the_names_of_the_segments() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(oldest(dir.path()).unwrap(), None);
        for name in [
            "000000010000000100000003",
            "000000020000000100000002",
            "000000010000000100000001.partial",
            "00000002.history",
        ] {
            std::fs::write(dir.path().join(name), [0; 1_024]).unwrap();
        }
        let oldest = oldest(dir.path()).unwrap();
        assert_eq!(oldest, Some((1 << 32) + 2 * 1_024));
    }
}
