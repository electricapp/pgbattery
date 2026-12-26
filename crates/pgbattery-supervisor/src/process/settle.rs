//! Whether an older leader can still have a commit confirmed here, and where
//! this node's WAL ends once none can.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use pgbattery_core::{Error, Result, WalEnd};

use super::Supervisor;
use super::config_files::{conninfo_address, follows_another};
use super::data_dir;

/// A `synchronous_standby_names` no standby answers to: a primary under it
/// confirms no commit, those already waiting included, and still does not
/// after a restart. Replaced when it next leads.
pub const NO_STANDBY: &str = "FIRST 1 (pgbattery_no_standby)";

/// How often, and how far apart, one pass looks at the startup process.
const STARTUP_LOOKS: u32 = 20;
const STARTUP_LOOK_INTERVAL: Duration = Duration::from_millis(5);

/// This node's WAL, as an older leader left it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettledWal {
    /// The data directory is empty, which no clone cut short leaves it.
    Nothing,
    Ends(WalEnd),
    /// It gave up a directory that held this much, and its server has yet to
    /// show whether it holds that again.
    GaveUp(WalEnd),
    /// What it held is gone, this much if it can say: its directory is between
    /// two databases, or lacks WAL of a leader that leads no longer, or its
    /// server shows that it ends short of that.
    Gone(Option<WalEnd>),
    /// An older leader may still add to it.
    Attached,
    /// It holds more than it can place before it has replayed it.
    Replaying,
}

impl SettledWal {
    /// The answer of a node that gave up `end` and has a database. `holds` is
    /// where its server's WAL ends, if it says so and takes no more.
    #[must_use]
    pub fn having_given_up(end: WalEnd, holds: Option<WalEnd>) -> Self {
        if holds.is_some_and(|holds| holds < end) {
            Self::Gone(Some(end))
        } else {
            Self::GaveUp(end)
        }
    }
}

impl Supervisor {
    /// Where this node's WAL ends, once it takes none but from `leader`.
    ///
    /// What it gave up goes first. It has confirmed nothing since, and what its
    /// directory holds by now does not say what it confirmed before.
    ///
    /// The position is read last, so whatever came in before is in it. It is
    /// what was received: a standby confirms a commit when it flushed it,
    /// replayed or not. A walsender counts a standby by the priority it last
    /// loaded itself, so a priority of zero on all of them says that each has
    /// seen [`NO_STANDBY`].
    ///
    /// # Errors
    /// The server, its configuration, the data directory or the record could
    /// not be read.
    pub async fn settled_wal(&self, leader: SocketAddr) -> Result<SettledWal> {
        let given_up = self.given_up().await?;
        if given_up.is_none() && data_dir::is_empty(&self.config.pg_data_dir) {
            return Ok(SettledWal::Nothing);
        }
        // It may have held the last copy of an acknowledged write.
        if !data_dir::holds_database(&self.config.pg_data_dir)?
            || self.lost_its_source(leader).await?
        {
            return Ok(SettledWal::Gone(given_up));
        }
        if let Some(end) = given_up {
            // Its server may take no session yet.
            let holds = match self.takes_wal_only_from(leader).await {
                Ok(true) => self.session.wal_end().await.ok().flatten(),
                Ok(false) | Err(_) => None,
            };
            return Ok(SettledWal::having_given_up(end, holds));
        }
        if !self.takes_wal_only_from(leader).await? {
            return Ok(SettledWal::Attached);
        }
        let end = self.wal_end().await?;
        Ok(end.map_or(SettledWal::Replaying, SettledWal::Ends))
    }

    /// Whether the running server takes no WAL but from `leader`, and has no
    /// commit confirmed.
    async fn takes_wal_only_from(&self, leader: SocketAddr) -> Result<bool> {
        // The postmaster forks a session with the configuration it has itself,
        // and signals every process before it forks again. So a new session
        // that sees a reload says all of them have been told.
        self.session.invalidate().await;
        let state = self
            .execute_sql(&format!(
                "SELECT CASE \
                 WHEN NOT pg_is_in_recovery() THEN CASE \
                     WHEN current_setting('synchronous_standby_names') = '{NO_STANDBY}' \
                     AND NOT EXISTS (SELECT 1 FROM pg_stat_replication WHERE sync_priority > 0) \
                     THEN 'closed' ELSE 'open' END \
                 WHEN current_setting('primary_conninfo') <> '' AND NOT \
                     starts_with(current_setting('primary_conninfo'), '{address}') \
                 THEN 'open' \
                 WHEN EXISTS (SELECT 1 FROM pg_stat_wal_receiver \
                              WHERE (sender_host, sender_port) = ('{host}', {port})) \
                 THEN 'streams' ELSE 'detached' END",
                address = conninfo_address(leader),
                host = leader.ip(),
                port = leader.port(),
            ))
            .await?;
        // What a restart would attach it to.
        let stays = !follows_another(&self.read_auto_conf().await?, Some(leader));
        match state.trim() {
            "closed" => Ok(true),
            "streams" => Ok(stays),
            "detached" => Ok(stays && self.receives_nothing().await?),
            "open" => Ok(false),
            other => Err(Error::Postgres(format!(
                "Unexpected settled-WAL probe: {other:?}"
            ))),
        }
    }

    /// Whether no walreceiver runs, and none will under a configuration from
    /// before the last reload.
    ///
    /// Startup launches the receiver, and takes a reload in before every
    /// record and every launch. So it acts on the last one if it is seen
    /// waiting to look for WAL again, held in a record, or past two records;
    /// a receiver it launched before is a process by then.
    async fn receives_nothing(&self) -> Result<bool> {
        let mut replayed = HashSet::new();
        for _ in 0..STARTUP_LOOKS {
            let look = self
                .execute_sql(
                    "SELECT CASE WHEN wait_event_type = 'Lock' OR wait_event IN \
                     ('RecoveryRetrieveRetryInterval', 'RecoveryApplyDelay', 'RecoveryPause', \
                      'RecoveryConflictSnapshot', 'RecoveryConflictTablespace', 'BufferPin') \
                     THEN 'seen' ELSE pg_last_wal_replay_lsn()::text END \
                     FROM pg_stat_activity WHERE backend_type = 'startup'",
                )
                .await?;
            let look = look.trim();
            replayed.insert(look.to_owned());
            if look == "seen" || replayed.len() > 2 {
                let receivers = self
                    .execute_sql(
                        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'walreceiver'",
                    )
                    .await?;
                return Ok(receivers.trim() == "0");
            }
            tokio::time::sleep(STARTUP_LOOK_INTERVAL).await;
        }
        Ok(false)
    }

    /// Where the running server's WAL ends, received or written; `None` while
    /// it holds more than it can place, or less than this node gave up. What a
    /// recovery in place wrote is not counted: it may be where lost WAL was.
    ///
    /// # Errors
    /// The server did not answer, or the record could not be read.
    pub async fn wal_end(&self) -> Result<Option<WalEnd>> {
        if self.given_up().await?.is_some() {
            return Ok(None);
        }
        let end = self.session.wal_end().await?;
        Ok(self.recovered_from().await?.or(end))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use pgbattery_core::Rewind;

    use super::super::fakes::supervisor_running;
    use super::*;

    /// The clone may be replacing the last copy of an acknowledged write.
    #[tokio::test]
    async fn a_node_whose_clone_is_unfinished_says_that_what_it_held_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = supervisor_running(dir.path(), &[]);
        let leader = SocketAddr::from(([172, 28, 0, 12], 5_434));
        let empty = supervisor.settled_wal(leader).await.unwrap();
        assert_eq!(empty, SettledWal::Nothing);

        let data = &supervisor.config.pg_data_dir;
        std::fs::write(data.join("PG_VERSION"), "18\n").unwrap();
        data_dir::give_up(data).unwrap();
        let settled = supervisor.settled_wal(leader).await.unwrap();
        assert_eq!(settled, SettledWal::Gone(None));
        data_dir::begin(data).await.unwrap();
        let settled = supervisor.settled_wal(leader).await.unwrap();
        assert_eq!(settled, SettledWal::Gone(None));

        // Nor does it keep the others waiting if it knows what it held.
        let (timeline, lsn) = (3, 700);
        let end = WalEnd { timeline, lsn };
        supervisor.give_up(end, Rewind::None).await.unwrap();
        let settled = supervisor.settled_wal(leader).await.unwrap();
        assert_eq!(settled, SettledWal::Gone(Some(end)));
    }

    /// Its clone may never have begun, or is whole, and then all of it is there
    /// once the server runs. Rewound, it waits for WAL that only one leader has.
    #[tokio::test]
    async fn a_directory_that_may_hold_it_after_all_is_not_gone() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = supervisor_running(dir.path(), &[]);
        let leader = SocketAddr::from(([172, 28, 0, 12], 5_434));
        let another = SocketAddr::from(([172, 28, 0, 13], 5_434));
        std::fs::write(supervisor.config.pg_data_dir.join("PG_VERSION"), "18\n").unwrap();
        let (timeline, lsn) = (3, 700);
        let end = WalEnd { timeline, lsn };
        for (rewind, settled) in [
            (Rewind::None, SettledWal::GaveUp(end)),
            (Rewind::Onto(leader), SettledWal::GaveUp(end)),
            (Rewind::Onto(another), SettledWal::Gone(Some(end))),
        ] {
            supervisor.give_up(end, rewind).await.unwrap();
            assert_eq!(supervisor.settled_wal(leader).await.unwrap(), settled);
        }
    }
}
