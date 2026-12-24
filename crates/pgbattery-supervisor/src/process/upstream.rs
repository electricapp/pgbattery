//! Whom a running standby takes WAL from.

use std::net::SocketAddr;
use std::time::Duration;

use pgbattery_core::{Error, Result};

use super::Supervisor;
use super::config_files::{follows_another, without_sync_name, without_upstream};

/// How long a walreceiver told to end may take: it flushes what it received.
const RECEIVER_END_BUDGET: Duration = Duration::from_secs(2);

/// How long between looks at whether it has.
const RECEIVER_END_POLL: Duration = Duration::from_millis(10);

/// Every walreceiver not at `leader`, or every one for `None`. One yet to
/// connect has no `sender_host`, and before `PostgreSQL` 19 no row in
/// `pg_stat_wal_receiver` at all. It counts if `connecting`.
fn receivers_elsewhere_sql(leader: Option<SocketAddr>, connecting: bool) -> String {
    let at_leader = leader.map_or_else(
        || "false".to_string(),
        |leader| {
            format!(
                "r.sender_host = '{}' AND r.sender_port = {}",
                leader.ip(),
                leader.port()
            )
        },
    );
    let connected = if connecting {
        ""
    } else {
        " AND r.sender_host IS NOT NULL"
    };
    format!(
        "SELECT a.pid FROM pg_stat_activity a LEFT JOIN pg_stat_wal_receiver r USING (pid) \
         WHERE a.backend_type = 'walreceiver' AND ({at_leader}) IS NOT TRUE{connected};"
    )
}

impl Supervisor {
    /// Take WAL from no primary but the one at `leader`, or from nobody: clear
    /// a `primary_conninfo` that names another, which holds over a restart, and
    /// end its walreceiver. Idempotent, and nothing to a standby that follows
    /// `leader`.
    ///
    /// What a former primary still writes may be past the point the new leader
    /// forks at, and what a standby confirms to it may be nowhere else. Startup
    /// ends the receiver by itself, but only once it has replayed all that was
    /// received: a query on this standby can hold that back for
    /// `max_standby_streaming_delay`.
    ///
    /// # Errors
    /// The configuration could not be changed, or the receiver not ended.
    pub async fn take_wal_only_from(&self, leader: Option<SocketAddr>) -> Result<()> {
        let left = self
            .rewrite_auto_conf(|existing| {
                if follows_another(existing, leader) {
                    without_upstream(existing)
                } else {
                    existing.to_string()
                }
            })
            .await?;
        if left {
            tracing::info!(new_leader = ?leader, "Left the former primary");
        }
        if !self.has_postmaster() {
            return Ok(());
        }
        if left {
            self.reload_config().await?;
        }
        let elsewhere = receivers_elsewhere_sql(leader, left || leader.is_none());
        let ended = async {
            loop {
                let receiver = self.execute_sql(&elsewhere).await?;
                let Some(pid) = receiver.lines().next() else {
                    return Ok(());
                };
                // Again, for a pass that died before it could: startup would
                // open the receiver anew on the settings it last loaded.
                self.reload_config().await?;
                // It may have ended by itself since: the next look tells.
                if let Err(e) = self.terminate_process(pid).await {
                    tracing::warn!(error = %e, pid, "Could not signal the walreceiver");
                }
                tokio::time::sleep(RECEIVER_END_POLL).await;
            }
        };
        tokio::time::timeout(RECEIVER_END_BUDGET, ended)
            .await
            .map_err(|_| {
                Error::Postgres("The former primary's walreceiver does not end".to_string())
            })?
    }

    /// The timeline this standby's walreceiver gets from `leader`, if it does.
    pub(super) async fn timeline_received_from(&self, leader: SocketAddr) -> Option<u32> {
        let received = format!(
            "SELECT received_tli FROM pg_stat_wal_receiver \
             WHERE status = 'streaming' AND sender_host = '{}' AND sender_port = {};",
            leader.ip(),
            leader.port()
        );
        self.execute_sql(&received).await.ok()?.trim().parse().ok()
    }

    /// Stream from `leader` under a name no sync list has: what this standby
    /// reports then releases no commit.
    pub(super) async fn attach_without_sync_name(&self, leader: SocketAddr) -> Result<()> {
        let attached = |existing: &str| {
            let named = Self::compute_standby_auto_conf(existing, leader, &self.config);
            without_sync_name(&named)
        };
        if self.rewrite_auto_conf(attached).await? {
            self.reload_config().await?;
        }
        Ok(())
    }

    /// Where a node ends whose rewind is refused: a standby of nobody, up and
    /// readable. Every pass refuses it again, in the log and in
    /// `pgbattery_pg_rewind_refused_data_loss_risk`, until an operator acts.
    pub(super) async fn follow_nobody(&mut self) -> Result<()> {
        self.stop().await?;
        self.ensure_standby_signal().await?;
        self.rewrite_auto_conf(without_upstream).await?;
        self.start().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One that is connecting may be on its way to the leader.
    #[test]
    fn a_receiver_still_connecting_ends_only_with_its_upstream() {
        let leader = Some(SocketAddr::from(([172, 28, 0, 12], 5_434)));
        let steady = receivers_elsewhere_sql(leader, false);
        assert!(steady.contains("(r.sender_host = '172.28.0.12' AND r.sender_port = 5434)"));
        assert!(steady.contains("r.sender_host IS NOT NULL"));
        assert!(!receivers_elsewhere_sql(leader, true).contains("IS NOT NULL"));
        assert!(receivers_elsewhere_sql(None, true).contains("(false) IS NOT TRUE"));
    }
}
