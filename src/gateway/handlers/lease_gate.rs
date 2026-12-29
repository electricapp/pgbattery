//! Bytes pass between a client and the leader only under the leader's lease.
//!
//! A deposed leader's `PostgreSQL` still answers reads, and its fence makes
//! commits visible that no other node holds. The lease is compared with the
//! clock as the bytes pass, in both directions: a flag set on a tick lags it.

use bytes::BytesMut;
use std::time::Instant;

use super::ConnectionHandler;
use crate::error::{Error, Result};
use crate::gateway::io::SessionStream;
use crate::governor::LEASE_CHECK_INTERVAL;
use crate::governor::raft::FenceState;

impl ConnectionHandler {
    /// When the lease this gateway relays under runs out: its own if it leads,
    /// else its leader's as far as it is shown.
    pub(super) fn lease_until(&self, fence: &FenceState) -> Option<Instant> {
        let elsewhere = fence.authority_pg_addr.is_some();
        self.lease.read().relay_bound(elsewhere)
    }

    fn lease_holds(&self) -> bool {
        let elsewhere = self.fence_rx.borrow().authority_pg_addr.is_some();
        self.lease.read().allows_relay(elsewhere)
    }

    /// Hold what the client sent until the lease is shown to hold, on the
    /// session's route by then. The governor's next tick either finds the
    /// lease shown again or raises the fence, which holds an idle session and
    /// ends one mid-transaction.
    pub(super) async fn hold_for_lease(
        &mut self,
        backend: &mut SessionStream,
        backend_buf: &mut BytesMut,
    ) -> Result<()> {
        if self.lease_holds() {
            return Ok(());
        }
        while !self.lease_holds() {
            if self.fence_rx.borrow().fenced {
                self.wait_for_fence_if_needed().await?;
            } else {
                tokio::time::sleep(LEASE_CHECK_INTERVAL).await;
            }
        }
        self.follow_route(backend, backend_buf).await
    }

    /// End the session rather than pass on an answer it is owed once the lease
    /// no longer covers it. It is never held back for fresh evidence: that
    /// would vouch for the leader now, not for when it answered.
    pub(super) async fn sever_unshown_answer(&mut self) -> Result<()> {
        if self.lease_holds() || !self.state.read().response_pending() {
            return Ok(());
        }
        tracing::warn!(
            conn_id = self.id,
            "The leader's lease is not shown to hold; withholding its answer"
        );
        metrics::counter!("pgbattery_answers_withheld").increment(1);
        self.send_failover_error_response(
            "pgbattery: the leader's lease ran out with a client request in flight; outcome unknown",
        )
        .await;
        Err(Error::Fenced)
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::super::test_support::{client_sends, framed_query, message, proxied, ready};
    use super::*;
    use crate::gateway::connection::{ConnectionState, SharedConnectionState};
    use crate::governor::DEFAULT_LEASE_DURATION;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::AsyncReadExt;

    fn session() -> SharedConnectionState {
        Arc::new(parking_lot::RwLock::new(ConnectionState::new(0)))
    }

    /// Show this follower's gateway that its leader, node 1, holds its lease
    /// for `left` from now.
    fn show(handler: &ConnectionHandler, left: Duration) {
        let mut lease = handler.lease.write();
        let until = lease.now() + left;
        lease.show_leader_lease(1, until);
    }

    /// The leader answered after its lease ran out: another may have taken
    /// writes by then, or the answer may hold a commit no standby has.
    #[tokio::test]
    async fn an_answer_that_outlived_the_leaders_lease_is_withheld() {
        for (left, passes) in [(Duration::from_secs(60), true), (Duration::ZERO, false)] {
            let (mut handler, mut backend, mut client, _backend_peer) = proxied(session()).await;
            show(&handler, Duration::from_secs(60));
            client_sends(&mut handler, &mut backend, &[framed_query("SELECT 1")]).await;

            show(&handler, left);
            let mut answer = message(b'C', b"SELECT 1\0");
            answer.extend_from_slice(&ready(b'I'));
            let sent = answer.clone();
            let relayed = handler.process_backend_data(&mut answer).await;
            assert_eq!(relayed.is_ok(), passes);

            let mut seen = vec![0; sent.len()];
            client.read_exact(&mut seen).await.unwrap();
            assert_eq!(seen == sent, passes, "left {left:?}");
        }
    }

    /// The leader's own gateway is held to the rule a follower's is: neither
    /// relays under a lease that came back until writes are open under it.
    #[tokio::test]
    async fn the_leaders_own_client_waits_for_its_writes_to_open() {
        let (mut handler, mut backend, _client, _backend_peer) = proxied(session()).await;
        let lease = handler.lease.clone();
        let now = lease.read().now();
        let led_since = now.checked_sub(DEFAULT_LEASE_DURATION).unwrap();
        lease.write().hold_down_from(1, led_since);
        lease.write().update_from_raft(Some(1), Some(now));
        let mut backend_buf = BytesMut::new();
        let mut held = Box::pin(handler.hold_for_lease(&mut backend, &mut backend_buf));
        let early = tokio::time::timeout(LEASE_CHECK_INTERVAL * 3, &mut held).await;
        assert!(early.is_err(), "forwarded what the fence released");

        {
            let mut lease = lease.write();
            let now = lease.now();
            lease.update_from_raft(Some(1), Some(now));
            let exposures = lease.exposures();
            lease.saw_writes_open(exposures);
        }
        tokio::time::timeout(Duration::from_secs(10), held)
            .await
            .unwrap()
            .unwrap();
    }

    /// Late evidence delays a session; it does not end one.
    #[tokio::test]
    async fn a_client_waits_for_the_lease_to_be_shown_again() {
        let (mut handler, mut backend, _client, _backend_peer) = proxied(session()).await;
        show(&handler, Duration::ZERO);
        let lease = handler.lease.clone();
        let mut backend_buf = BytesMut::new();
        let mut held = Box::pin(handler.hold_for_lease(&mut backend, &mut backend_buf));
        let early = tokio::time::timeout(LEASE_CHECK_INTERVAL * 3, &mut held).await;
        assert!(early.is_err(), "forwarded with nothing shown");

        let until = lease.read().now() + Duration::from_secs(60);
        lease.write().show_leader_lease(1, until);
        tokio::time::timeout(Duration::from_secs(10), held)
            .await
            .unwrap()
            .unwrap();
    }
}
