//! A leader with a damaged page.
//!
//! Clients are refused what is on it, and nobody can be cloned from it, since a
//! base backup checks every page. Only a copy of a good one mends it, so it hands
//! over to a standby that has none that is known, and is cloned as it follows.

use std::collections::BTreeSet;

use futures_util::future::join_all;

use super::opening::within_budget;
use super::succession::Succession;
use super::{NodeReconciler, View};
use crate::governor::pg_control::PgControl;
use crate::governor::state_machine::NodeId;

impl NodeReconciler {
    /// The search for a successor, if this leader has a damaged page and any of
    /// those `streaming` from it says that it has none. Whether its commits wait
    /// for more of them than there are, it `waits`.
    pub(super) async fn hand_over_for_damage<P: PgControl>(
        &self,
        pg: &P,
        view: &View,
        streaming: &BTreeSet<NodeId>,
        waits: bool,
    ) -> Option<Succession> {
        let asked = within_budget("Asking for damaged pages", pg.is_damaged()).await;
        if asked != Some(true) {
            return None;
        }
        let known = |id: &NodeId| Some(self.cluster_state.read().nodes.get(id)?.pg_addr);
        let asked = streaming.iter().map(|id| (*id, known(id)));
        let whole = join_all(asked.map(|(id, addr)| async move {
            let whole = pg.is_peer_damaged(addr?).await == Some(false);
            whole.then_some(id)
        }));
        let whole: BTreeSet<NodeId> = whole.await.into_iter().flatten().collect();
        let mut damaged = streaming - &whole;
        damaged.insert(self.node_id);
        if whole.is_empty() {
            // Counted by `pgbattery_damaged_pages_found`, and logged there.
            return None;
        }
        Some(Succession {
            damaged,
            waits,
            ..self.succession_from(view, Some(streaming.clone()))
        })
    }
}
