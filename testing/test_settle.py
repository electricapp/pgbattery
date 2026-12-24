#!/usr/bin/env -S uv run --project testing python
"""Proof that the settle barrier refuses an unsettled cluster and admits a settled one.

Three upgrade proofs started their phases on "a leader exists" while two nodes
were still learners mid-join: one refused on `doctor --strict`, one measured a
one-voter blue cluster. The barrier is the fix, so it has to be able to say no
to exactly those shapes, and a barrier that always says yes would pass every
case below that expects a settled answer.

Pure: observations are built by hand and the poller is handed a fake observer,
so nothing here needs docker.

Run with:
    uv run --project testing python testing/test_settle.py
"""

from __future__ import annotations

import unittest
from collections.abc import Sequence
from typing import Final
from unittest import mock

import api_models
import fault_primitives as fp
import settle
from settle import (
    ClusterNotSettled,
    SettleObservation,
    membership_problems,
    settle_problems,
)
from topology import REPO_ROOT, Node

EXPECTED: Final[frozenset[int]] = frozenset({1, 2, 3})


def node(node_id: int) -> Node:
    return Node(
        service=f"node{node_id}",
        node_id=node_id,
        ip=f"172.28.0.1{node_id}",
        gateway_port=5_431 + node_id,
        metrics_port=9_090 + node_id,
        mgmt_port=9_080 + node_id,
        is_voter=True,
        is_bootstrap=node_id == 1,
    )


NODES: Final[tuple[Node, ...]] = (node(1), node(2), node(3))


def members(roles: dict[int, str]) -> api_models.Members:
    return api_models.Members(
        success=True,
        members=[
            api_models.Member(node_id=i, addr=f"172.28.0.1{i}:5433", role=r)
            for i, r in sorted(roles.items())
        ],
    )


def observation(
    *,
    views: dict[int, int | None] | None = None,
    roles: dict[int, str] | None = None,
    confirmed: float | None = 1.0,
    required: float | None = 1.0,
    commit_index: dict[int, float | None] | None = None,
    silent: frozenset[int] = frozenset(),
) -> SettleObservation:
    """A settled three-voter cluster unless a field says otherwise."""
    return SettleObservation(
        expected_voters=EXPECTED,
        leader_views={1: 1, 2: 1, 3: 1} if views is None else views,
        members=members({1: "voter", 2: "voter", 3: "voter"} if roles is None else roles),
        sync_confirmed=confirmed,
        sync_required=required,
        commit_index={1: 15.0, 2: 15.0, 3: 16.0} if commit_index is None else commit_index,
        silent=silent,
    )


class SettledClusterPasses(unittest.TestCase):
    """Without these, every refusal below would also pass against a barrier
    that refused everything."""

    def test_full_voter_set_agreed_leader_and_sync(self) -> None:
        self.assertEqual(settle_problems(observation()), [])

    def test_nothing_required_is_settled_without_a_sync_standby(self) -> None:
        self.assertEqual(settle_problems(observation(confirmed=0.0, required=0.0)), [])


class UnsettledMembershipFails(unittest.TestCase):
    def test_learners_mid_join(self) -> None:
        """The shape the binary-upgrade proof started its roll against."""
        problems = settle_problems(
            observation(roles={1: "voter", 2: "learner", 3: "learner"}, confirmed=0.0)
        )
        joined = " ".join(problems)
        self.assertIn("learners [2, 3]", joined)
        self.assertIn("voters [1]", joined)
        self.assertIn("0 of 1", joined)

    def test_one_voter_and_nothing_else(self) -> None:
        """'blue has 1 voters': the joins had not registered at all yet."""
        problems = settle_problems(observation(roles={1: "voter"}))
        self.assertIn("voters [1], expected exactly [1, 2, 3]", " ".join(problems))

    def test_a_voter_the_topology_does_not_know(self) -> None:
        roles = {1: "voter", 2: "voter", 3: "voter", 9: "voter"}
        self.assertTrue(settle_problems(observation(roles=roles)))

    def test_unknown_role(self) -> None:
        roles = {1: "voter", 2: "voter", 3: "unknown"}
        self.assertIn("unknown roles", " ".join(settle_problems(observation(roles=roles))))

    def test_learners_are_refused_even_with_all_else_in_order(self) -> None:
        """Every node serves and agrees on the leader, and nobody could replace it."""
        roles = {1: "voter", 2: "learner", 3: "learner"}
        self.assertTrue(settle_problems(observation(roles=roles, required=0.0)))

    def test_only_the_learners_a_case_brought_are_expected(self) -> None:
        listed = members({1: "voter", 2: "voter", 3: "voter", 4: "learner"})
        self.assertTrue(membership_problems(listed, EXPECTED))
        self.assertEqual(membership_problems(listed, EXPECTED, frozenset({4})), [])

    def test_unread_membership(self) -> None:
        self.assertTrue(membership_problems(None, EXPECTED))


class UnsettledNodesFail(unittest.TestCase):
    def test_a_voter_without_the_log(self) -> None:
        indexes: tuple[dict[int, float | None], ...] = (
            {1: 15.0, 2: 15.0, 3: 0.0},
            {1: 15.0, 2: None, 3: 15.0},
            {1: None, 2: 15.0, 3: 15.0},
        )
        for index in indexes:
            with self.subTest(index):
                problems = settle_problems(observation(commit_index=index))
                self.assertIn("Raft log", " ".join(problems))

    def test_a_node_whose_postgresql_is_down(self) -> None:
        problems = settle_problems(observation(silent=frozenset({3})))
        self.assertIn("does not answer on nodes [3]", " ".join(problems))


class UnsettledLeadershipFails(unittest.TestCase):
    def test_disagreeing_views(self) -> None:
        self.assertTrue(settle_problems(observation(views={1: 1, 2: 1, 3: 2})))

    def test_an_unanswering_node_is_not_agreement(self) -> None:
        self.assertTrue(settle_problems(observation(views={1: 1, 2: 1, 3: None})))

    def test_no_node_names_a_leader(self) -> None:
        self.assertTrue(settle_problems(observation(views={1: None, 2: None, 3: None})))

    def test_agreed_leader_outside_the_voter_set(self) -> None:
        self.assertTrue(settle_problems(observation(views={1: 7, 2: 7, 3: 7})))


class UnsettledSyncFails(unittest.TestCase):
    """The same rule as doctor's `replication:sync`."""

    def test_no_standby_sync_yet(self) -> None:
        self.assertTrue(settle_problems(observation(confirmed=0.0)))

    def test_fewer_than_required(self) -> None:
        self.assertTrue(settle_problems(observation(confirmed=1.0, required=2.0)))

    def test_leader_publishes_no_evidence(self) -> None:
        self.assertTrue(settle_problems(observation(confirmed=None, required=None)))
        self.assertTrue(settle_problems(observation(confirmed=None, required=1.0)))


class BarrierPolls(unittest.TestCase):
    """The poller around the decision: bounded, loud, and returns the leader."""

    def test_unsettled_cluster_raises_with_what_it_saw(self) -> None:
        unsettled = observation(roles={1: "voter", 2: "learner", 3: "learner"}, confirmed=0.0)

        def observe(_nodes: Sequence[Node]) -> SettleObservation:
            return unsettled

        with self.assertRaises(ClusterNotSettled) as raised:
            settle.await_settled(NODES, budget=0.05, interval=0.01, observe_round=observe)
        message = str(raised.exception)
        self.assertIn("learners [2, 3]", message)
        self.assertIn("'node3': 1", message)
        self.assertIn("(2, 'learner')", message)

    def test_settles_once_the_cluster_does(self) -> None:
        rounds = [
            observation(roles={1: "voter", 2: "learner", 3: "learner"}, confirmed=0.0),
            observation(views={1: 2, 2: 2, 3: 2}),
        ]

        def observe(_nodes: Sequence[Node]) -> SettleObservation:
            return rounds.pop(0) if len(rounds) > 1 else rounds[0]

        leader = settle.await_settled(NODES, budget=5.0, interval=0.01, observe_round=observe)
        self.assertEqual(leader.service, "node2")

    def test_no_voters_refuses_before_polling(self) -> None:
        learner_only = (Node("w", 4, "172.28.0.14", 5_436, 9_095, 9_085, False, False),)
        with self.assertRaises(ClusterNotSettled):
            settle.await_settled(learner_only, budget=0.05, interval=0.01)


class WhatStalled(unittest.TestCase):
    """A bare timeout reads as a slow cluster. A node that shut down over a
    catalog it could not open says so in its own log."""

    def test_an_unsettled_cluster_names_what_stalled_its_nodes(self) -> None:
        log = "noise\nERROR: index contains unexpected zero page at block 0\nmore noise"
        state = fp.ContainerRunState(status="restarting", started_at="t", restart_count=7)
        with (
            mock.patch.object(settle, "await_settled", side_effect=ClusterNotSettled("no leader")),
            mock.patch.object(fp, "read_container_runstate", return_value=state),
            mock.patch.object(fp, "run", return_value=fp.CommandResult(0, log, "")),
            self.assertRaises(ClusterNotSettled) as raised,
        ):
            settle.healthy_leader()
        for part in ("no leader", "node3: status=restarting restarts=7", "unexpected zero page"):
            self.assertIn(part, str(raised.exception))

    def test_a_stall_with_no_known_signature_says_so(self) -> None:
        """Silence would read as "nothing wrong with that node"."""
        self.assertIsNone(fp.stall_reason("just some ordinary startup chatter"))

    def test_the_most_recent_stall_line_wins(self) -> None:
        """A restart-looping node repeats its complaint; the last one is the
        state it is in now."""
        log = "FATAL: first thing that went wrong\nFATAL: what it is doing now"
        self.assertEqual(fp.stall_reason(log), "FATAL: what it is doing now")


class EvidenceNamesMatchTheBinary(unittest.TestCase):
    """The gauges the barrier reads must be the ones the leader publishes."""

    def test_metric_names_appear_in_the_rust_source(self) -> None:
        source = (REPO_ROOT / "src/observability/metrics.rs").read_text(encoding="utf-8")
        for name in (
            settle.SYNC_CONFIRMED_METRIC,
            settle.SYNC_REQUIRED_METRIC,
            settle.COMMIT_INDEX_METRIC,
        ):
            self.assertIn(f'"{name}"', source)


if __name__ == "__main__":
    unittest.main()
