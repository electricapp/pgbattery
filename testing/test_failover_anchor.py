#!/usr/bin/env -S uv run --project testing python
"""Self-tests for the anchor checker."""

from __future__ import annotations

import unittest
from unittest import mock

import failover_anchor as fa


def sample(node: str, age: int | None) -> fa.Sample:
    return fa.Sample(node=node, leader_id=1, anchor_age_ms=age)


class SettledTests(unittest.TestCase):
    def await_no_anchor(self, *rounds: list[fa.Sample | None]) -> None:
        looks = iter(rounds)
        budget = 0.0 if len(rounds) == 1 else 60.0
        with mock.patch.object(fa, "STATE_TIMEOUT_S", budget), mock.patch("time.sleep"):
            fa.await_no_anchor(lambda: next(looks))

    def test_an_anchor_that_stays_is_the_missed_clear(self) -> None:
        """The hold-down would read it as long expired. Every holder is named."""
        held = [sample("node1", 90_000), sample("node2", None), sample("node3", 5)]
        with self.assertRaises(fa.AnchorError) as caught:
            self.await_no_anchor([*held])
        self.assertIn("node1 holds one of 90000 ms; node3", str(caught.exception))

    def test_a_node_that_does_not_answer_has_cleared_nothing(self) -> None:
        with self.assertRaisesRegex(fa.AnchorError, "does not answer"):
            self.await_no_anchor([sample("node1", None), None])

    def test_an_anchor_may_go_a_little_later(self) -> None:
        self.await_no_anchor([sample("node1", 500)], [sample("node1", None)])


class InheritedTests(unittest.TestCase):
    def test_an_anchor_older_than_its_failover_came_from_another(self) -> None:
        samples = [sample("node2", 90_000), sample("node3", 1_500)]
        self.assertEqual(fa.inherited(samples, 4_000.0), ["node2"])
        self.assertEqual(fa.inherited(samples[1:], 4_000.0), [])


class IsolatedVerdictTests(unittest.TestCase):
    def test_a_kept_term_and_leader_pass(self) -> None:
        self.assertIsNone(fa.isolation_problem((4, 4), ("node1", "node1")))

    def test_what_a_stranded_follower_may_not_do(self) -> None:
        for terms, leaders, problem in (
            ((4, 7), ("node1", "node1"), "from 4 to 7"),
            ((4, 4), ("node1", "node3"), "node3 after"),
            ((4, None), ("node1", "node1"), "not readable"),
            ((None, 4), ("node1", "node1"), "not readable"),
        ):
            with self.subTest(problem):
                self.assertIn(problem, fa.isolation_problem(terms, leaders) or "")


if __name__ == "__main__":
    unittest.main()
