#!/usr/bin/env -S uv run --project testing python
"""Self-tests for what a stranded follower is held to."""

from __future__ import annotations

import unittest

import stranded_follower as sf


class IsolatedVerdictTests(unittest.TestCase):
    def test_a_kept_term_and_leader_pass(self) -> None:
        self.assertIsNone(sf.isolation_problem((4, 4), ("node1", "node1")))

    def test_what_a_stranded_follower_may_not_do(self) -> None:
        for terms, leaders, problem in (
            ((4, 7), ("node1", "node1"), "from 4 to 7"),
            ((4, 4), ("node1", "node3"), "node3 after"),
            ((4, None), ("node1", "node1"), "not readable"),
            ((None, 4), ("node1", "node1"), "not readable"),
        ):
            with self.subTest(problem):
                self.assertIn(problem, sf.isolation_problem(terms, leaders) or "")


if __name__ == "__main__":
    unittest.main()
