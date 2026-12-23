#!/usr/bin/env -S uv run --project testing python
"""Inversions for `trace_timeline.py`: each rule driven to its failing answer,
and each drift shown to trip its rule and no other.

Run with:
    uv run --project testing python testing/test_trace_timeline.py
"""

from __future__ import annotations

import unittest

import trace_check as tc
import trace_timeline as tl
from test_trace_check import BOUNDS, Run, failover
from trace_run import drift_problems


def promotion(run: Run, node: int, at: int, left: int, onto: int | None) -> int:
    data: dict[str, object] = {"kind": "promotion", "from": left, "onto": onto}
    return run.add(node, at, "spec", **data)


def follow(run: Run, node: int, at: int, local: int, leader: int) -> int:
    return run.add(node, at, kind="follow", local=local, leader=leader)


def moved_failover() -> Run:
    """The failover with its timelines: node2 forks timeline 2, and node3 and
    the deposed node1 follow it there."""
    run = Run()
    failover(run)
    promotion(run, 2, 4_050, left=1, onto=2)
    follow(run, 3, 4_200, local=1, leader=2)
    follow(run, 1, 6_100, local=1, leader=2)
    return run


def check(trace: tc.Trace, bounds: tc.Bounds) -> tc.Report:
    report = tc.check(trace, bounds)
    tl.check(trace, report)
    return report


def checked(run: Run, evicted: frozenset[tuple[int, int]] = frozenset()) -> tc.Report:
    report = tc.Report()
    tl.check(run.trace(evicted), report)
    return report


class CleanRunTest(unittest.TestCase):
    def test_a_clean_failover_violates_nothing_and_checks_every_rule(self) -> None:
        report = checked(moved_failover())
        self.assertEqual(report.violations, [])
        self.assertEqual([r.name for r in tl.RULES if report.checked[r.name] == 0], [])

    def test_every_drift_trips_its_rule_alone(self) -> None:
        trace = moved_failover().trace()
        self.assertEqual(drift_problems(trace, BOUNDS, check, tl.DRIFTS), [])

    def test_a_run_that_moved_nothing_decides_nothing_and_carries_no_drift(self) -> None:
        run = Run()
        failover(run)
        report = checked(run)
        self.assertEqual(sum(report.checked.values()), 0)
        problems = drift_problems(run.trace(), BOUNDS, check, tl.DRIFTS)
        self.assertEqual(len(problems), len(tl.DRIFTS), problems)


class TimelineTest(unittest.TestCase):
    def test_a_promotion_past_a_lagging_control_file_must_pass_the_real_timeline(self) -> None:
        # The control file still names timeline 1 after a promotion onto 2.
        run = Run()
        promotion(run, 2, 100, left=1, onto=2)
        promotion(run, 2, 200, left=1, onto=2)
        report = checked(run)
        self.assertEqual(len(report.violated(tl.PROMOTION_ADVANCES)), 1)
        self.assertEqual(report.violated(tl.TIMELINE_MONOTONIC), [])

    def test_a_promotion_whose_landing_went_unread_is_unverifiable(self) -> None:
        run = Run()
        promotion(run, 2, 100, left=1, onto=None)
        report = checked(run)
        self.assertEqual((report.violations, sum(report.checked.values())), ([], 0))
        self.assertEqual([f.rule for f in report.unverifiable], [tl.PROMOTION_ADVANCES.name])

    def test_a_follow_behind_the_timeline_a_node_forked_is_caught(self) -> None:
        # Its control file lags, so only its own promotion says it is ahead.
        run = Run()
        promotion(run, 2, 100, left=1, onto=3)
        follow(run, 2, 200, local=1, leader=2)
        self.assertEqual(len(checked(run).violated(tl.FOLLOWS_NO_EARLIER)), 1)

    def test_a_vote_from_an_earlier_timeline_is_caught(self) -> None:
        run = Run()
        run.vote(3, 10, term=2, candidate=2, voter_wal={"at": {"timeline": 2, "lsn": 9}})
        run.vote(3, 20, term=3, candidate=2, voter_wal={"at": {"timeline": 1, "lsn": 99}})
        self.assertEqual(len(checked(run).violated(tl.TIMELINE_MONOTONIC)), 1)

    def test_a_first_sighting_after_a_hole_is_unverifiable(self) -> None:
        run = Run()
        lost = promotion(run, 3, 5, left=1, onto=2)
        run.vote(3, 10, term=2, candidate=2)
        self.assertNotEqual(checked(run).violated(tl.TIMELINE_MONOTONIC), [])
        report = checked(run, evicted=frozenset({(3, lost)}))
        self.assertEqual(report.violations, [])
        self.assertEqual([f.rule for f in report.unverifiable], [tl.TIMELINE_MONOTONIC.name])


if __name__ == "__main__":
    unittest.main()
