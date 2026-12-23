#!/usr/bin/env -S uv run --project testing python
"""Inversions for `trace_lease.py`: its rule driven to its failing answer, and
its drift shown to trip it and no other.

Run with:
    uv run --project testing python testing/test_trace_lease.py
"""

from __future__ import annotations

import unittest

import trace_check as tc
import trace_lease as tl
from test_trace_check import BOUNDS, Run, failover
from trace_run import drift_problems


def cut_off_at(ran_out: int) -> Run:
    """The failover, whose leader fences itself at 2,000, with node3's evidence
    of its lease running out at `ran_out` and noticed 200 ms later."""
    run = Run()
    failover(run)
    run.add(3, ran_out + 200, kind="unshown", leader=1, ago_ms=200)
    return run


def check(trace: tc.Trace, bounds: tc.Bounds) -> tc.Report:
    report = tc.check(trace, bounds)
    tl.check(trace, bounds, report)
    return report


class EvidenceTest(unittest.TestCase):
    def test_evidence_that_ran_out_before_the_fence_is_decided_and_clean(self) -> None:
        report = check(cut_off_at(1_950).trace(), BOUNDS)
        self.assertEqual(report.violations, [])
        self.assertEqual(report.checked[tl.EVIDENCE_ENDS_FIRST.name], 1)

    def test_evidence_that_outlived_the_fence_is_caught(self) -> None:
        report = check(cut_off_at(2_300).trace(), BOUNDS)
        self.assertEqual(len(report.violated(tl.EVIDENCE_ENDS_FIRST)), 1)

    def test_a_follower_cut_off_alone_decides_nothing(self) -> None:
        # Its leader kept its lease, so nothing says the evidence was too long.
        report = check(cut_off_at(9_000).trace(), BOUNDS)
        self.assertEqual(report.violations, [])
        self.assertEqual(report.checked[tl.EVIDENCE_ENDS_FIRST.name], 0)

    def test_every_drift_trips_its_rule_alone(self) -> None:
        trace = cut_off_at(1_950).trace()
        self.assertEqual(drift_problems(trace, BOUNDS, check, tl.DRIFTS), [])


if __name__ == "__main__":
    unittest.main()
