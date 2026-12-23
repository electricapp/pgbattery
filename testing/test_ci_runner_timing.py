#!/usr/bin/env -S uv run --project testing python
"""How the runner holds a fault and waits for a condition."""

from __future__ import annotations

import subprocess
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import ci_runner
from fault_timing import Span
from harness_fakes import VirtualClock
from test_ci_runner_units import make_dispatch_runner


class TimingStepTests(unittest.TestCase):
    def setUp(self) -> None:
        self.runner = make_dispatch_runner()
        self.clock = VirtualClock()
        for patcher in (
            mock.patch("time.monotonic", self.clock.monotonic),
            mock.patch("time.sleep", self.clock.sleep),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.runner.verify_retry_scale = 1.0
        self.runner.verify_poll_interval_sec = 1.0

    def run_step(self, step: dict[str, Any]) -> None:
        self.runner._run_step(step, "case", "action", 0)

    def answer_after(self, failures: int) -> list[str]:
        """A shell that fails `failures` times, then succeeds."""
        ran: list[str] = []

        def shell(command: str, _log: Path, **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            ran.append(command)
            if len(ran) <= failures:
                raise ci_runner.RunnerError(f"not yet ({len(ran)})")
            return subprocess.CompletedProcess(command, 0, "", "")

        patcher = mock.patch.object(self.runner, "_run_shell", shell)
        patcher.start()
        self.addCleanup(patcher.stop)
        return ran

    def test_a_hold_lasts_its_span(self) -> None:
        self.run_step({"type": "hold", "for": "2 x lease", "comment": "why"})
        self.assertAlmostEqual(self.clock.now, Span.parse("2 x lease").seconds())

    def test_within_repeats_until_the_condition_holds(self) -> None:
        ran = self.answer_after(3)
        self.run_step({"type": "cmd", "cmd": "probe", "within": "5 x lease"})
        self.assertEqual(len(ran), 4)
        self.assertLess(self.clock.now, Span.parse("5 x lease").seconds())

    def test_within_fails_with_the_last_answer_once_its_span_is_spent(self) -> None:
        self.answer_after(1_000)
        with self.assertRaisesRegex(ci_runner.RunnerError, r"not within 4s \(2 x lease\): not yet"):
            self.run_step({"type": "cmd", "cmd": "probe", "within": "2 x lease"})
        self.assertGreaterEqual(self.clock.now, Span.parse("2 x lease").seconds())

    def test_a_step_without_it_is_asked_once(self) -> None:
        ran = self.answer_after(1)
        with self.assertRaises(ci_runner.RunnerError):
            self.run_step({"type": "cmd", "cmd": "probe"})
        self.assertEqual(len(ran), 1)

    def test_a_follower_is_never_the_leader(self) -> None:
        for leader, follower in ((1, 2), (2, 1), (3, 1)):
            with (
                self.subTest(leader=leader),
                mock.patch.object(self.runner, "_get_leader_id", return_value=leader),
            ):
                self.run_step({"type": "record_follower", "var": "target"})
                self.assertEqual(self.runner.context["target"], follower)

    def test_no_follower_without_a_leader(self) -> None:
        with (
            mock.patch.object(self.runner, "_get_leader_id", return_value=None),
            self.assertRaisesRegex(ci_runner.RunnerError, "needs a leader"),
        ):
            self.run_step({"type": "record_follower", "var": "target"})


if __name__ == "__main__":
    unittest.main()
