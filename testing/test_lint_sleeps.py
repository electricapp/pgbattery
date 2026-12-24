#!/usr/bin/env -S uv run --project testing python
"""Proof that the sleep lint can fail, and what it lets through.

Run with:
    uv run --project testing python testing/test_lint_sleeps.py
"""

from __future__ import annotations

import unittest
from textwrap import dedent
from typing import Final

import lint_matrix
from lint_sleeps import python_sleeps, shell_sleeps

S: Final[str] = "sleep 1"  # input: an example


class PythonSleeps(unittest.TestCase):
    def assert_loose(self, source: str) -> None:
        self.assertEqual(len(python_sleeps(dedent(source))), 1, source)

    def assert_fine(self, source: str) -> None:
        self.assertEqual(python_sleeps(dedent(source)), [], source)

    def test_the_harness_as_committed_passes(self) -> None:
        lint_matrix.check_harnesses_wait_for_states()

    def test_a_sleep_and_then_a_check(self) -> None:
        self.assert_loose("kill()\ntime.sleep(5)\nassert led()")

    def test_a_window_in_which_nothing_happened(self) -> None:
        self.assert_loose("""
            while time.monotonic() < deadline:
                if wrote():
                    raise Violation
                time.sleep(1)
        """)

    def test_a_loop_of_a_fixed_length(self) -> None:
        self.assert_loose("for _ in range(3):\n    kill()\n    time.sleep(1)")

    def test_a_wait_that_nothing_bounds(self) -> None:
        self.assert_loose("while not led():\n    time.sleep(1)")

    def test_a_loop_around_the_function_that_sleeps_is_not_its_loop(self) -> None:
        self.assert_loose("""
            while not led() and time.monotonic() < deadline:
                def heal():
                    time.sleep(1)
        """)

    def test_a_sleep_in_a_shell_command(self) -> None:
        self.assert_loose(f"run('docker stop node2; {S}')")
        self.assert_loose(f"run(f'docker stop {{node}}; {S}')")

    def test_a_bounded_wait_for_a_state(self) -> None:
        self.assert_fine("while not led() and time.monotonic() < end:\n    time.sleep(1)")
        self.assert_fine("""
            while True:
                if led():
                    return
                if time.monotonic() >= deadline:
                    raise Timeout
                time.sleep(1)
        """)

    def test_a_length_that_is_the_input_says_so(self) -> None:
        self.assert_fine("time.sleep(span)  # input: how long the cut lasts")
        self.assert_loose("time.sleep(span)  # input:")


class ShellSleeps(unittest.TestCase):
    def test_what_no_state_ends(self) -> None:
        for script in (
            f"stop node2 && {S} && start node2",
            f"for i in 1 2 3; do kill node2; {S}; done",
            f"until up; do {S}; done; {S}",
            f"sh -c '{S}'",
            f"SELECT pg_sleep({10})",
        ):
            with self.subTest(script):
                self.assertEqual(len(shell_sleeps(script)), 1)

    def test_what_a_state_ends(self) -> None:
        for script in (
            f"until up; do {S}; done",
            f"for i in 1 2 3; do up && exit 0; {S}; done; exit 1",
            f"for n in 1 2; do until up $n; do {S}; done; done",
            "SELECT pg_sleep('infinity')",
            "echo no sleep here",
        ):
            with self.subTest(script):
                self.assertEqual(shell_sleeps(script), [])


if __name__ == "__main__":
    unittest.main()
