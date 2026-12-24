#!/usr/bin/env -S uv run --project testing python
"""Self-tests for what counts as a node having given up its write authority."""

from __future__ import annotations

import unittest

import fencing_tail as ft
from fault_primitives import CommandResult

READ_ONLY = CommandResult(1, "", "ERROR:  cannot execute CREATE TABLE in a read-only transaction")


class HowItStoppedTests(unittest.TestCase):
    def test_a_refusal_or_a_restart_is_an_end(self) -> None:
        self.assertIn("fenced", ft.how_it_stopped("t0", "t0", READ_ONLY) or "")
        self.assertIn("escalated", ft.how_it_stopped("t0", "t1", CommandResult(1, "", "")) or "")

    def test_a_postgresql_that_does_not_answer_is_neither(self) -> None:
        """It may still take writes once it does."""
        for write in (
            CommandResult(-1, "", "timeout"),
            CommandResult(2, "", "FATAL:  sorry, too many clients already"),
            CommandResult(0, "CREATE TABLE", ""),
        ):
            with self.subTest(write):
                self.assertIsNone(ft.how_it_stopped("t0", "t0", write))
                self.assertIsNone(ft.how_it_stopped("t0", None, write))


if __name__ == "__main__":
    unittest.main()
