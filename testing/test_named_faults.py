#!/usr/bin/env -S uv run --project testing python
"""Self-tests for what counts as `status` naming a fault."""

from __future__ import annotations

import unittest

import named_faults as nf

SAYS = "PostgreSQL on node 3 is down"


class NamesTests(unittest.TestCase):
    def test_a_degraded_status_with_the_fault_names_it(self) -> None:
        status = f"Cluster Status: DEGRADED\nFault: {SAYS} or does not answer\nTerm: 4\n"
        self.assertTrue(nf.names(SAYS, status))

    def test_a_healthy_headline_does_not_whatever_follows(self) -> None:
        self.assertFalse(nf.names(SAYS, f"Cluster Status: HEALTHY\nFault: {SAYS}\n"))

    def test_another_fault_or_none_does_not(self) -> None:
        for lines in ("", "Fault: PostgreSQL on node 2 is down\n", f"Leader: {SAYS}\n"):
            with self.subTest(lines):
                self.assertFalse(nf.names(SAYS, f"Cluster Status: DEGRADED\n{lines}"))

    def test_no_status_has_no_headline(self) -> None:
        self.assertEqual(nf.headline("Error: connection refused"), "")


if __name__ == "__main__":
    unittest.main()
