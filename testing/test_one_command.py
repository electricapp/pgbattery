#!/usr/bin/env -S uv run --project testing python
"""Self-tests for when a node counts as waiting."""

from __future__ import annotations

import unittest
from pathlib import Path
from unittest import mock

import fault_primitives as fp
import one_command as oc
from topology import load

LONG = fp.CommandResult(0, f"WARN This node has nothing, and {oc.GOES_ON_ASKING}. A new ...", "")


class WaitingTests(unittest.TestCase):
    def judge(self, said: oc.Blank | None) -> None:
        founder, *_ = load().voters
        with (
            mock.patch.object(fp, "run", return_value=LONG),
            mock.patch.object(oc, "says_blank", return_value=said),
        ):
            oc.founds_nothing([founder], founder)

    def test_a_node_that_is_still_blank_waits(self) -> None:
        self.judge(oc.Blank(node_id=1, founder=1))

    def test_one_that_founded_a_cluster_does_not(self) -> None:
        for said in (None, oc.Blank(node_id=1, founder=2)):
            with self.subTest(said), self.assertRaises(oc.WrongCluster):
                self.judge(said)

    def test_the_node_says_what_the_case_waits_for(self) -> None:
        source = (Path(__file__).parent.parent / "src" / "startup.rs").read_text()
        self.assertIn(oc.GOES_ON_ASKING, source)


if __name__ == "__main__":
    unittest.main()
