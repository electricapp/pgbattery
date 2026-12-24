#!/usr/bin/env -S uv run --project testing python
"""Unit tests for aggregate_elle_results.

Run with:
    uv run --project testing python testing/test_aggregate_elle_results.py
"""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import aggregate_elle_results as agg


class NoShardReported(unittest.TestCase):
    def test_every_expected_attack_becomes_an_error_row(self) -> None:
        """No shard uploaded anything, so `testing/artifacts` does not exist:
        the verdict is still a summary naming each attack, never a crash."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "testing" / "artifacts"
            env = {"ELLE_EXPECT_ATTACKS": "kill partition", "ELLE_EXPECT_PROFILE": "full"}
            with (
                mock.patch.object(agg, "ARTIFACT_ROOT", root),
                mock.patch.object(agg, "SUMMARY_OUT", root / "elle-summary.md"),
                mock.patch.dict(os.environ, env),
            ):
                rc = agg.main()
            self.assertEqual(rc, 2)
            summary = (root / "elle-summary.md").read_text(encoding="utf-8")
            self.assertIn("## Infrastructure errors", summary)
            self.assertIn("**kill**", summary)
            self.assertIn("**partition**", summary)


class FaultWaveEvidence(unittest.TestCase):
    def test_a_wave_that_did_not_land_is_an_error_and_not_counted(self) -> None:
        landed = {"offset_s": 11.0, "mode": "overlap", "effective": True, "error": None}
        missed = {"offset_s": 31.0, "mode": "recover", "effective": False, "error": "node1 is up"}
        waves = {"marker_seen": True, "planned": [landed, missed], "injected": [landed, missed]}
        row = agg.AttackRow(attack="kill")
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "fault_waves.json").write_text(json.dumps(waves), encoding="utf-8")
            agg._check_fault_waves(Path(tmp), None, row)
        self.assertEqual(row.faults, "2/3")
        self.assertEqual(len(row.errors), 1)
        self.assertIn("t=31.0s did not land: node1 is up", row.errors[0])


if __name__ == "__main__":
    unittest.main()
