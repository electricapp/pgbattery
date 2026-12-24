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
import artifact_models as am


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


class Evidence(unittest.TestCase):
    def test_fewer_faults_than_asked_for_is_an_error(self) -> None:
        for fired, asked, errors in ((4, 4, 0), (3, 4, 1), (0, 0, 1)):
            with self.subTest(fired=fired, asked=asked):
                row = agg.AttackRow(attack="kill")
                agg._check_faults(am.RunResults(waves=fired), am.MatrixMeta(waves=asked), row)
                self.assertEqual(row.faults, f"{fired}/{asked}")
                self.assertEqual(len(row.errors), errors)

    def test_a_history_with_hardly_a_commit_is_an_error(self) -> None:
        for ok, errors in ((agg.MIN_OK_TXNS, 0), (agg.MIN_OK_TXNS - 1, 1)):
            row = agg.AttackRow(attack="kill")
            with tempfile.TemporaryDirectory() as tmp:
                stats = {"total": 2 * ok, "ok": ok}
                (Path(tmp) / "history_stats.json").write_text(json.dumps(stats), encoding="utf-8")
                agg._check_history_volume(Path(tmp), row)
            self.assertEqual(len(row.errors), errors)


if __name__ == "__main__":
    unittest.main()
