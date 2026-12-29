#!/usr/bin/env -S uv run --project testing python
"""Self-tests for how a node is given its password, and who counts as let in."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import fault_primitives as fp
import with_passwords as wp
from topology import load

ENTER = Path(__file__).resolve().parent / "passwords" / "enter.sh"


class EnterTests(unittest.TestCase):
    def enter(self, directory: str, config: str) -> subprocess.CompletedProcess[str]:
        """Run the script with the container's paths under `directory`."""
        root = Path(directory)
        (root / "app").mkdir()
        (root / "tmp").mkdir()
        (root / "app/pgbattery.toml").write_text(config)
        script = ENTER.read_text().replace("/tmp", f"{root}/tmp").replace("/app/", f"{root}/app/")
        env = {
            **os.environ,
            "PGPASSFILE": str(root / "tmp/pgpass"),
            "SUPERUSER_PASSWORD": "a-secret",
        }
        runs = ["sh", "-c", script, "enter.sh", "sh", "-c", "pwd; echo ${SUPERUSER_PASSWORD:-gone}"]
        return subprocess.run(runs, env=env, capture_output=True, text=True, check=False)

    def test_the_node_finds_its_password_and_its_mode(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            entered = self.enter(directory, 'node_id = 1\npg_auth_mode = "trust"\n')
            self.assertEqual(entered.returncode, 0, entered.stderr)
            tmp = Path(directory) / "tmp"
            where, password = entered.stdout.split()
            self.assertEqual(Path(where).resolve(), tmp.resolve())
            self.assertEqual(password, "gone")
            self.assertEqual((tmp / "pgpass").read_text(), "*:*:*:postgres:a-secret\n")
            self.assertEqual((tmp / "pgpass").stat().st_mode & 0o777, 0o600)
            config = (tmp / "pgbattery.toml").read_text()
            self.assertEqual(config, 'node_id = 1\npg_auth_mode = "scram"\n')

    def test_a_config_that_does_not_say_trust_starts_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            entered = self.enter(directory, "node_id = 1\n")
            self.assertNotEqual(entered.returncode, 0)
            self.assertEqual(entered.stdout, "")


class LoginTests(unittest.TestCase):
    def judge(self, answer: fp.CommandResult) -> None:
        nodes = load().voters
        with mock.patch.object(fp, "exec_in", return_value=answer):
            wp.lets_nobody_in(nodes[:1], "a-secret")

    def test_a_login_without_a_password_fails_the_case(self) -> None:
        with self.assertRaises(wp.PasswordFailure):
            self.judge(fp.CommandResult(0, "1\n", ""))

    def test_a_server_that_does_not_answer_is_no_refusal(self) -> None:
        with self.assertRaises(wp.PasswordFailure):
            self.judge(fp.CommandResult(2, "Connection refused\n", ""))


if __name__ == "__main__":
    unittest.main()
