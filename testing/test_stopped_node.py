#!/usr/bin/env -S uv run --project testing python
"""Self-tests for whom the stopped-node case stops, and who waits on it."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import fault_primitives as fp
import stopped_node as sn
from topology import load

PS = """\
    1 Ss   /usr/bin/tini -- sh -c mkdir -p /data && exec pgbattery {how}
    7 Sl   pgbattery {how}
   15 S    pgbattery guard
   40 Ss   /usr/lib/postgresql/current/bin/postgres -D /var/lib/postgresql/data
"""

DOCKER = """\
#!/bin/sh
echo "$@"
exit 3
"""


class StoppedNodeTests(unittest.TestCase):
    def test_the_node_is_found_however_it_was_started(self) -> None:
        for how in ("run", "run --bootstrap", "join --peer 172.28.0.11:9091 --voter"):
            with self.subTest(how):
                self.assertEqual(sn.node_pids(fp.parse_ps(PS.format(how=how))), [7])

    def test_the_client_goes_through_the_leader(self) -> None:
        """With a `docker` that says what it was asked to do."""
        leader, beside, *_ = load().voters
        with tempfile.TemporaryDirectory() as directory:
            stand_in = Path(directory) / "docker"
            stand_in.write_text(DOCKER)
            stand_in.chmod(0o755)
            path = f"{directory}{os.pathsep}{os.environ['PATH']}"
            with mock.patch.dict(os.environ, {"PATH": path}):
                client = sn.client_through(beside, leader)
                asked, _ = client.communicate(timeout=30)
        self.assertEqual(client.returncode, 3)
        self.assertIn(f"compose exec -T --user root {beside.service} sh -c", asked)
        self.assertIn(f"-h {leader.ip} ", asked)
        self.assertIn("pg_sleep('infinity')", asked)


if __name__ == "__main__":
    unittest.main()
