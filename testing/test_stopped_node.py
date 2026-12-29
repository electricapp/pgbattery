#!/usr/bin/env -S uv run --project testing python
"""Self-tests for which process of a node the stopped-node case stops."""

from __future__ import annotations

import unittest

import fault_primitives as fp
import stopped_node as sn

PS = """\
    1 Ss   /usr/bin/tini -- pgbattery run
    7 Sl   pgbattery run
   15 S    pgbattery guard
   40 Ss   /usr/lib/postgresql/current/bin/postgres -D /var/lib/postgresql/data
"""


class NodePidsTests(unittest.TestCase):
    def test_the_node_is_neither_its_init_nor_its_guard(self) -> None:
        self.assertEqual(sn.node_pids(fp.parse_ps(PS)), [7])


if __name__ == "__main__":
    unittest.main()
