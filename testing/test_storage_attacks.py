#!/usr/bin/env -S uv run --project testing python
"""A disk fault that did nothing must not count as one that was survived.

Run:
    uv run --project testing python testing/test_storage_attacks.py
"""

from __future__ import annotations

import unittest
from typing import Final

import fault_primitives as fp
from harness_fakes import HarnessFixture, ScriptedRunner, ok
from linreg import storage_attacks as sa

NODE: Final[str] = "node1"
BEFORE_THE_LIE: Final[int] = 0x3000000
VOUCHED: Final[int] = 0x3004000
COMPLAINT: Final[str] = "LOG:  incorrect resource manager data checksum in record at"


class DiskEvidenceTests(HarnessFixture):
    def answer(self, stdout: str) -> None:
        """Every command prints `stdout`."""
        self.no_waiting()
        self.install(ScriptedRunner([("", ok(stdout))]))

    def test_a_flush_that_reached_the_disk_is_no_lie(self) -> None:
        self.answer("HELD-HONEST\nHELD-VOUCHED\n")
        with self.assertRaises(fp.FaultEffectNotObserved):
            sa._verify_flush_was_a_lie(NODE, BEFORE_THE_LIE, VOUCHED)

    def test_finding_no_wal_at_all_shows_no_lie(self) -> None:
        """A wrong path or timeline finds nothing, and would pass for a loss."""
        self.answer("")
        with self.assertRaises(fp.FaultPreconditionError):
            sa._verify_flush_was_a_lie(NODE, BEFORE_THE_LIE, VOUCHED)

    def test_wal_that_ends_where_the_lie_began_is_the_effect(self) -> None:
        self.answer("HELD-HONEST\n")
        sa._verify_flush_was_a_lie(NODE, BEFORE_THE_LIE, VOUCHED)

    def test_a_bit_the_disk_never_took_is_refused(self) -> None:
        self.answer("49 49\n")
        with self.assertRaises(fp.FaultEffectNotObserved):
            sa._flip_bit(NODE, "base/5/16384", 8_000)

    def test_a_bit_the_disk_holds_flipped_is_the_effect(self) -> None:
        self.answer("49 48\n")
        sa._flip_bit(NODE, "base/5/16384", 8_000)

    def test_a_replay_that_met_no_damage_is_refused(self) -> None:
        for log in ("LOG:  redo done at 0/3004000\n", f"{COMPLAINT} 0/30040008\n"):
            self.answer(log)
            with self.subTest(log), self.assertRaises(fp.FaultEffectNotObserved):
                sa._await_replay_ended_at(NODE, VOUCHED)

    def test_a_replay_that_ended_at_the_damage_is_the_effect(self) -> None:
        for where in ("0/3004000", "0/03004000"):
            self.answer(f"{COMPLAINT} {where}\n")
            with self.subTest(where):
                sa._await_replay_ended_at(NODE, VOUCHED)


if __name__ == "__main__":
    unittest.main()
