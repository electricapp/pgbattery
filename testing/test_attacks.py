#!/usr/bin/env -S uv run --project testing python
"""Unit tests for the attack table: an attack that hit nothing has to raise.

Run with:
    uv run --project testing python testing/test_attacks.py
"""

from __future__ import annotations

import unittest
from typing import Final

from fault_primitives import LEASE_METRIC, CommandResult, FaultEffectNotObserved, FaultError
from harness_fakes import HarnessFixture, ScriptedRunner, fail, ok
from linreg.attacks import ATTACK_DISPATCH, kill_leader_after

LEADER: Final[tuple[str, CommandResult]] = ("/metrics", ok(f"{LEASE_METRIC} 1"))
REFUSED: Final[tuple[str, CommandResult]] = ("", fail("refused"))


class AttacksThatHitNothing(HarnessFixture):
    """The run finds no anomaly in a workload nobody disturbed, and would pass."""

    def setUp(self) -> None:
        self.no_waiting()

    def no_attack_passes(self, *world: tuple[str, CommandResult]) -> None:
        for attack, inject in ATTACK_DISPATCH.items():
            with self.subTest(attack):
                self.install(ScriptedRunner(world))
                with self.assertRaises((FaultError, NotImplementedError)):
                    inject(0.0)

    def test_the_command_is_refused(self) -> None:
        self.no_attack_passes(LEADER, REFUSED)

    def test_nobody_leads(self) -> None:
        self.no_attack_passes(REFUSED)

    def test_the_killed_container_runs_on(self) -> None:
        container = ("docker compose ps", ok("abc"))
        runs = ("docker inspect", ok("running 2026-12-24T16:00:00Z 0"))
        self.install(ScriptedRunner([LEADER, container, runs]))
        with self.assertRaises(FaultEffectNotObserved):
            kill_leader_after(0.0)


if __name__ == "__main__":
    unittest.main()
