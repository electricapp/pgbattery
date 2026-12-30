#!/usr/bin/env -S uv run --project testing python
"""Unit tests for the attack table: an attack that hit nothing has to raise.

Run with:
    uv run --project testing python testing/test_attacks.py
"""

from __future__ import annotations

import subprocess
import unittest
from collections.abc import Sequence
from pathlib import Path
from threading import Thread
from typing import Final
from unittest import mock

from fault_primitives import (
    LEASE_METRIC,
    CommandResult,
    FaultEffectNotObserved,
    FaultError,
    FaultInjectionError,
)
from harness_fakes import HarnessFixture, ScriptedRunner, fail, ok
from linreg import attacks
from linreg.attacks import (
    ATTACK_DISPATCH,
    ATTACKS,
    INVERSIONS,
    STORM_KINDS,
    InjectorOutcome,
    attack_named,
    drive,
    kill_leader,
    pg_only_kill,
    storm_plan,
    transfer_leader,
)
from linreg.config import WorkloadConfig
from linreg.records import History, Op

LEADER: Final[tuple[str, CommandResult]] = ("/metrics", ok(f"{LEASE_METRIC} 1"))
REFUSED: Final[tuple[str, CommandResult]] = ("", fail("refused"))


class Postmasters(ScriptedRunner):
    """The leader's postmaster at each look, the last of them from then on."""

    def __init__(self, seen: Sequence[str], rules: Sequence[tuple[str, CommandResult]]) -> None:
        super().__init__(rules)
        self.seen = list(seen)

    def __call__(self, cmd: str, timeout_s: float) -> CommandResult:
        if "pgrep" not in cmd:
            return super().__call__(cmd, timeout_s)
        return ok(self.seen.pop(0) if len(self.seen) > 1 else self.seen[0])


class AttacksThatHitNothing(HarnessFixture):
    """The run finds no anomaly in a workload nobody disturbed, and would pass."""

    def setUp(self) -> None:
        self.no_waiting()

    def no_attack_passes(self, *world: tuple[str, CommandResult]) -> None:
        for attack in ATTACKS:
            with self.subTest(attack):
                self.install(ScriptedRunner(world))
                with self.assertRaises(FaultError):
                    attack_named(attack, seed=1)()

    def test_the_command_is_refused(self) -> None:
        self.no_attack_passes(LEADER, REFUSED)

    def test_nobody_leads(self) -> None:
        self.no_attack_passes(REFUSED)

    def test_the_killed_container_runs_on(self) -> None:
        container = ("docker compose ps", ok("abc"))
        runs = ("docker inspect", ok("running 2026-12-24T16:00:00Z 0"))
        self.install(ScriptedRunner([LEADER, container, runs]))
        with self.assertRaises(FaultEffectNotObserved):
            kill_leader()

    def test_a_server_is_killed_once_it_is_gone_whatever_pkill_says(self) -> None:
        """It finds none left to signal if they die while it looks."""
        for pkill, servers, dies in [
            (fail("", 1), ["47 1001", "47 9009"], True),
            (ok(), ["47 1001", "47 1001"], False),
        ]:
            self.install(Postmasters(servers, [LEADER, ("pkill", pkill)]))
            with self.subTest(dies=dies):
                if dies:
                    pg_only_kill()
                else:
                    with self.assertRaises(FaultEffectNotObserved):
                        pg_only_kill()


class MatrixCoverage(unittest.TestCase):
    def test_the_matrix_runs_every_attack_there_is(self) -> None:
        """An attack the matrix does not list is one nobody runs."""
        matrix = Path(__file__).with_name("run_elle_matrix.sh")
        listed = subprocess.run(
            [matrix, "--list-attacks"], capture_output=True, text=True, check=True
        ).stdout.split()
        self.assertEqual(sorted(listed), sorted(set(ATTACKS) - INVERSIONS))


class HandOvers(HarnessFixture):
    def test_a_leader_that_refuses_for_now_is_asked_again(self) -> None:
        """It refuses until it has heard how much WAL the target holds, which a
        leader that was handed the lead a moment ago has not."""
        self.no_waiting()
        refusal = CommandResult(22, "retry after replication converges", "")
        answers = [refusal, refusal, ok()]

        class Asked(ScriptedRunner):
            def __call__(self, cmd: str, timeout_s: float) -> CommandResult:
                asks = "transfer-leadership" in cmd
                return answers.pop(0) if asks else super().__call__(cmd, timeout_s)

        self.install(Asked([LEADER]))
        transfer_leader()
        self.assertEqual(answers, [])


class DrivenRuns(unittest.TestCase):
    """What lies between the faults is counted, never timed."""

    def order_of(self, waves: int) -> str:
        """`r`ecovery, a write that is refused, `w`rites that land, and `f`aults."""
        seen: list[str] = []
        history = History()

        def the_workload_goes_on(_seconds: float) -> None:
            lands = seen[-1] != "r"
            seen.append("w" if lands else "-")
            history.append(Op(op_id=0, key=0, kind="write", invoke_ts=0.0, result=lands))

        with (
            mock.patch.object(attacks, "recover", lambda: seen.append("r")),
            mock.patch("time.sleep", the_workload_goes_on),
        ):
            drive(history, lambda: seen.append("f"), WorkloadConfig(clean_ops=2, waves=waves))
        return "".join(seen)

    def test_every_second_fault_hits_a_broken_cluster(self) -> None:
        self.assertEqual(self.order_of(1), "r-wwfr-ww")
        self.assertEqual(self.order_of(4), "r-wwffr-wwffr-ww")


class Storms(unittest.TestCase):
    def test_a_seed_gives_one_schedule_and_another_seed_another(self) -> None:
        self.assertEqual(storm_plan(4_242), storm_plan(4_242))
        plans = {tuple(storm_plan(seed)) for seed in range(40)}
        self.assertGreater(len(plans), 1)
        for plan in plans:
            self.assertTrue(3 <= len(plan) <= 5)
            self.assertEqual(list(plan), sorted(plan, key=lambda fault: fault[0]))

    def test_every_kind_can_be_fired(self) -> None:
        """One that cannot raises in a daemon thread and is a fault that never was."""
        self.assertLessEqual(set(STORM_KINDS), set(ATTACK_DISPATCH))

    @staticmethod
    def _storm(
        *kinds: tuple[str, BaseException | None],
    ) -> list[tuple[str, InjectorOutcome, Thread]]:
        faults = []
        for kind, error in kinds:
            outcome = InjectorOutcome(error=error, finished=True)
            thread = Thread(target=lambda: None)
            thread.start()
            faults.append((kind, outcome, thread))
        return faults

    def test_a_storm_in_which_nothing_landed_fails(self) -> None:
        missed = RuntimeError("service node1 is not running")
        with self.assertRaises(FaultInjectionError):
            attacks._settle_storm(self._storm(("kill", missed), ("partition", missed)))

    def test_one_landed_fault_is_a_storm(self) -> None:
        missed = RuntimeError("service node1 is not running")
        attacks._settle_storm(self._storm(("kill", None), ("partition", missed)))


if __name__ == "__main__":
    unittest.main()
