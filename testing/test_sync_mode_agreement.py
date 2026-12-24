#!/usr/bin/env -S uv run --project testing python
"""Self-tests for the RW-11 sync-mode checker.

The checker decides whether the committed mode stays looser than the durability
actually in force. Every rule it applies is driven to both answers here, because
one that has only ever seen healthy input is one nobody has watched fail.

Run with:
    uv run --project testing python testing/test_sync_mode_agreement.py
"""

from __future__ import annotations

import unittest
from unittest import mock

import sync_mode_agreement as sm

SYNC_LIST = "FIRST 1 (node2, node3)"


def sample(replicated: bool | None, guc: str | None) -> sm.Sample:
    return sm.Sample(leader="node1", replicated=replicated, guc=guc)


class DisagreementTest(unittest.TestCase):
    """Only a flag looser than the GUC is a finding. The other direction is the
    deliberate ordering: committing `active=true` early only tightens the gate."""

    def test_loose_flag_against_a_sync_list_is_the_finding(self) -> None:
        self.assertTrue(sample(False, SYNC_LIST).disagrees)

    def test_a_tight_flag_against_an_empty_list_is_not(self) -> None:
        self.assertFalse(sample(True, "").disagrees)

    def test_agreement_in_either_direction_is_not(self) -> None:
        self.assertFalse(sample(True, SYNC_LIST).disagrees)
        self.assertFalse(sample(False, "").disagrees)

    def test_no_transition_observed_is_not(self) -> None:
        """`None` selects the tight threshold, so it can never be too loose."""
        self.assertFalse(sample(None, SYNC_LIST).disagrees)

    def test_an_unreachable_leader_is_neither_a_finding_nor_a_fallback(self) -> None:
        """Absence of evidence. Reading it as an empty sync list would
        manufacture the disagreement the suite exists to look for."""
        self.assertFalse(sample(False, None).disagrees)
        self.assertFalse(sample(False, None).fallen_back)


class FollowingTest(unittest.TestCase):
    """The flag may trail the list. It may not stay behind."""

    def follow(self, *seen: sm.Sample) -> sm.Sample:
        rounds = iter(seen)
        last = seen[-1]
        with mock.patch.object(sm, "TRANSITION_TIMEOUT_S", 0.0 if len(seen) == 1 else 60.0):
            return sm.await_flag_follows(lambda: next(rounds, last))

    def setUp(self) -> None:
        patcher = mock.patch("time.sleep")
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_a_flag_that_catches_up_passes(self) -> None:
        caught_up = sample(True, SYNC_LIST)
        followed = self.follow(sample(False, ""), sample(False, SYNC_LIST), caught_up)
        self.assertEqual(followed, caught_up)

    def test_a_flag_that_stays_behind_is_the_violation(self) -> None:
        with self.assertRaises(sm.SyncModeViolation):
            self.follow(sample(False, SYNC_LIST))

    def test_a_list_that_never_refills_is_no_verdict(self) -> None:
        for stuck in (sample(False, ""), sample(True, ""), sample(False, None)):
            with self.subTest(stuck), self.assertRaises(sm.PreconditionError):
                self.follow(stuck)


class PhaseSelectionTest(unittest.TestCase):
    """A run that executes no phase reports no violation, which is what a clean
    run reports too. Selecting nothing has to be impossible rather than quiet."""

    def test_no_argument_runs_every_phase(self) -> None:
        self.assertEqual(sm.selected_phases(""), sm.ALL_PHASES)

    def test_whitespace_only_runs_every_phase(self) -> None:
        self.assertEqual(sm.selected_phases("  ,  "), sm.ALL_PHASES)

    def test_one_name_runs_that_phase(self) -> None:
        self.assertEqual(sm.selected_phases("failover"), (sm.Phase.FAILOVER,))

    def test_both_names_run_in_the_order_given(self) -> None:
        self.assertEqual(sm.selected_phases("failover, heal"), (sm.Phase.FAILOVER, sm.Phase.HEAL))

    def test_an_unknown_name_is_refused_rather_than_dropped(self) -> None:
        with self.assertRaises(sm.PreconditionError) as caught:
            sm.selected_phases("heal,typo")
        self.assertIn("typo", str(caught.exception))


if __name__ == "__main__":
    unittest.main(verbosity=2)
