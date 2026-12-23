#!/usr/bin/env -S uv run --project testing python
"""Inversions for `trace_cutover.py`: each rule driven to its failing answer,
and each drift shown to trip its rule and no rule it does not name.

Run with:
    uv run --project testing python testing/test_trace_cutover.py
"""

from __future__ import annotations

import unittest
from dataclasses import dataclass, field
from typing import Final

import trace_check as tc
import trace_cutover as cut
from test_trace_check import BOUNDS, Run
from trace_run import drift_problems

BLUE: Final[tuple[int, ...]] = (1, 2, 3)
GREEN: Final[tuple[int, ...]] = (4, 5, 6)


def record(epoch: int, phase: str, authority: bool) -> dict[str, object]:
    return {"epoch": epoch, "phase": phase, "authority": authority}


@dataclass
class Clusters:
    """Both clusters' logs, each entry applied by every replica a beat apart."""

    run: Run = field(default_factory=Run)
    index: int = 0
    records: dict[tuple[int, ...], dict[str, object]] = field(default_factory=dict)

    def commit(
        self, nodes: tuple[int, ...], at: int, epoch: int, phase: str, authority: bool
    ) -> None:
        before = self.records.get(nodes, record(0, "Idle", False))
        after = record(epoch, phase, authority)
        self.index += 1
        for lag, node in enumerate(nodes):
            self.run.add(
                node, at + 10 * lag, kind="cutover", index=self.index, before=before, after=after
            )
        self.records[nodes] = after

    def fence(self, node: int, at: int, fenced: bool) -> int:
        return self.run.add(node, at, kind="client_fence", fenced=fenced)

    def handoff(self, evicted: frozenset[tuple[int, int]] = frozenset()) -> cut.Handoff:
        nodes = self.run.trace(evicted).nodes
        return cut.Handoff(
            {
                "blue": tc.Trace({n: nodes[n] for n in BLUE}),
                "green": tc.Trace({n: nodes[n] for n in GREEN}),
            }
        )

    def report(self) -> tc.Report:
        return cut.check(self.handoff(), BOUNDS)


def booted() -> Clusters:
    """Blue names itself the holder; green's roles are fenced from boot."""
    c = Clusters()
    c.commit(BLUE, 100, 0, "Idle", True)
    for node in GREEN:
        c.run.raft(node, 100, term=1, leader=4)
    c.fence(4, 200, True)
    return c


def sealed() -> Clusters:
    c = booted()
    c.commit(BLUE, 1_000, 0, "Armed", True)
    c.commit(BLUE, 1_100, 0, "Sealing", False)
    c.fence(1, 1_300, True)
    c.commit(BLUE, 1_500, 0, "Sealed", False)
    return c


def handed_off() -> Clusters:
    c = sealed()
    c.commit(BLUE, 2_000, 0, "Draining", False)
    c.commit(BLUE, 2_500, 1, "Transferred", False)
    c.commit(GREEN, 3_000, 1, "Transferred", True)
    c.fence(4, 3_100, False)
    return c


class CleanRunTest(unittest.TestCase):
    def test_a_clean_handoff_violates_nothing_and_checks_every_rule(self) -> None:
        report = handed_off().report()
        self.assertEqual((report.violations, report.unverifiable), ([], []))
        self.assertEqual(
            {r.name: report.checked[r.name] for r in cut.RULES},
            {
                "cutover-follows-protocol": 7,
                "seal-behind-fence": 1,
                "writes-only-after-transfer": 2,
                "one-cluster-writes": 1,
            },
        )

    def test_every_drift_trips_its_rule(self) -> None:
        handoff = handed_off().handoff()
        self.assertEqual(drift_problems(handoff, BOUNDS, cut.check, cut.DRIFTS), [])

    def test_the_reverse_cutover_is_the_same_protocol(self) -> None:
        c = handed_off()
        c.commit(GREEN, 4_000, 1, "Armed", True)
        c.commit(GREEN, 4_100, 1, "Sealing", False)
        c.fence(4, 4_300, True)
        c.commit(GREEN, 4_500, 1, "Sealed", False)
        c.commit(GREEN, 4_600, 1, "Draining", False)
        c.commit(GREEN, 4_700, 2, "Transferred", False)
        c.commit(BLUE, 5_000, 2, "Transferred", True)
        c.fence(1, 5_100, False)
        report = c.report()
        self.assertEqual(report.violations, [])
        self.assertEqual(report.checked[cut.ONE_CLUSTER_WRITES.name], 2)
        self.assertEqual(drift_problems(c.handoff(), BOUNDS, cut.check, cut.DRIFTS), [])

    def test_an_abort_gives_the_donor_its_authority_back(self) -> None:
        c = sealed()
        c.commit(BLUE, 2_000, 1, "Aborted", True)
        c.fence(1, 2_100, False)
        c.commit(BLUE, 3_000, 1, "Armed", True)
        self.assertEqual(c.report().violations, [])

    def test_a_handoff_that_never_ran_carries_no_drift(self) -> None:
        problems = drift_problems(booted().handoff(), BOUNDS, cut.check, cut.DRIFTS)
        self.assertEqual(len(problems), len(cut.DRIFTS), problems)


class ProtocolTest(unittest.TestCase):
    def test_a_boot_fenced_recipient_that_arms_itself_is_caught(self) -> None:
        # The spec's GreenSelfArm.
        c = booted()
        c.commit(GREEN, 1_000, 0, "Armed", True)
        report = c.report()
        self.assertNotEqual(report.violated(cut.FOLLOWS_PROTOCOL), [])
        self.assertNotEqual(report.violated(cut.ONE_CLUSTER_WRITES), [])

    def test_a_transfer_that_keeps_its_epoch_is_caught(self) -> None:
        c = sealed()
        c.commit(BLUE, 2_000, 0, "Draining", False)
        c.commit(BLUE, 2_500, 0, "Transferred", False)
        self.assertNotEqual(c.report().violated(cut.FOLLOWS_PROTOCOL), [])

    def test_a_replica_that_applied_an_entry_differently_is_caught(self) -> None:
        c = sealed()
        step = record(0, "Sealed", False)
        aborted = record(1, "Aborted", True)
        c.run.add(1, 2_000, kind="cutover", index=99, before=step, after=aborted)
        self.assertEqual(c.report().violations, [])
        drained = record(0, "Draining", False)
        c.run.add(2, 2_010, kind="cutover", index=99, before=step, after=drained)
        self.assertNotEqual(c.report().violated(cut.FOLLOWS_PROTOCOL), [])


class ClusterTest(unittest.TestCase):
    def test_a_donor_never_fenced_is_open_beside_the_recipient(self) -> None:
        c = booted()
        c.commit(BLUE, 1_000, 0, "Armed", True)
        c.commit(BLUE, 1_100, 0, "Sealing", False)
        c.commit(BLUE, 1_500, 0, "Sealed", False)
        c.commit(BLUE, 2_000, 0, "Draining", False)
        c.commit(BLUE, 2_500, 1, "Transferred", False)
        c.commit(GREEN, 3_000, 1, "Transferred", True)
        report = c.report()
        self.assertNotEqual(report.violated(cut.SEALS_BEHIND_FENCE), [])
        self.assertNotEqual(report.violated(cut.ONE_CLUSTER_WRITES), [])

    def test_an_epoch_accepted_before_its_transfer_is_caught(self) -> None:
        c = sealed()
        c.commit(BLUE, 2_000, 0, "Draining", False)
        c.commit(GREEN, 2_400, 1, "Transferred", True)
        c.commit(BLUE, 2_500, 1, "Transferred", False)
        report = c.report()
        self.assertEqual({f.rule for f in report.violations}, {cut.WRITES_AFTER_TRANSFER.name})

    def test_an_evicted_fence_makes_the_seal_unverifiable_not_violated(self) -> None:
        c = handed_off()
        lost = frozenset(
            (1, e.seq) for e in c.run.events[1] if e.data.get("kind") == "client_fence"
        )
        report = cut.check(c.handoff(evicted=lost), BOUNDS)
        self.assertEqual(report.violations, [])
        self.assertEqual(
            {f.rule for f in report.unverifiable},
            {cut.SEALS_BEHIND_FENCE.name, cut.ONE_CLUSTER_WRITES.name},
        )

    def test_a_replica_never_read_makes_a_missing_transfer_unverifiable(self) -> None:
        c = booted()
        c.commit(GREEN, 3_000, 1, "Transferred", True)
        handoff = c.handoff()
        blue = {n: t for n, t in handoff.clusters["blue"].nodes.items() if n != 1}
        partial = cut.Handoff({**handoff.clusters, "blue": tc.Trace(blue)})
        self.assertNotEqual(cut.check(handoff, BOUNDS).violated(cut.WRITES_AFTER_TRANSFER), [])
        self.assertEqual(cut.check(partial, BOUNDS).violations, [])


if __name__ == "__main__":
    unittest.main()
