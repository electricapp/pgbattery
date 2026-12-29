#!/usr/bin/env -S uv run --project testing python
"""Inversions for `trace_check.py`.

A synthetic three-node failover goes through the same parse boundary the live
trace does. Every rule is driven to its failing answer, every drift is shown to
trip the rule it targets, and a hole in the trace is shown to make an instance
unverifiable rather than violated.

Run with:
    uv run --project testing python testing/test_trace_check.py
"""

from __future__ import annotations

import unittest
from collections import defaultdict
from typing import Final

import api_models
import trace_check as tc
from trace_run import drift_problems

BOUNDS: Final[tc.Bounds] = tc.Bounds(hold_down_ms=2_000, voters=3)


class Run:
    """Per-node event streams, sequence-numbered in the order added."""

    def __init__(self) -> None:
        self.events: defaultdict[int, list[api_models.DebugEvent]] = defaultdict(list)

    def add(self, node: int, at: int, event_type: str = "spec", **data: object) -> int:
        seq = len(self.events[node]) + 1
        self.events[node].append(
            api_models.DebugEvent(
                seq=seq, timestamp_ms=at, event_type=event_type, node_id=node, data=data
            )
        )
        return seq

    def raft(self, node: int, at: int, term: int, leader: int | None) -> int:
        return self.add(node, at, kind="raft", term=term, leader=leader)

    def leads(self, node: int, at: int, term: int) -> int:
        """`node` learns that it leads `term`."""
        self.raft(node, at, term=term, leader=node)
        return self.add(node, at, kind="leads", term=term)

    def open(self, node: int, at: int) -> int:
        return self.add(node, at, kind="open")

    def writes(
        self, node: int, at: int, writable: bool | None, lease_valid: bool, lease_leader: bool
    ) -> int:
        return self.add(
            node,
            at,
            kind="writes",
            writable=writable,
            lease_valid=lease_valid,
            lease_leader=lease_leader,
        )

    def vote(self, node: int, at: int, term: int, candidate: int, granted: bool = True) -> int:
        return self.add(node, at, kind="vote", term=term, candidate=candidate, granted=granted)

    def settled(
        self, node: int, at: int, term: int, timeline: int, lsn: int, *, gone: bool = False
    ) -> int:
        end = {"timeline": timeline, "lsn": lsn}
        return self.add(node, at, kind="settled", term=term, wal=end, gone=gone)

    def cleared(
        self,
        node: int,
        at: int,
        term: int,
        timeline: int,
        lsn: int,
        voter_sets: tuple[tuple[int, ...], ...] = ((1, 2, 3),),
    ) -> int:
        end = {"timeline": timeline, "lsn": lsn}
        return self.add(node, at, kind="cleared", term=term, wal=end, voter_sets=voter_sets)

    def trace(self, evicted: frozenset[tuple[int, int]] = frozenset()) -> tc.Trace:
        return tc.Trace(
            {
                node: tc.node_trace(
                    node,
                    [e for e in events if (node, e.seq) not in evicted],
                    current_seq=len(events),
                )
                for node, events in self.events.items()
            }
        )


def bootstrap(run: Run) -> None:
    """node1 bootstraps and opens; node2 and node3 join as standbys."""
    run.leads(1, 0, term=1)
    run.writes(1, 10, writable=False, lease_valid=False, lease_leader=True)
    run.open(1, 2_000)
    run.writes(1, 2_010, writable=True, lease_valid=True, lease_leader=True)
    for node in (2, 3):
        run.raft(node, 20, term=1, leader=1)
        run.writes(node, 30, writable=False, lease_valid=False, lease_leader=False)


def failover(run: Run, open_at: int = 6_200) -> dict[str, int]:
    """node1 is cut off; node2 wins term 2 on node3's vote and opens."""
    bootstrap(run)
    seqs = {"fence": run.writes(1, 4_000, writable=False, lease_valid=False, lease_leader=True)}
    run.raft(2, 4_100, term=2, leader=None)
    seqs["vote"] = run.vote(3, 4_190, term=2, candidate=2)
    run.raft(3, 4_191, term=2, leader=None)
    seqs["leads"] = run.leads(2, 4_200, term=2)
    run.raft(3, 4_210, term=2, leader=2)
    seqs["settled"] = run.settled(3, 4_220, term=2, timeline=1, lsn=500)
    run.cleared(2, 4_230, term=2, timeline=1, lsn=500)
    seqs["open"] = run.open(2, open_at)
    run.writes(2, open_at + 50, writable=True, lease_valid=True, lease_leader=True)
    run.raft(1, 9_000, term=2, leader=2)
    run.writes(1, 9_001, writable=False, lease_valid=False, lease_leader=False)
    return seqs


def checked(run: Run) -> tc.Report:
    return tc.check(run.trace(), BOUNDS)


class CleanRunTest(unittest.TestCase):
    def test_a_clean_failover_violates_nothing_and_checks_every_rule(self) -> None:
        run = Run()
        failover(run)
        report = checked(run)
        self.assertEqual(report.violations, [])
        unchecked = [r.name for r in tc.RULES if report.checked[r.name] == 0]
        self.assertEqual(unchecked, [], "a rule the synthetic run never exercised")

    def test_a_founder_nobody_voted_for_is_held_to_its_own_stamp(self) -> None:
        run = Run()
        bootstrap(run)
        report = checked(run)
        self.assertEqual(report.checked[tc.OPEN_GATED.name], 1)
        self.assertEqual(report.checked[tc.HOLD_DOWN_FROM_WIN.name], 0)
        self.assertIn(tc.HOLD_DOWN_FROM_WIN.name, {f.rule for f in report.unverifiable})


class DriftTest(unittest.TestCase):
    """Each drift, applied to the clean run, trips the rule it targets and no
    rule it does not name."""

    def test_every_drift_trips_its_rule(self) -> None:
        run = Run()
        failover(run)
        self.assertEqual(checked(run).violations, [])
        self.assertEqual(drift_problems(run.trace(), BOUNDS, tc.check, tc.DRIFTS), [])

    def test_a_drift_missed_or_misdirected_is_reported(self) -> None:
        run = Run()
        failover(run)
        drifts: tuple[tc.Drift[tc.Trace], ...] = (
            tc.Drift("nothing", tc.OPEN_GATED, lambda trace, _: trace),
            tc.Drift("wrong rule", tc.OPEN_GATED, tc.drift_double_vote),
        )
        self.assertEqual(
            drift_problems(run.trace(), BOUNDS, tc.check, drifts),
            [
                "drift 'nothing' did not trip open-gated",
                "drift 'wrong rule' did not trip open-gated",
                "drift 'wrong rule' also tripped ['one-vote-per-term']",
            ],
        )

    def test_a_drift_without_its_shape_says_so(self) -> None:
        run = Run()
        bootstrap(run)
        with self.assertRaises(tc.DriftNotApplicable):
            tc.drift_open_inside_hold_down(run.trace(), BOUNDS)


class HoldDownTest(unittest.TestCase):
    def test_an_open_inside_the_hold_down_is_caught_both_ways(self) -> None:
        run = Run()
        failover(run, open_at=5_000)
        report = checked(run)
        self.assertNotEqual(report.violated(tc.OPEN_GATED), [])
        self.assertNotEqual(report.violated(tc.HOLD_DOWN_FROM_WIN), [])

    def test_a_hold_down_that_ran_before_the_vote_is_caught_by_the_vote(self) -> None:
        # The winner's stamp is of its campaign, 90 ms before the vote it needed.
        run = Run()
        bootstrap(run)
        run.add(2, 4_100, kind="leads", term=2)
        run.vote(3, 4_190, term=2, candidate=2)
        run.raft(2, 4_200, term=2, leader=2)
        run.open(2, 6_100)
        report = checked(run)
        self.assertEqual(report.violated(tc.OPEN_GATED), [])
        self.assertNotEqual(report.violated(tc.HOLD_DOWN_FROM_WIN), [])

    def test_a_reelected_primary_that_opens_at_once_is_caught(self) -> None:
        # node1 hears term 2, wins term 3 over the primary it never demoted,
        # and opens with no promotion to hold it.
        run = Run()
        bootstrap(run)
        run.raft(1, 3_000, term=2, leader=None)
        run.writes(1, 3_050, writable=False, lease_valid=False, lease_leader=False)
        run.leads(1, 3_500, term=3)
        run.open(1, 3_800)
        run.writes(1, 3_850, writable=True, lease_valid=True, lease_leader=True)
        self.assertNotEqual(checked(run).violated(tc.OPEN_GATED), [])

    def test_an_open_on_the_stamp_of_an_earlier_term_is_caught(self) -> None:
        run = Run()
        bootstrap(run)
        run.raft(1, 3_000, term=3, leader=1)
        run.open(1, 3_800)
        self.assertNotEqual(checked(run).violated(tc.OPEN_GATED), [])

    def test_a_hole_where_it_was_stamped_is_unverifiable_not_violated(self) -> None:
        run = Run()
        seqs = failover(run)
        report = tc.check(run.trace(evicted=frozenset({(2, seqs["leads"])})), BOUNDS)
        self.assertEqual(report.violated(tc.OPEN_GATED), [])
        self.assertIn(tc.OPEN_GATED.name, {f.rule for f in report.unverifiable})

    def test_an_open_believing_another_leader_is_caught(self) -> None:
        run = Run()
        bootstrap(run)
        run.open(2, 500)
        self.assertNotEqual(checked(run).violated(tc.OPEN_GATED), [])


class WriteStateTest(unittest.TestCase):
    def test_writable_without_an_open_is_caught(self) -> None:
        run = Run()
        run.raft(1, 0, term=1, leader=1)
        run.writes(1, 10, writable=False, lease_valid=True, lease_leader=True)
        run.writes(1, 100, writable=True, lease_valid=True, lease_leader=True)
        self.assertNotEqual(checked(run).violated(tc.WRITABLE_VIA_OPEN), [])

    def test_an_open_seen_closed_while_it_applies_is_one_open(self) -> None:
        # The gate traces its open before applying it, so a fence tick can
        # still read the primary closed in between. Only a writable primary
        # closing again needs a second open.
        run = Run()
        run.raft(1, 0, term=1, leader=1)
        run.open(1, 10)
        run.writes(1, 20, writable=False, lease_valid=True, lease_leader=True)
        run.writes(1, 120, writable=True, lease_valid=True, lease_leader=True)
        self.assertEqual(checked(run).violated(tc.WRITABLE_VIA_OPEN), [])
        run.writes(1, 2_000, writable=False, lease_valid=False, lease_leader=True)
        run.writes(1, 3_000, writable=True, lease_valid=True, lease_leader=True)
        self.assertNotEqual(checked(run).violated(tc.WRITABLE_VIA_OPEN), [])

    def test_writable_when_the_trace_starts_is_unverifiable(self) -> None:
        run = Run()
        run.raft(1, 0, term=1, leader=1)
        run.writes(1, 100, writable=True, lease_valid=True, lease_leader=True)
        report = tc.check(run.trace(evicted=frozenset({(1, 1)})), BOUNDS)
        self.assertEqual(report.violated(tc.WRITABLE_VIA_OPEN), [])
        self.assertIn(tc.WRITABLE_VIA_OPEN.name, {f.rule for f in report.unverifiable})

    def test_an_unread_writability_under_an_invalid_lease_is_unverifiable(self) -> None:
        run = Run()
        bootstrap(run)
        run.writes(1, 2_000, writable=None, lease_valid=False, lease_leader=True)
        report = checked(run)
        self.assertEqual(report.violated(tc.FENCE_LANDS), [])
        self.assertIn(tc.FENCE_LANDS.name, {f.rule for f in report.unverifiable})

    def test_overlap_with_an_unread_writability_is_unverifiable(self) -> None:
        run = Run()
        bootstrap(run)
        run.raft(2, 500, term=2, leader=2)
        run.writes(2, 600, writable=None, lease_valid=True, lease_leader=True)
        report = checked(run)
        self.assertEqual(report.violated(tc.ONE_WRITE_AUTHORITY), [])
        self.assertIn(tc.ONE_WRITE_AUTHORITY.name, {f.rule for f in report.unverifiable})

    def test_spans_end_at_the_step_that_gives_authority_up(self) -> None:
        run = Run()
        failover(run)
        spans = tc.authority_spans(run.trace().nodes[1])
        self.assertEqual(spans, [tc.Span(1, 2_010, 4_000, certain=True)])


class ClearanceTest(unittest.TestCase):
    def clearance(self, settled_in: int, timeline: int, lsn: int) -> tc.Report:
        """node2 is cleared in term 2 with WAL to 500 on timeline 2, over what
        node3 settled on."""
        run = Run()
        run.raft(1, 0, term=1, leader=None)
        run.settled(3, 10, term=settled_in, timeline=timeline, lsn=lsn)
        run.cleared(2, 20, term=2, timeline=2, lsn=500)
        return checked(run)

    def test_a_leader_is_cleared_only_over_wal_it_has(self) -> None:
        for settled_in, timeline, lsn, holds in (
            (2, 2, 500, True),
            (2, 2, 501, False),
            # The Elle asymmetric_partition term-4 shape, and its converse.
            (2, 1, 9_000, True),
            (2, 3, 1, False),
            # An answer to an earlier leader counts for nothing.
            (1, 2, 500, False),
        ):
            with self.subTest(settled_in=settled_in, timeline=timeline, lsn=lsn):
                violated = self.clearance(settled_in, timeline, lsn).violated(
                    tc.CLEARED_BY_A_MAJORITY
                )
                self.assertEqual(violated == [], holds)

    def test_a_majority_is_of_the_voters_in_force(self) -> None:
        for voter_sets, holds in (
            (((2,),), True),  # A founder is alone.
            (((1, 2),), False),
            (((1, 2, 4),), False),  # node3 is a learner; its answer is no vote.
            (((1, 2, 3), (2, 3, 4)), True),
            (((1, 2, 3), (1, 2, 4)), False),
        ):
            with self.subTest(voter_sets=voter_sets):
                run = Run()
                run.raft(1, 0, term=1, leader=None)
                run.raft(4, 0, term=1, leader=None)
                run.settled(3, 10, term=2, timeline=2, lsn=500)
                run.cleared(2, 20, term=2, timeline=2, lsn=500, voter_sets=voter_sets)
                violated = checked(run).violated(tc.CLEARED_BY_A_MAJORITY)
                self.assertEqual(violated == [], holds)

    def test_what_is_gone_counts_once_every_voter_has_said_so(self) -> None:
        for voters, gone, holds in (
            ((2, 3), True, True),
            ((2, 3), False, False),
            ((1, 2, 3), True, False),
        ):
            with self.subTest(voters=voters, gone=gone):
                run = Run()
                run.raft(1, 0, term=1, leader=None)
                run.settled(3, 10, term=2, timeline=2, lsn=501, gone=gone)
                run.cleared(2, 20, term=2, timeline=2, lsn=500, voter_sets=(voters,))
                violated = checked(run).violated(tc.CLEARED_BY_A_MAJORITY)
                self.assertEqual(violated == [], holds)

    def test_an_unread_answer_is_unverifiable(self) -> None:
        run = Run()
        seqs = failover(run)
        report = tc.check(run.trace(evicted=frozenset({(3, seqs["settled"])})), BOUNDS)
        self.assertEqual(report.violated(tc.CLEARED_BY_A_MAJORITY), [])
        self.assertIn(tc.CLEARED_BY_A_MAJORITY.name, {f.rule for f in report.unverifiable})


class VoteTest(unittest.TestCase):
    def test_a_grant_below_the_voters_own_term_is_caught(self) -> None:
        run = Run()
        run.raft(3, 0, term=5, leader=None)
        run.vote(3, 10, term=4, candidate=2)
        self.assertNotEqual(checked(run).violated(tc.ONE_VOTE_PER_TERM), [])

    def test_a_leader_unseen_by_absent_voters_is_unverifiable(self) -> None:
        # node2 and node3 joined after node1 led term 1.
        run = Run()
        bootstrap(run)
        report = checked(run)
        self.assertEqual(report.violated(tc.LEADER_HAS_QUORUM), [])
        self.assertIn(tc.LEADER_HAS_QUORUM.name, {f.rule for f in report.unverifiable})


class BoundaryTest(unittest.TestCase):
    def test_holes_are_every_sequence_number_never_read(self) -> None:
        run = Run()
        run.add(1, 0, event_type="leader_change")
        run.raft(1, 1, term=1, leader=1)
        run.add(1, 2, event_type="fence")
        trace = run.trace(evicted=frozenset({(1, 1)}))
        node = trace.nodes[1]
        self.assertEqual(node.missing, (1,))
        self.assertEqual(len(node.raft), 1, "only spec events become steps")
        self.assertFalse(node.known_before(2))
        self.assertTrue(node.gap_free(1, 3))

    def test_an_event_of_another_node_is_refused(self) -> None:
        event = api_models.DebugEvent(
            seq=1, timestamp_ms=0, event_type="spec", node_id=2, data={"kind": "open"}
        )
        with self.assertRaises(tc.TraceParseError):
            tc.node_trace(1, [event], current_seq=1)

    def test_a_malformed_spec_event_is_refused(self) -> None:
        event = api_models.DebugEvent(
            seq=1, timestamp_ms=0, event_type="spec", node_id=1, data={"kind": "raft"}
        )
        with self.assertRaises(ValueError):
            tc.node_trace(1, [event], current_seq=1)


if __name__ == "__main__":
    unittest.main()
