"""Check a recorded run against `tla/read_lease.tla`.

A follower whose evidence of its leader's lease has run out records how long
ago it did, and the leader's fence records the tick at which it acted on a lapsed
lease. The nodes' stamps are compared directly, so the run must share one clock,
as containers on one host do.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Final

import trace_check as tc

EVIDENCE_ENDS_FIRST: Final[tc.Rule] = tc.Rule(
    "evidence-ends-before-the-fence",
    ("read_lease.RelaysOnlyUnderTheLease", "read_lease.Fence"),
    "a follower's evidence of its leader's lease runs out before that leader fences itself",
)

RULES: Final[tuple[tc.Rule, ...]] = (EVIDENCE_ENDS_FIRST,)


def _lapses(leader: tc.NodeTrace) -> list[int]:
    """When each lease of `leader` was first seen lapsed over a node that leads."""
    return [
        step.at_ms
        for before, step in zip(leader.writes, leader.writes[1:], strict=False)
        if before.lease_valid and not step.lease_valid and step.lease_leader
    ]


def _lapse_ending(trace: tc.Trace, step: tc.UnshownStep, bounds: tc.Bounds) -> int | None:
    """The lapse `step`'s evidence was about: the nearest one within a lease of
    where it ran out. None when only the follower lost its leader."""
    leader = trace.nodes.get(step.leader)
    lapses = [] if leader is None else _lapses(leader)
    near = [at for at in lapses if abs(at - step.ran_out_ms) <= bounds.hold_down_ms]
    return min(near, key=lambda at: abs(at - step.ran_out_ms), default=None)


def check(trace: tc.Trace, bounds: tc.Bounds, report: tc.Report) -> None:
    """Add what `RULES` find in `trace` to `report`."""
    for node in trace.nodes.values():
        for step in node.unshown:
            lapse = _lapse_ending(trace, step, bounds)
            if lapse is None:
                continue
            report.checked[EVIDENCE_ENDS_FIRST.name] += 1
            late = step.ran_out_ms - lapse
            if late > tc.CLOCK_SLACK_MS:
                report.violations.append(
                    tc.Finding(
                        EVIDENCE_ENDS_FIRST.name,
                        node.node,
                        f"could relay to node{step.leader} for {late} ms after its fence "
                        f"(seq {step.seq})",
                    )
                )


def drift_evidence_outlives_the_fence(trace: tc.Trace, bounds: tc.Bounds) -> tc.Trace:
    """The leader answered with the rest of its lease instead of the time to its
    own fence."""
    for node in trace.nodes.values():
        for step in node.unshown:
            lapse = _lapse_ending(trace, step, bounds)
            if lapse is None:
                continue
            late = replace(step, ran_out_ms=lapse + bounds.hold_down_ms // 2)
            unshown = tuple(late if s == step else s for s in node.unshown)
            return tc.with_node(trace, replace(node, unshown=unshown))
    raise tc.DriftNotApplicable("no follower's evidence ran out with its leader's lease")


DRIFTS: Final[tuple[tc.Drift[tc.Trace], ...]] = (
    tc.Drift(
        "evidence that outlives the fence",
        EVIDENCE_ENDS_FIRST,
        drift_evidence_outlives_the_fence,
    ),
)
