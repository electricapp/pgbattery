"""Check a recorded run against `tla/timeline_verification.tla`.

A node shows its timeline three ways: the control file read as it promotes or
follows, which can lag, and where its WAL ended when it promoted or answered a
vote, which cannot. So every sighting is a floor under the later ones, and only
the WAL's end is held to it.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Final

import trace_check as tc

PROMOTION_ADVANCES: Final[tc.Rule] = tc.Rule(
    "promotion-advances-timeline",
    ("timeline_verification.VerifyTimelineSafety",),
    "a promotion lands on a later timeline than any its node was on",
)
FOLLOWS_NO_EARLIER: Final[tc.Rule] = tc.Rule(
    "follows-no-earlier-timeline",
    ("timeline_verification.PropagateTimeline", "timeline_verification.RewindOntoPrimary"),
    "a node moves onto a leader only if the leader's timeline is no earlier than its own",
)
TIMELINE_MONOTONIC: Final[tc.Rule] = tc.Rule(
    "timeline-monotonic",
    ("timeline_verification.TimelineMonotonic",),
    "a node's WAL never ends on an earlier timeline than one it was on before",
)

RULES: Final[tuple[tc.Rule, ...]] = (PROMOTION_ADVANCES, FOLLOWS_NO_EARLIER, TIMELINE_MONOTONIC)


def _floor(node: tc.NodeTrace, seq: int) -> int:
    """The latest timeline `node` was seen on before `seq`; 0 when on none."""
    seen = [(p.seq, max(p.left, p.onto or 0)) for p in node.promotions]
    seen += [(f.seq, f.local) for f in node.follows]
    seen += [(v.seq, v.voter_wal.timeline) for v in node.votes if v.voter_wal is not None]
    return max((timeline for at, timeline in seen if at < seq), default=0)


def _decide(report: tc.Report, rule: tc.Rule, node: int, holds: bool, detail: str) -> None:
    report.checked[rule.name] += 1
    if not holds:
        report.violations.append(tc.Finding(rule.name, node, detail))


def _check_node(node: tc.NodeTrace, report: tc.Report) -> None:
    for promotion in node.promotions:
        floor = max(promotion.left, _floor(node, promotion.seq))
        detail = f"promoted from timeline {floor} onto {promotion.onto} (seq {promotion.seq})"
        if promotion.onto is None:
            report.unverifiable.append(tc.Finding(PROMOTION_ADVANCES.name, node.node, detail))
            continue
        _decide(report, PROMOTION_ADVANCES, node.node, promotion.onto > floor, detail)
        _decide(report, TIMELINE_MONOTONIC, node.node, promotion.onto >= floor, detail)
    for follow in node.follows:
        floor = max(follow.local, _floor(node, follow.seq))
        detail = f"on timeline {floor}, followed a leader on {follow.leader} (seq {follow.seq})"
        _decide(report, FOLLOWS_NO_EARLIER, node.node, follow.leader >= floor, detail)
    for vote in node.votes:
        if vote.voter_wal is None:
            continue
        floor = _floor(node, vote.seq)
        detail = f"on timeline {vote.voter_wal.timeline} after {floor} (seq {vote.seq})"
        if floor > 0:
            _decide(report, TIMELINE_MONOTONIC, node.node, vote.voter_wal.timeline >= floor, detail)
        elif not node.known_before(vote.seq):
            report.unverifiable.append(tc.Finding(TIMELINE_MONOTONIC.name, node.node, detail))


def check(trace: tc.Trace, report: tc.Report) -> None:
    """Add what `RULES` find in `trace` to `report`."""
    for node in trace.nodes.values():
        _check_node(node, report)


# ---------------------------------------------------------------------------
# Drifts
# ---------------------------------------------------------------------------


def _last_promotion(trace: tc.Trace) -> tuple[tc.NodeTrace, tc.PromotionStep, int]:
    """The run's last promotion that landed, its node, and where it landed."""
    landed = [
        (node, step, step.onto)
        for node in trace.nodes.values()
        for step in node.promotions
        if step.onto is not None
    ]
    if not landed:
        raise tc.DriftNotApplicable("no promotion was recorded")
    return max(landed, key=lambda found: found[1].at_ms)


def drift_promotion_reuses_its_timeline(trace: tc.Trace, bounds: tc.Bounds) -> tc.Trace:
    """A promotion lands on the timeline its node was already on."""
    node, step, _ = _last_promotion(trace)
    stuck = replace(step, onto=max(step.left, _floor(node, step.seq)))
    promotions = tuple(stuck if p == step else p for p in node.promotions)
    return tc.with_node(trace, replace(node, promotions=promotions))


def drift_follow_onto_an_earlier_timeline(trace: tc.Trace, bounds: tc.Bounds) -> tc.Trace:
    """The promoted node is moved onto a leader still on the timeline it left,
    and its control file lags, so the two it compared look alike."""
    node, step, onto = _last_promotion(trace)
    seq = node.last_seq + 1
    back = tc.FollowStep(node.node, seq, step.at_ms + 1, local=step.left, leader=onto - 1)
    return tc.with_node(trace, replace(node, last_seq=seq, follows=(*node.follows, back)))


def drift_wal_returns_to_an_earlier_timeline(trace: tc.Trace, bounds: tc.Bounds) -> tc.Trace:
    """The promoted node refuses a later vote from the timeline it left: a
    rewind took its source's timeline over the one it forked."""
    node, step, onto = _last_promotion(trace)
    seq = node.last_seq + 1
    vote = tc.VoteStep(
        node.node,
        seq,
        step.at_ms + 1,
        term=0,
        candidate=node.node,
        granted=False,
        candidate_wal=None,
        voter_wal=tc.WalPos(onto - 1, 0),
        voter_empty=False,
        threshold=0,
    )
    return tc.with_node(trace, replace(node, last_seq=seq, votes=(*node.votes, vote)))


DRIFTS: Final[tuple[tc.Drift[tc.Trace], ...]] = (
    tc.Drift(
        "a promotion that reuses its timeline",
        PROMOTION_ADVANCES,
        drift_promotion_reuses_its_timeline,
    ),
    tc.Drift(
        "a follow onto an earlier timeline",
        FOLLOWS_NO_EARLIER,
        drift_follow_onto_an_earlier_timeline,
    ),
    tc.Drift(
        "WAL back on an earlier timeline",
        TIMELINE_MONOTONIC,
        drift_wal_returns_to_an_earlier_timeline,
    ),
)
