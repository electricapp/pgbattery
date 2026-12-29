"""Check a recorded run against `tla/lease_fencing.tla` and `tla/clearance.tla`.

The binary records the transitions the specs model (`SpecEvent`,
`src/observability/spec_trace.rs`) into each node's debug-event buffer. This
module parses those events once, at the boundary, and checks every rule in
`RULES` against them. Each rule names the spec definitions it refines, and
`lint_matrix` holds those names to the specs. `trace_timeline`, `trace_lease`
and `trace_cutover` hold the same parsed trace to the other specs.

Sequence numbers are contiguous per process, so an event the ring evicted
before it was read is a known hole, never a silent one. A rule that would need
a hole's contents reports the instance as unverifiable, never as a violation.
"""

from __future__ import annotations

import bisect
import sys
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Annotated, Final, Generic, Literal, TypeVar

from pydantic import BaseModel, Field, TypeAdapter

import api_models

SPEC_EVENT_TYPE: Final[str] = "spec"
# Both ends of a hold-down are millisecond stamps, each truncated once.
CLOCK_SLACK_MS: Final[int] = 1
# An authority span still open when the trace was last read.
OPEN_END_MS: Final[int] = sys.maxsize


# ---------------------------------------------------------------------------
# Boundary
# ---------------------------------------------------------------------------


class _WalEnd(BaseModel):
    timeline: int
    lsn: int


class _Raft(BaseModel):
    kind: Literal["raft"]
    term: int
    leader: int | None


class _Leads(BaseModel):
    kind: Literal["leads"]
    term: int


class _Open(BaseModel):
    kind: Literal["open"]


class _Writes(BaseModel):
    kind: Literal["writes"]
    writable: bool | None
    lease_valid: bool
    lease_leader: bool


class _Vote(BaseModel):
    kind: Literal["vote"]
    term: int
    candidate: int
    granted: bool


class _Settled(BaseModel):
    kind: Literal["settled"]
    term: int
    wal: _WalEnd | None
    gone: bool


class _Cleared(BaseModel):
    kind: Literal["cleared"]
    term: int
    wal: _WalEnd
    voter_sets: tuple[frozenset[int], ...]


class _Promotion(BaseModel):
    kind: Literal["promotion"]
    left: int = Field(alias="from")
    onto: int | None


class _Follow(BaseModel):
    kind: Literal["follow"]
    local: int
    leader: int


Phase = Literal["Idle", "Armed", "Sealing", "Sealed", "Draining", "Transferred", "Aborted"]


class CutoverRecord(BaseModel, frozen=True):
    """The committed cutover record: `authority` is whether the cluster holds
    client write authority."""

    epoch: int
    phase: Phase
    authority: bool


class _Cutover(BaseModel):
    kind: Literal["cutover"]
    index: int
    before: CutoverRecord
    after: CutoverRecord


class _ClientFence(BaseModel):
    kind: Literal["client_fence"]
    fenced: bool


class _Unshown(BaseModel):
    kind: Literal["unshown"]
    leader: int
    ago_ms: int


_SpecData = (
    _Raft
    | _Leads
    | _Open
    | _Writes
    | _Vote
    | _Settled
    | _Cleared
    | _Promotion
    | _Follow
    | _Cutover
    | _ClientFence
    | _Unshown
)
_SPEC_DATA: Final[TypeAdapter[_SpecData]] = TypeAdapter(
    Annotated[_SpecData, Field(discriminator="kind")]
)


class TraceParseError(RuntimeError):
    """The events read from a node do not form a trace."""


@dataclass(frozen=True)
class RaftStep:
    node: int
    seq: int
    at_ms: int
    term: int
    leader: int | None


@dataclass(frozen=True)
class LeadsStep:
    """The node saw itself lead `term`, which the hold-down of its lease runs from."""

    node: int
    seq: int
    at_ms: int
    term: int


@dataclass(frozen=True)
class OpenStep:
    node: int
    seq: int
    at_ms: int


@dataclass(frozen=True)
class WriteStep:
    node: int
    seq: int
    at_ms: int
    writable: bool | None
    lease_valid: bool
    lease_leader: bool

    @property
    def authority(self) -> bool | None:
        """`HasWriteAuthority`: a valid lease over a writable primary. `None`
        when the lease was valid and the probe could not read writability."""
        return self.writable if self.lease_valid else False


@dataclass(frozen=True, order=True)
class WalPos:
    """Where a node's WAL ends; ordered timeline first, as clearing orders it."""

    timeline: int
    lsn: int


@dataclass(frozen=True)
class VoteStep:
    node: int
    seq: int
    at_ms: int
    term: int
    candidate: int
    granted: bool


@dataclass(frozen=True)
class SettledStep:
    node: int
    seq: int
    at_ms: int
    term: int
    wal: WalPos | None
    """`None` for a node an upgrade supersedes, or that cannot say what is gone."""
    gone: bool = False

    def covered_by(self, leader: WalPos) -> bool:
        return not self.gone if self.wal is None else self.wal <= leader


@dataclass(frozen=True)
class ClearedStep:
    node: int
    seq: int
    at_ms: int
    term: int
    wal: WalPos
    voter_sets: tuple[frozenset[int], ...]


@dataclass(frozen=True)
class PromotionStep:
    node: int
    seq: int
    at_ms: int
    left: int
    """The timeline its control file named, which can lag the one it was on."""
    onto: int | None
    """The timeline its server then wrote on; `None` when that went unread."""


@dataclass(frozen=True)
class FollowStep:
    node: int
    seq: int
    at_ms: int
    local: int
    """The timeline its control file named, which can lag the one it was on."""
    leader: int


@dataclass(frozen=True)
class CutoverStep:
    node: int
    seq: int
    at_ms: int
    index: int
    before: CutoverRecord
    after: CutoverRecord


@dataclass(frozen=True)
class ClientFenceStep:
    node: int
    seq: int
    at_ms: int
    fenced: bool


@dataclass(frozen=True)
class UnshownStep:
    """A follower found its evidence of `leader`'s lease run out."""

    node: int
    seq: int
    at_ms: int
    leader: int
    ran_out_ms: int
    """When it ran out, which the governor's tick notices later."""


@dataclass(frozen=True)
class NodeTrace:
    """One process's spec events in sequence order, and the holes in them."""

    node: int
    last_seq: int
    missing: tuple[int, ...]
    raft: tuple[RaftStep, ...] = ()
    leads: tuple[LeadsStep, ...] = ()
    opens: tuple[OpenStep, ...] = ()
    writes: tuple[WriteStep, ...] = ()
    votes: tuple[VoteStep, ...] = ()
    settled: tuple[SettledStep, ...] = ()
    cleared: tuple[ClearedStep, ...] = ()
    promotions: tuple[PromotionStep, ...] = ()
    follows: tuple[FollowStep, ...] = ()
    cutovers: tuple[CutoverStep, ...] = ()
    client_fences: tuple[ClientFenceStep, ...] = ()
    unshown: tuple[UnshownStep, ...] = ()

    def gap_free(self, after: int, before: int) -> bool:
        """No event this process recorded with `after < seq < before` is missing."""
        start = bisect.bisect_right(self.missing, after)
        return start == len(self.missing) or self.missing[start] >= before

    def known_before(self, seq: int) -> bool:
        return self.gap_free(0, seq)


@dataclass(frozen=True)
class Trace:
    nodes: Mapping[int, NodeTrace]

    def all_raft(self) -> Iterable[RaftStep]:
        for trace in self.nodes.values():
            yield from trace.raft


def _pos(end: _WalEnd) -> WalPos:
    return WalPos(end.timeline, end.lsn)


def node_trace(node: int, events: Iterable[api_models.DebugEvent], current_seq: int) -> NodeTrace:
    """Parse one process's events, read through `current_seq`.

    Every event type counts toward the sequence; only `spec` events become
    steps. A sequence number never read, from 1 through `current_seq`, is a
    hole.
    """
    seen: set[int] = set()
    raft: list[RaftStep] = []
    leads: list[LeadsStep] = []
    opens: list[OpenStep] = []
    writes: list[WriteStep] = []
    votes: list[VoteStep] = []
    settled: list[SettledStep] = []
    cleared: list[ClearedStep] = []
    promotions: list[PromotionStep] = []
    follows: list[FollowStep] = []
    cutovers: list[CutoverStep] = []
    client_fences: list[ClientFenceStep] = []
    unshown: list[UnshownStep] = []
    for event in sorted(events, key=lambda e: e.seq):
        if event.node_id != node:
            raise TraceParseError(f"node {node} returned an event of node {event.node_id}")
        if event.seq in seen:
            continue
        seen.add(event.seq)
        if event.event_type != SPEC_EVENT_TYPE:
            continue
        at = (node, event.seq, event.timestamp_ms)
        match _SPEC_DATA.validate_python(event.data):
            case _Raft(term=term, leader=leader):
                raft.append(RaftStep(*at, term=term, leader=leader))
            case _Leads(term=term):
                leads.append(LeadsStep(*at, term=term))
            case _Open():
                opens.append(OpenStep(*at))
            case _Writes(writable=writable, lease_valid=valid, lease_leader=leader):
                writes.append(WriteStep(*at, writable, valid, leader))
            case _Vote(term=term, candidate=candidate, granted=granted):
                votes.append(VoteStep(*at, term=term, candidate=candidate, granted=granted))
            case _Settled(term=term, wal=wal, gone=gone):
                held = None if wal is None else _pos(wal)
                settled.append(SettledStep(*at, term=term, wal=held, gone=gone))
            case _Cleared(term=term, wal=end, voter_sets=sets):
                cleared.append(ClearedStep(*at, term=term, wal=_pos(end), voter_sets=sets))
            case _Promotion(left=left, onto=onto):
                promotions.append(PromotionStep(*at, left=left, onto=onto))
            case _Follow(local=local, leader=followed):
                follows.append(FollowStep(*at, local=local, leader=followed))
            case _Cutover(index=index, before=before, after=after):
                cutovers.append(CutoverStep(*at, index=index, before=before, after=after))
            case _ClientFence(fenced=fenced):
                client_fences.append(ClientFenceStep(*at, fenced=fenced))
            case _Unshown(leader=followed, ago_ms=ago):
                unshown.append(
                    UnshownStep(*at, leader=followed, ran_out_ms=event.timestamp_ms - ago)
                )
    if seen and max(seen) > current_seq:
        raise TraceParseError(f"node {node} returned seq {max(seen)} past current {current_seq}")
    return NodeTrace(
        node=node,
        last_seq=current_seq,
        missing=tuple(s for s in range(1, current_seq + 1) if s not in seen),
        raft=tuple(raft),
        leads=tuple(leads),
        opens=tuple(opens),
        writes=tuple(writes),
        votes=tuple(votes),
        settled=tuple(settled),
        cleared=tuple(cleared),
        promotions=tuple(promotions),
        follows=tuple(follows),
        cutovers=tuple(cutovers),
        client_fences=tuple(client_fences),
        unshown=tuple(unshown),
    )


# ---------------------------------------------------------------------------
# Rules
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Rule:
    name: str
    refs: tuple[str, ...]
    """`spec.Definition` names in `tla/`; lint resolves each one."""
    claim: str


@dataclass(frozen=True)
class Bounds:
    hold_down_ms: int
    voters: int


@dataclass(frozen=True)
class Finding:
    rule: str
    node: int
    detail: str


@dataclass
class Report:
    violations: list[Finding] = field(default_factory=list)
    unverifiable: list[Finding] = field(default_factory=list)
    checked: Counter[str] = field(default_factory=Counter)

    def violated(self, rule: Rule) -> list[Finding]:
        return [f for f in self.violations if f.rule == rule.name]


TERM_MONOTONIC: Final[Rule] = Rule(
    "term-monotonic", ("lease_fencing.Next",), "a node's term never decreases"
)
ONE_LEADER_PER_TERM: Final[Rule] = Rule(
    "one-leader-per-term",
    ("lease_fencing.OneLeaderPerTerm",),
    "at most one node believes itself leader of a term",
)
WRITABLE_IMPLIES_LEASE_LEADER: Final[Rule] = Rule(
    "writable-implies-lease-leader",
    ("lease_fencing.WritableImpliesLeaseLeader",),
    "a writable primary sits under a lease that believes it leads",
)
FENCE_LANDS: Final[Rule] = Rule(
    "fence-lands",
    ("lease_fencing.Fence", "lease_fencing.LeaseIsValid"),
    "no fence tick leaves a writable primary under an invalid lease",
)
OPEN_GATED: Final[Rule] = Rule(
    "open-gated",
    ("lease_fencing.EnablePgWrites", "lease_fencing.HoldDownSatisfied"),
    "writes open only on a believed leader that has seen itself lead for a hold-down",
)
HOLD_DOWN_FROM_WIN: Final[Rule] = Rule(
    "hold-down-from-win",
    ("lease_fencing.WinElection", "lease_fencing.Majorities"),
    "writes open no sooner than a hold-down after a quorum had granted the leader its term",
)
WRITABLE_VIA_OPEN: Final[Rule] = Rule(
    "writable-via-open",
    ("lease_fencing.EnablePgWrites",),
    "a primary becomes writable only through the write gate",
)
ONE_WRITE_AUTHORITY: Final[Rule] = Rule(
    "one-write-authority",
    ("lease_fencing.AtMostOneWriteAuthority", "lease_fencing.HasWriteAuthority"),
    "no two nodes hold write authority at once",
)
CLEARED_BY_A_MAJORITY: Final[Rule] = Rule(
    "cleared-by-a-majority",
    ("clearance.Clear", "clearance.Covers"),
    "a leader is cleared once a majority of each voter set, itself included, has settled in its "
    "term on WAL it has, or none of the set has more",
)
ONE_VOTE_PER_TERM: Final[Rule] = Rule(
    "one-vote-per-term",
    ("lease_fencing.WinElection",),
    "a voter grants at most one candidate per term, and none below its own term",
)
LEADER_HAS_QUORUM: Final[Rule] = Rule(
    "leader-has-quorum",
    ("lease_fencing.WinElection", "lease_fencing.Majorities"),
    "a leader of a term holds grants from a quorum, its own included",
)

RULES: Final[tuple[Rule, ...]] = (
    TERM_MONOTONIC,
    ONE_LEADER_PER_TERM,
    WRITABLE_IMPLIES_LEASE_LEADER,
    FENCE_LANDS,
    OPEN_GATED,
    HOLD_DOWN_FROM_WIN,
    WRITABLE_VIA_OPEN,
    ONE_WRITE_AUTHORITY,
    CLEARED_BY_A_MAJORITY,
    ONE_VOTE_PER_TERM,
    LEADER_HAS_QUORUM,
)


StepT = TypeVar("StepT", RaftStep, LeadsStep)


def _latest_before(steps: Sequence[StepT], seq: int) -> StepT | None:
    index = bisect.bisect_left([s.seq for s in steps], seq)
    return steps[index - 1] if index else None


def _grants(trace: Trace, leader: int, term: int) -> list[VoteStep]:
    """The other nodes' votes that made `leader` lead `term`, the first of each."""
    grants = {
        vote.node: vote
        for node in trace.nodes.values()
        if node.node != leader
        for vote in reversed(node.votes)
        if vote.granted and (vote.candidate, vote.term) == (leader, term)
    }
    return sorted(grants.values(), key=lambda vote: vote.at_ms)


def _check_terms(trace: Trace, report: Report) -> None:
    for node in trace.nodes.values():
        for prev, step in zip(node.raft, node.raft[1:], strict=False):
            report.checked[TERM_MONOTONIC.name] += 1
            if step.term < prev.term:
                report.violations.append(
                    Finding(
                        TERM_MONOTONIC.name,
                        node.node,
                        f"term {prev.term} then {step.term} (seq {step.seq})",
                    )
                )


def _check_leaders(trace: Trace, report: Report) -> None:
    claims: defaultdict[int, set[int]] = defaultdict(set)
    for step in trace.all_raft():
        if step.leader == step.node:
            claims[step.term].add(step.node)
    for term, nodes in sorted(claims.items()):
        report.checked[ONE_LEADER_PER_TERM.name] += 1
        if len(nodes) > 1:
            report.violations.append(
                Finding(ONE_LEADER_PER_TERM.name, min(nodes), f"term {term} led by {sorted(nodes)}")
            )


def _check_write_steps(trace: Trace, report: Report) -> None:
    for node in trace.nodes.values():
        for step in node.writes:
            if step.writable:
                report.checked[WRITABLE_IMPLIES_LEASE_LEADER.name] += 1
                if not step.lease_leader:
                    report.violations.append(
                        Finding(
                            WRITABLE_IMPLIES_LEASE_LEADER.name,
                            node.node,
                            f"writable with the lease not leading (seq {step.seq})",
                        )
                    )
            if step.lease_valid:
                continue
            report.checked[FENCE_LANDS.name] += 1
            if step.writable:
                report.violations.append(
                    Finding(
                        FENCE_LANDS.name,
                        node.node,
                        f"left writable under an invalid lease (seq {step.seq})",
                    )
                )
            elif step.writable is None:
                report.unverifiable.append(
                    Finding(FENCE_LANDS.name, node.node, f"writability unread (seq {step.seq})")
                )


def _check_opens(trace: Trace, bounds: Bounds, report: Report) -> None:
    for node in trace.nodes.values():
        for open_ in node.opens:
            raft = _latest_before(node.raft, open_.seq)
            if raft is None or raft.leader != node.node:
                if raft is None and not node.known_before(open_.seq):
                    report.unverifiable.append(
                        Finding(OPEN_GATED.name, node.node, f"no leadership seen (seq {open_.seq})")
                    )
                else:
                    report.checked[OPEN_GATED.name] += 1
                    report.violations.append(
                        Finding(
                            OPEN_GATED.name,
                            node.node,
                            f"opened believing {raft.leader if raft else None} leads "
                            f"(seq {open_.seq})",
                        )
                    )
                continue
            _check_open_stamp(node, open_, raft.term, bounds, report)
            _check_open_win(trace, open_, raft.term, bounds, report)


def _check_held(
    rule: Rule, open_: OpenStep, since_ms: int, what: str, bounds: Bounds, report: Report
) -> None:
    report.checked[rule.name] += 1
    held = open_.at_ms - since_ms
    if held < bounds.hold_down_ms - CLOCK_SLACK_MS:
        report.violations.append(
            Finding(
                rule.name,
                open_.node,
                f"opened {held} ms after {what}, inside the {bounds.hold_down_ms} ms hold-down "
                f"(seq {open_.seq})",
            )
        )


def _check_open_stamp(
    node: NodeTrace, open_: OpenStep, term: int, bounds: Bounds, report: Report
) -> None:
    leads = _latest_before(node.leads, open_.seq)
    if leads is not None and leads.term == term:
        what = f"it saw itself lead term {term}"
        _check_held(OPEN_GATED, open_, leads.at_ms, what, bounds, report)
        return
    finding = Finding(
        OPEN_GATED.name, node.node, f"nothing says when it led term {term} (seq {open_.seq})"
    )
    if node.gap_free(0 if leads is None else leads.seq, open_.seq):
        report.checked[OPEN_GATED.name] += 1
        report.violations.append(finding)
    else:
        report.unverifiable.append(finding)


def _check_open_win(
    trace: Trace, open_: OpenStep, term: int, bounds: Bounds, report: Report
) -> None:
    """From the votes, which the winner's own clock has no part in."""
    grants = _grants(trace, open_.node, term)
    need = bounds.voters // 2  # a quorum less the candidate's own vote
    if not 0 < need <= len(grants):
        report.unverifiable.append(
            Finding(
                HOLD_DOWN_FROM_WIN.name,
                open_.node,
                f"term {term}: {len(grants)} grants read, needing {need} (seq {open_.seq})",
            )
        )
        return
    what = f"a quorum granted it term {term}"
    _check_held(HOLD_DOWN_FROM_WIN, open_, grants[need - 1].at_ms, what, bounds, report)


def _check_writable_edges(trace: Trace, report: Report) -> None:
    for node in trace.nodes.values():
        # The seq at which writable last turned not writable. A closed reading
        # without a writable one before it is the primary not yet open, which
        # an open admitted just before may still be applying.
        closed_at = 0
        was_writable = False
        prev: WriteStep | None = None
        for step in node.writes:
            edge = step.writable is True and (prev is None or prev.writable is not True)
            if step.writable is True:
                was_writable = True
            elif step.writable is False and was_writable:
                closed_at = step.seq
                was_writable = False
            if edge:
                _check_edge(node, step, prev, closed_at, report)
            prev = step


def _check_edge(
    node: NodeTrace, step: WriteStep, prev: WriteStep | None, closed_at: int, report: Report
) -> None:
    if prev is None and not node.known_before(step.seq):
        report.unverifiable.append(
            Finding(WRITABLE_VIA_OPEN.name, node.node, f"state before seq {step.seq} unread")
        )
        return
    opened = any(closed_at < o.seq < step.seq for o in node.opens)
    if opened:
        report.checked[WRITABLE_VIA_OPEN.name] += 1
    elif not node.gap_free(closed_at, step.seq):
        report.unverifiable.append(
            Finding(WRITABLE_VIA_OPEN.name, node.node, f"a hole before seq {step.seq}")
        )
    else:
        report.checked[WRITABLE_VIA_OPEN.name] += 1
        report.violations.append(
            Finding(
                WRITABLE_VIA_OPEN.name,
                node.node,
                f"writable at seq {step.seq} with no open since seq {closed_at}",
            )
        )


@dataclass(frozen=True)
class Span:
    node: int
    start_ms: int
    end_ms: int
    certain: bool


def authority_spans(node: NodeTrace) -> list[Span]:
    """Maximal runs of steps holding (or possibly holding) write authority."""
    spans: list[Span] = []
    start: WriteStep | None = None
    certain = True
    prev: WriteStep | None = None
    for step in node.writes:
        holds = step.authority
        if start is not None and prev is not None and not node.gap_free(prev.seq, step.seq):
            certain = False
        if holds is False:
            if start is not None:
                spans.append(Span(node.node, start.at_ms, step.at_ms, certain))
                start = None
        else:
            if start is None:
                start = step
                certain = True
            if holds is None:
                certain = False
        prev = step
    if start is not None and prev is not None:
        tail_known = node.gap_free(prev.seq, node.last_seq + 1)
        spans.append(Span(node.node, start.at_ms, OPEN_END_MS, certain and tail_known))
    return spans


def _check_authority(trace: Trace, report: Report) -> None:
    spans = [s for n in trace.nodes.values() for s in authority_spans(n)]
    report.checked[ONE_WRITE_AUTHORITY.name] += len(spans)
    for i, a in enumerate(spans):
        for b in spans[i + 1 :]:
            if a.node == b.node or a.start_ms >= b.end_ms or b.start_ms >= a.end_ms:
                continue
            finding = Finding(
                ONE_WRITE_AUTHORITY.name,
                a.node,
                f"node {a.node} [{a.start_ms}, {a.end_ms}) and node {b.node} "
                f"[{b.start_ms}, {b.end_ms}) both held write authority",
            )
            (report.violations if a.certain and b.certain else report.unverifiable).append(finding)


def _check_votes(trace: Trace, report: Report) -> None:
    for node in trace.nodes.values():
        backed: defaultdict[int, set[int]] = defaultdict(set)
        for vote in node.votes:
            if not vote.granted:
                continue
            report.checked[ONE_VOTE_PER_TERM.name] += 1
            backed[vote.term].add(vote.candidate)
            own = _latest_before(node.raft, vote.seq)
            if own is not None and own.term > vote.term:
                report.violations.append(
                    Finding(
                        ONE_VOTE_PER_TERM.name,
                        node.node,
                        f"granted term {vote.term} while at term {own.term} (seq {vote.seq})",
                    )
                )
        for term, candidates in sorted(backed.items()):
            if len(candidates) > 1:
                report.violations.append(
                    Finding(
                        ONE_VOTE_PER_TERM.name,
                        node.node,
                        f"granted term {term} to {sorted(candidates)}",
                    )
                )


def _check_clearance(trace: Trace, report: Report) -> None:
    for leader in trace.nodes.values():
        for step in leader.cleared:
            answers = [
                settled
                for node in trace.nodes.values()
                for settled in node.settled
                if settled.term == step.term
            ]
            covered = {a.node for a in answers if a.covered_by(step.wal)} | {leader.node}
            has_no_more = covered | {a.node for a in answers if a.gone}
            finding = Finding(
                CLEARED_BY_A_MAJORITY.name,
                leader.node,
                f"cleared in term {step.term} at {step.wal} by {sorted(covered)} (seq {step.seq})",
            )
            voters = frozenset().union(*step.voter_sets)
            known = [trace.nodes[voter] for voter in voters if voter in trace.nodes]
            whole = len(known) == len(voters) and not any(node.missing for node in known)
            holds = all(
                2 * len(covered & voters) > len(voters) or voters <= has_no_more
                for voters in step.voter_sets
            )
            if holds or whole:
                report.checked[CLEARED_BY_A_MAJORITY.name] += 1
            if not holds:
                (report.violations if whole else report.unverifiable).append(finding)


def _witnessed(voter: NodeTrace, term: int) -> bool:
    """Whether `voter`'s every answer in `term`'s election was read: it was
    present before the term and nothing it recorded until it moved past the
    term is missing."""
    before = [s for s in voter.raft if s.term < term]
    if not before:
        return False
    past = next((s.seq for s in voter.raft if s.term > term), voter.last_seq + 1)
    return voter.gap_free(before[-1].seq, past)


def _check_quorums(trace: Trace, bounds: Bounds, report: Report) -> None:
    need = bounds.voters // 2  # a quorum less the candidate's own vote
    claims = sorted({(s.node, s.term) for s in trace.all_raft() if s.leader == s.node})
    for leader, term in claims:
        others = [n for n in trace.nodes.values() if n.node != leader]
        grants = {
            n.node
            for n in others
            for v in n.votes
            if v.granted and v.candidate == leader and v.term == term
        }
        if len(grants) >= need:
            report.checked[LEADER_HAS_QUORUM.name] += 1
            continue
        verifiable = len(trace.nodes) == bounds.voters and all(_witnessed(n, term) for n in others)
        finding = Finding(
            LEADER_HAS_QUORUM.name,
            leader,
            f"led term {term} with grants from {sorted(grants)}, needing {need}",
        )
        if verifiable:
            report.checked[LEADER_HAS_QUORUM.name] += 1
            report.violations.append(finding)
        else:
            report.unverifiable.append(finding)


def check(trace: Trace, bounds: Bounds) -> Report:
    report = Report()
    _check_terms(trace, report)
    _check_leaders(trace, report)
    _check_write_steps(trace, report)
    _check_opens(trace, bounds, report)
    _check_writable_edges(trace, report)
    _check_authority(trace, report)
    _check_votes(trace, report)
    _check_quorums(trace, bounds, report)
    _check_clearance(trace, report)
    return report


# ---------------------------------------------------------------------------
# Drifts: what a regression would leave in a real trace
# ---------------------------------------------------------------------------


class DriftNotApplicable(RuntimeError):
    """The trace lacks the shape this drift rewrites."""


def with_node(trace: Trace, node: NodeTrace) -> Trace:
    """`trace` with `node`'s part of it replaced."""
    return Trace({**trace.nodes, node.node: node})


def _failover_open(trace: Trace) -> tuple[NodeTrace, OpenStep, RaftStep]:
    """The last open in a term some earlier term's leader preceded, with the
    step at which its node knew that it leads."""
    found: list[tuple[NodeTrace, OpenStep, RaftStep]] = []
    for node in trace.nodes.values():
        for open_ in node.opens:
            raft = _latest_before(node.raft, open_.seq)
            if raft is None or raft.leader != node.node:
                continue
            if any(s.leader is not None and s.term < raft.term for s in trace.all_raft()):
                found.append((node, open_, raft))
    if not found:
        raise DriftNotApplicable("no open after a failover")
    return max(found, key=lambda f: f[1].at_ms)


def drift_open_inside_hold_down(trace: Trace, bounds: Bounds) -> Trace:
    """The winner opens half a hold-down after it won."""
    node, open_, won = _failover_open(trace)
    early = replace(open_, at_ms=won.at_ms + bounds.hold_down_ms // 2)
    opens = tuple(early if o == open_ else o for o in node.opens)
    return with_node(trace, replace(node, opens=opens))


def drift_hold_down_from_campaign(trace: Trace, bounds: Bounds) -> Trace:
    """The votes took half a hold-down, which ran meanwhile."""
    winner, _, won = _failover_open(trace)
    late = {(v.node, v.seq) for v in _grants(trace, winner.node, won.term)}
    if not late:
        raise DriftNotApplicable("nobody else voted for the failover's winner")
    nodes = {
        node.node: replace(
            node,
            votes=tuple(
                replace(v, at_ms=v.at_ms + bounds.hold_down_ms // 2)
                if (v.node, v.seq) in late
                else v
                for v in node.votes
            ),
        )
        for node in trace.nodes.values()
    }
    return Trace(nodes)


def drift_deposed_never_fenced(trace: Trace, bounds: Bounds) -> Trace:
    """The leader deposed before the failover open keeps its authority."""
    node, _, _ = _failover_open(trace)
    for other in trace.nodes.values():
        if other.node == node.node:
            continue
        ended = [s for s in authority_spans(other) if s.end_ms != OPEN_END_MS]
        if not ended:
            continue
        last_end = max(s.end_ms for s in ended)
        writes = tuple(
            replace(w, writable=True, lease_valid=True, lease_leader=True)
            if w.at_ms >= last_end
            else w
            for w in other.writes
        )
        return with_node(trace, replace(other, writes=writes))
    raise DriftNotApplicable("no other node gave up write authority")


def _granted(trace: Trace) -> tuple[NodeTrace, VoteStep]:
    for node in trace.nodes.values():
        for vote in node.votes:
            if vote.granted:
                return node, vote
    raise DriftNotApplicable("no vote was granted")


def drift_double_vote(trace: Trace, bounds: Bounds) -> Trace:
    """A voter also backs a second candidate in a term it already granted."""
    node, vote = _granted(trace)
    rival = next((n for n in trace.nodes if n not in (node.node, vote.candidate)), None)
    if rival is None:
        raise DriftNotApplicable("no third node to back")
    seq = node.last_seq + 1
    second = replace(vote, seq=seq, candidate=rival)
    return with_node(trace, replace(node, last_seq=seq, votes=(*node.votes, second)))


def _settled_past(trace: Trace, past: Callable[[WalPos], WalPos]) -> Trace:
    """Every node that settled under a cleared leader holds `past` its WAL."""
    cleared = [step for node in trace.nodes.values() for step in node.cleared]
    if not cleared:
        raise DriftNotApplicable("no leader was cleared")
    last = max(cleared, key=lambda step: step.at_ms)
    nodes = {
        node.node: replace(
            node,
            settled=tuple(
                replace(s, wal=past(last.wal)) if s.term == last.term else s for s in node.settled
            ),
        )
        for node in trace.nodes.values()
    }
    return Trace(nodes)


def drift_cleared_one_byte_short(trace: Trace, bounds: Bounds) -> Trace:
    """A leader is cleared without the last byte its voters hold."""
    return _settled_past(trace, lambda wal: WalPos(wal.timeline, wal.lsn + 1))


def drift_cleared_from_earlier_timeline(trace: Trace, bounds: Bounds) -> Trace:
    """A leader is cleared on an earlier timeline than its voters', whatever
    its LSN: a deposed primary back over the writes a later one acknowledged."""
    return _settled_past(trace, lambda wal: WalPos(wal.timeline + 1, 0))


def drift_two_leaders(trace: Trace, bounds: Bounds) -> Trace:
    """A second node believes itself leader of the failover's term."""
    winner, _, first = _failover_open(trace)
    other = next((n for n in trace.nodes.values() if n.node != winner.node), None)
    if other is None:
        raise DriftNotApplicable("no second node")
    seq = other.last_seq + 1
    claim = RaftStep(other.node, seq, first.at_ms, term=first.term, leader=other.node)
    return with_node(trace, replace(other, last_seq=seq, raft=(*other.raft, claim)))


def drift_term_regresses(trace: Trace, bounds: Bounds) -> Trace:
    """A node records a term below one it already recorded."""
    node = next((n for n in trace.nodes.values() if n.raft and n.raft[-1].term > 0), None)
    if node is None:
        raise DriftNotApplicable("no node recorded a term")
    last = node.raft[-1]
    seq = node.last_seq + 1
    back = RaftStep(node.node, seq, last.at_ms, term=last.term - 1, leader=None)
    return with_node(trace, replace(node, last_seq=seq, raft=(*node.raft, back)))


def _first_writable(trace: Trace) -> tuple[NodeTrace, WriteStep]:
    for node in trace.nodes.values():
        for step in node.writes:
            if step.writable:
                return node, step
    raise DriftNotApplicable("no writable primary was recorded")


def drift_writable_without_lease_leader(trace: Trace, bounds: Bounds) -> Trace:
    """A writable primary whose lease does not believe it leads."""
    node, step = _first_writable(trace)
    writes = tuple(replace(w, lease_leader=False) if w == step else w for w in node.writes)
    return with_node(trace, replace(node, writes=writes))


def drift_fence_did_not_land(trace: Trace, bounds: Bounds) -> Trace:
    """A tick that should have fenced leaves the primary writable."""
    for node in trace.nodes.values():
        for prev, step in zip(node.writes, node.writes[1:], strict=False):
            if prev.writable and not step.lease_valid and step.writable is False:
                writes = tuple(replace(w, writable=True) if w == step else w for w in node.writes)
                return with_node(trace, replace(node, writes=writes))
    raise DriftNotApplicable("no fence closed a writable primary")


def drift_leader_without_quorum(trace: Trace, bounds: Bounds) -> Trace:
    """The failover's winner leads with every grant it got withdrawn."""
    winner, _, first = _failover_open(trace)
    nodes = dict(trace.nodes)
    for node in trace.nodes.values():
        votes = tuple(
            replace(v, granted=False) if v.candidate == winner.node and v.term == first.term else v
            for v in node.votes
        )
        nodes[node.node] = replace(node, votes=votes)
    return Trace(nodes)


def drift_writes_open_outside_gate(trace: Trace, bounds: Bounds) -> Trace:
    """A primary turns writable with no open recorded: the gate was bypassed."""
    node, open_, _ = _failover_open(trace)
    opens = tuple(o for o in node.opens if o != open_)
    return with_node(trace, replace(node, opens=opens))


TraceT = TypeVar("TraceT")


@dataclass(frozen=True)
class Drift(Generic[TraceT]):
    name: str
    trips: Rule
    apply: Callable[[TraceT, Bounds], TraceT]
    also: tuple[Rule, ...] = ()
    """Rules the same shape may break too; any other is a drift that trips its
    rule for the wrong reason."""


DRIFTS: Final[tuple[Drift[Trace], ...]] = (
    # It is inside the one that the votes began, too.
    Drift(
        "open inside the hold-down",
        OPEN_GATED,
        drift_open_inside_hold_down,
        also=(HOLD_DOWN_FROM_WIN,),
    ),
    Drift("a hold-down from the campaign", HOLD_DOWN_FROM_WIN, drift_hold_down_from_campaign),
    Drift("deposed leader never fenced", ONE_WRITE_AUTHORITY, drift_deposed_never_fenced),
    Drift("a voter backs two candidates", ONE_VOTE_PER_TERM, drift_double_vote),
    Drift("cleared one byte short", CLEARED_BY_A_MAJORITY, drift_cleared_one_byte_short),
    Drift(
        "cleared from an earlier timeline",
        CLEARED_BY_A_MAJORITY,
        drift_cleared_from_earlier_timeline,
    ),
    # No quorum is left to have granted the second one.
    Drift(
        "two leaders in one term",
        ONE_LEADER_PER_TERM,
        drift_two_leaders,
        also=(LEADER_HAS_QUORUM,),
    ),
    Drift("a term goes backwards", TERM_MONOTONIC, drift_term_regresses),
    Drift(
        "writable without the lease leading",
        WRITABLE_IMPLIES_LEASE_LEADER,
        drift_writable_without_lease_leader,
    ),
    Drift("a fence that did not land", FENCE_LANDS, drift_fence_did_not_land),
    Drift("a leader without a quorum", LEADER_HAS_QUORUM, drift_leader_without_quorum),
    Drift("writes opened outside the gate", WRITABLE_VIA_OPEN, drift_writes_open_outside_gate),
)
