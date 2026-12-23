"""Check a recorded blue/green handoff against `tla/cutover_authority.tla`.

Two clusters, two logs. Every replica records each entry that moved the
committed cutover record, so a cluster's log is read as one sequence by entry
index, each entry timed at its first apply. The primary's reconciler records
the client-write fence going on and coming off. The clusters share the host's
clock, which is what orders one log against the other.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Final

import trace_check as tc

FOLLOWS_PROTOCOL: Final[tc.Rule] = tc.Rule(
    "cutover-follows-protocol",
    (
        "cutover_authority.Arm",
        "cutover_authority.Seal",
        "cutover_authority.ObserveDrain",
        "cutover_authority.BlueTransfer",
        "cutover_authority.ForceTransfer",
        "cutover_authority.AbortUnseal",
        "cutover_authority.AcceptAuthority",
        "cutover_authority.EpochsNeverDecrease",
    ),
    "every entry that moves the cutover record is one action of the spec, applied alike by "
    "every replica",
)
SEALS_BEHIND_FENCE: Final[tc.Rule] = tc.Rule(
    "seal-behind-fence",
    ("cutover_authority.Seal",),
    "a final LSN is committed only with the cluster's client-write fence on",
)
WRITES_AFTER_TRANSFER: Final[tc.Rule] = tc.Rule(
    "writes-only-after-transfer",
    (
        "cutover_authority.GreenWritesOnlyAfterTransfer",
        "cutover_authority.NoStaleAttestationReplay",
        "cutover_authority.FailClosedWhenBlueUnreachable",
    ),
    "a cluster accepts an epoch only after the other transferred it, and lifts its fence only "
    "while its own log gives it authority",
)
ONE_CLUSTER_WRITES: Final[tc.Rule] = tc.Rule(
    "one-cluster-writes",
    ("cutover_authority.AtMostOneWriteAuthority",),
    "no two clusters are open to client writes at once",
)

RULES: Final[tuple[tc.Rule, ...]] = (
    FOLLOWS_PROTOCOL,
    SEALS_BEHIND_FENCE,
    WRITES_AFTER_TRANSFER,
    ONE_CLUSTER_WRITES,
)


@dataclass(frozen=True)
class Handoff:
    """The traces of the clusters a cutover ran between, by cluster id."""

    clusters: Mapping[str, tc.Trace]


@dataclass(frozen=True)
class Entry:
    """One log entry that moved a cluster's cutover record."""

    index: int
    node: int
    at_ms: int
    """When the first replica applied it, which is `node`."""
    before: tc.CutoverRecord
    after: tc.CutoverRecord
    agreed: bool
    """Every replica that recorded it recorded the same step."""


def entries(trace: tc.Trace) -> list[Entry]:
    applied: defaultdict[int, list[tc.CutoverStep]] = defaultdict(list)
    for node in trace.nodes.values():
        for step in node.cutovers:
            applied[step.index].append(step)
    found = []
    for index, steps in sorted(applied.items()):
        first = min(steps, key=lambda s: s.at_ms)
        agreed = all((s.before, s.after) == (first.before, first.after) for s in steps)
        found.append(Entry(index, first.node, first.at_ms, first.before, first.after, agreed))
    return found


def fences(trace: tc.Trace) -> list[tc.ClientFenceStep]:
    steps = [f for node in trace.nodes.values() for f in node.client_fences]
    return sorted(steps, key=lambda f: f.at_ms)


def _complete(handoff: Handoff, bounds: tc.Bounds) -> bool:
    """Every replica's every event was read, so what is absent did not happen."""
    return all(
        len(trace.nodes) == bounds.voters
        and all(n.known_before(n.last_seq + 1) for n in trace.nodes.values())
        for trace in handoff.clusters.values()
    )


def spec_action(before: tc.CutoverRecord, after: tc.CutoverRecord) -> str | None:
    """The action of the spec that takes `before` to `after`, if one does.

    The binary splits `Seal` at SEALING. `Init` is the cluster committing its
    name, and with it which cluster it awaits.
    """
    match (before.phase, after.phase, after.epoch - before.epoch, after.authority):
        case ("Idle", "Idle", 0, _):
            return "Init"
        case ("Idle" | "Aborted" | "Transferred", "Armed", 0, True) if before.authority:
            return "Arm"
        case ("Armed", "Sealing", 0, False) | ("Sealing", "Sealed", 0, False):
            return "Seal"
        case ("Sealed", "Draining", 0, False):
            return "ObserveDrain"
        case ("Draining", "Transferred", 1, False):
            return "BlueTransfer"
        case ("Sealed", "Transferred", 1, False):
            return "ForceTransfer"
        case ("Armed" | "Sealing" | "Sealed" | "Draining", "Aborted", 1, True):
            return "AbortUnseal"
        case (_, "Transferred", raised, True) if raised > 0:
            return "AcceptAuthority"
        case _:
            return None


def _show(record: tc.CutoverRecord) -> str:
    holds = "holding" if record.authority else "without"
    return f"{record.phase} at epoch {record.epoch} {holds} authority"


def _check_entries(cluster: str, trace: tc.Trace, report: tc.Report) -> None:
    for entry in entries(trace):
        report.checked[FOLLOWS_PROTOCOL.name] += 1
        step = f"{cluster} entry {entry.index}: {_show(entry.before)} to {_show(entry.after)}"
        if spec_action(entry.before, entry.after) is None:
            detail = f"{step} is no action of the spec"
        elif not entry.agreed:
            detail = f"{step} on one replica, another step on another"
        else:
            continue
        report.violations.append(tc.Finding(FOLLOWS_PROTOCOL.name, entry.node, detail))


@dataclass(frozen=True)
class _Judge:
    """Adds findings, a violation only when the whole handoff was read."""

    report: tc.Report
    complete: bool

    def decide(self, rule: tc.Rule, node: int, holds: bool, detail: str) -> None:
        if holds or self.complete:
            self.report.checked[rule.name] += 1
        if not holds:
            found = self.report.violations if self.complete else self.report.unverifiable
            found.append(tc.Finding(rule.name, node, detail))


def _check_seals(cluster: str, trace: tc.Trace, judge: _Judge) -> None:
    for entry in entries(trace):
        if entry.after.phase != "Sealed":
            continue
        earlier = [f for f in fences(trace) if f.at_ms <= entry.at_ms]
        judge.decide(
            SEALS_BEHIND_FENCE,
            entry.node,
            bool(earlier) and earlier[-1].fenced,
            f"{cluster} sealed at {entry.at_ms} with its clients unfenced",
        )


def _transferred(entry: Entry, epoch: int) -> bool:
    return (entry.after.phase, entry.after.authority, entry.after.epoch) == (
        "Transferred",
        False,
        epoch,
    )


def _check_accepts(cluster: str, handoff: Handoff, judge: _Judge) -> None:
    own = entries(handoff.clusters[cluster])
    others = [e for name, t in handoff.clusters.items() if name != cluster for e in entries(t)]
    for entry in own:
        if spec_action(entry.before, entry.after) != "AcceptAuthority":
            continue
        epoch = entry.after.epoch
        judge.decide(
            WRITES_AFTER_TRANSFER,
            entry.node,
            any(_transferred(e, epoch) and e.at_ms <= entry.at_ms for e in others),
            f"{cluster} accepted epoch {epoch}, which no other cluster had transferred",
        )
    for fence in fences(handoff.clusters[cluster]):
        if fence.fenced:
            continue
        earlier = [e for e in own if e.at_ms <= fence.at_ms]
        judge.decide(
            WRITES_AFTER_TRANSFER,
            fence.node,
            bool(earlier) and earlier[-1].after.authority,
            f"{cluster} lifted its client-write fence at {fence.at_ms} without authority",
        )


@dataclass(frozen=True)
class Window:
    """A stretch in which a cluster was open to client writes."""

    cluster: str
    start_ms: int
    end_ms: int


def write_windows(cluster: str, trace: tc.Trace) -> list[Window]:
    """When `cluster` was open: from gaining authority, or its fence lifting,
    until it has both lost the authority and put the fence on."""
    log = entries(trace)
    if not log:
        return []
    authority = granted = log[0].before.authority
    start = 0 if authority else None
    changes = [(e.at_ms, e.after.authority, e.after.authority or None) for e in log]
    lifts = [(f.at_ms, None, not f.fenced) for f in fences(trace)]
    windows = []
    for at_ms, holds, grants in sorted([*changes, *lifts], key=lambda c: c[0]):
        authority = authority if holds is None else holds
        granted = granted if grants is None else grants
        if authority or granted:
            start = at_ms if start is None else start
        elif start is not None:
            windows.append(Window(cluster, start, at_ms))
            start = None
    if start is not None:
        windows.append(Window(cluster, start, tc.OPEN_END_MS))
    return windows


def _check_windows(handoff: Handoff, judge: _Judge) -> None:
    windows = [w for name, trace in handoff.clusters.items() for w in write_windows(name, trace)]
    for i, a in enumerate(windows):
        for b in windows[i + 1 :]:
            if a.cluster == b.cluster:
                continue
            judge.decide(
                ONE_CLUSTER_WRITES,
                min(handoff.clusters[a.cluster].nodes),
                a.end_ms <= b.start_ms or b.end_ms <= a.start_ms,
                f"{a.cluster} [{a.start_ms}, {a.end_ms}) and {b.cluster} "
                f"[{b.start_ms}, {b.end_ms}) were both open to client writes",
            )


def check(handoff: Handoff, bounds: tc.Bounds) -> tc.Report:
    report = tc.Report()
    judge = _Judge(report, _complete(handoff, bounds))
    for cluster, trace in handoff.clusters.items():
        _check_entries(cluster, trace, report)
        _check_seals(cluster, trace, judge)
        _check_accepts(cluster, handoff, judge)
    _check_windows(handoff, judge)
    return report


# ---------------------------------------------------------------------------
# Drifts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Forward:
    """The first completed handoff: who sealed, and who accepted."""

    donor: str
    sealed: Entry
    recipient: str
    accepted: Entry


def _forward(handoff: Handoff) -> _Forward:
    logs = {name: entries(trace) for name, trace in handoff.clusters.items()}
    seals = [(e, name) for name, log in logs.items() for e in log if e.after.phase == "Sealed"]
    accepts = [
        (e, name)
        for name, log in logs.items()
        for e in log
        if spec_action(e.before, e.after) == "AcceptAuthority"
    ]
    if not seals or not accepts:
        raise tc.DriftNotApplicable("no handoff ran from SEAL to acceptance")
    sealed, donor = min(seals, key=lambda s: s[0].at_ms)
    accepted, recipient = min(accepts, key=lambda a: a[0].at_ms)
    return _Forward(donor, sealed, recipient, accepted)


def _with_steps(
    handoff: Handoff, cluster: str, steps: Mapping[int, tc.CutoverStep | None]
) -> Handoff:
    """`cluster` with the entries at these indexes replaced, or dropped, on
    every replica; each keeps its own place and time."""
    trace = handoff.clusters[cluster]
    for node in trace.nodes.values():
        kept = []
        for step in node.cutovers:
            new = steps.get(step.index, step)
            if new is not None:
                kept.append(replace(step, before=new.before, after=new.after))
        trace = tc.with_node(trace, replace(node, cutovers=tuple(kept)))
    return Handoff({**handoff.clusters, cluster: trace})


def _step_at(handoff: Handoff, cluster: str, index: int) -> tc.CutoverStep:
    steps = (s for n in handoff.clusters[cluster].nodes.values() for s in n.cutovers)
    return next(s for s in steps if s.index == index)


def _with_fence_at(
    handoff: Handoff, cluster: str, moved: tc.ClientFenceStep, at_ms: int
) -> Handoff:
    """`cluster` with one of its fence moves landing at another time."""
    trace = handoff.clusters[cluster]
    node = trace.nodes[moved.node]
    steps = tuple(replace(f, at_ms=at_ms) if f == moved else f for f in node.client_fences)
    trace = tc.with_node(trace, replace(node, client_fences=steps))
    return Handoff({**handoff.clusters, cluster: trace})


def drift_seal_skips_sealing(handoff: Handoff, bounds: tc.Bounds) -> Handoff:
    """The donor seals straight from ARMED, authority never withdrawn first."""
    run = _forward(handoff)
    log = entries(handoff.clusters[run.donor])
    sealing = next((e for e in log if e.after.phase == "Sealing"), None)
    if sealing is None:
        raise tc.DriftNotApplicable("the donor recorded no SEALING")
    sealed = _step_at(handoff, run.donor, run.sealed.index)
    straight = replace(sealed, before=sealing.before)
    return _with_steps(handoff, run.donor, {sealing.index: None, sealed.index: straight})


def drift_fence_lands_after_the_seal(handoff: Handoff, bounds: tc.Bounds) -> Handoff:
    """The donor reads its final LSN before its clients are fenced."""
    run = _forward(handoff)
    on = [
        f for f in fences(handoff.clusters[run.donor]) if f.fenced and f.at_ms <= run.sealed.at_ms
    ]
    if not on:
        raise tc.DriftNotApplicable("the donor's fence was not recorded before its seal")
    return _with_fence_at(handoff, run.donor, on[-1], run.sealed.at_ms + 1)


def drift_accept_of_an_untransferred_epoch(handoff: Handoff, bounds: tc.Bounds) -> Handoff:
    """The recipient accepts an epoch past the one the donor transferred."""
    run = _forward(handoff)
    accepted = _step_at(handoff, run.recipient, run.accepted.index)
    ahead = accepted.after.model_copy(update={"epoch": accepted.after.epoch + 1})
    return _with_steps(handoff, run.recipient, {accepted.index: replace(accepted, after=ahead)})


def drift_recipient_lifts_on_a_timeout(handoff: Handoff, bounds: tc.Bounds) -> Handoff:
    """The recipient lifts its fence as soon as the donor has sealed, with no
    handoff in its log: the spec's `GreenSelfElect`."""
    run = _forward(handoff)
    lifts = [
        f
        for f in fences(handoff.clusters[run.recipient])
        if not f.fenced and f.at_ms >= run.accepted.at_ms
    ]
    if not lifts:
        raise tc.DriftNotApplicable("the recipient lifted no fence")
    return _with_fence_at(handoff, run.recipient, lifts[0], run.sealed.at_ms + 1)


def drift_donor_opens_again(handoff: Handoff, bounds: tc.Bounds) -> Handoff:
    """The donor's fence comes off again once the recipient has accepted."""
    run = _forward(handoff)
    trace = handoff.clusters[run.donor]
    node = trace.nodes[run.sealed.node]
    seq = node.last_seq + 1
    lift = tc.ClientFenceStep(node.node, seq, run.accepted.at_ms + 1, fenced=False)
    opened = replace(node, last_seq=seq, client_fences=(*node.client_fences, lift))
    return Handoff({**handoff.clusters, run.donor: tc.with_node(trace, opened)})


DRIFTS: Final[tuple[tc.Drift[Handoff], ...]] = (
    tc.Drift("a seal that skips SEALING", FOLLOWS_PROTOCOL, drift_seal_skips_sealing),
    tc.Drift(
        "a fence that lands after the seal", SEALS_BEHIND_FENCE, drift_fence_lands_after_the_seal
    ),
    tc.Drift(
        "an epoch nobody transferred",
        WRITES_AFTER_TRANSFER,
        drift_accept_of_an_untransferred_epoch,
    ),
    tc.Drift(
        "a recipient that lifts on a timeout",
        WRITES_AFTER_TRANSFER,
        drift_recipient_lifts_on_a_timeout,
    ),
    # The invariant follows from the other rules, so breaking it breaks one.
    tc.Drift(
        "a donor that opens again",
        ONE_CLUSTER_WRITES,
        drift_donor_opens_again,
        also=(WRITES_AFTER_TRANSFER,),
    ),
)
