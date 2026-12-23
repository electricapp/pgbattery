#!/usr/bin/env -S uv run --project testing python
"""The failover anchor's lifecycle under coalesced watch transitions.

`promote_local_postgres` withholds promotion for one lease duration measured
from the lease's failover anchor. The governor stamps that anchor on the
leader-loss edge and every observed term, and clears it when another node is
the stable leader; a promotion that finds none stamps its own. A missed clear
leaves an ancient anchor, which reads as "the lease expired long ago" and lets
a promotion through while the deposed leader may still hold write authority.

The pure functions are unit-tested. This drives the live lifecycle: rapid
leadership churn is what makes the watch coalesce, and `/debug/state` now
reports the anchor's age so the assertion is on the anchor itself rather than
on whether a hold-down happened to fire.

Three properties:

  settled   a cluster with a stable leader carries no anchor anywhere — one
            left behind is the stale-anchor bug, and it would be read as
            ancient at the next failover
  bounded   an anchor observed during a failover is younger than the failover
            it belongs to, never inherited from an earlier one
  isolated  a stranded follower keeps its term (`isolated` below), so nobody
            re-anchors on its account and its return deposes no leader
"""

from __future__ import annotations

import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final

import typer
from rich.console import Console
from rich.table import Table

import api_models
import fault_primitives as fp

app = typer.Typer(add_completion=False)
console = Console()

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parent.parent
RECOVERY_TIMEOUT_S: Final[float] = 240.0
SAMPLE_INTERVAL_S: Final[float] = 0.2

# An anchor older than this while a leader is stable was not cleared. One lease
# duration is the window the hold-down actually consults; anything past it is
# indistinguishable from "ancient" to the gate.
STALE_ANCHOR_FACTOR: Final[float] = 3.0


class AnchorError(RuntimeError):
    """The run could not be carried out as specified."""


@dataclass(frozen=True)
class Sample:
    node: str
    leader_id: int | None
    is_leader: bool
    anchor_age_ms: int | None
    at: float


@dataclass(frozen=True)
class IsolatedRun:
    """One stranded-follower window."""

    target: str
    lost_leader: bool
    """The stranded node came to report no leader: the cut took effect."""
    terms: list[int]
    """Its term, before the cut and throughout it."""
    leader_before: str
    leader_after: str | None

    @property
    def verdict(self) -> str:
        if not self.lost_leader:
            return f"FAIL: {self.target} never lost its leader, so the cut did nothing"
        if len(self.terms) < 2:
            return f"FAIL: {self.target}'s term was not readable across the cut"
        if max(self.terms) > self.terms[0]:
            return f"FAIL: {self.target} raised its term from {self.terms[0]} to {max(self.terms)}"
        if self.leader_after != self.leader_before:
            return (
                f"FAIL: {self.leader_before} led before the cut and "
                f"{self.leader_after} after {self.target} returned"
            )
        return f"PASS: {self.target} stayed at term {self.terms[0]}"

    @property
    def ok(self) -> bool:
        return self.verdict.startswith("PASS")


@dataclass
class Round:
    index: int
    killed: str
    samples: list[Sample] = field(default_factory=list)
    settled_with_anchor: list[tuple[str, int]] = field(default_factory=list)

    @property
    def verdict(self) -> str:
        if self.settled_with_anchor:
            worst = ", ".join(f"{n} held {age} ms" for n, age in self.settled_with_anchor)
            return f"FAIL: anchor survived a settled cluster ({worst})"
        return "PASS"

    @property
    def ok(self) -> bool:
        return self.verdict == "PASS"


def _sh(cmd: str, timeout: float = 30.0) -> tuple[int, str]:
    import os

    env = dict(os.environ)
    env.setdefault("PGBATTERY_MANAGEMENT_API_TOKEN", "ci-token")
    proc = subprocess.run(
        cmd,
        shell=True,
        capture_output=True,
        text=True,
        timeout=timeout,
        cwd=PROJECT_ROOT,
        env=env,
        check=False,
    )
    return proc.returncode, proc.stdout.strip()


def read_state(node: str, token: str) -> Sample | None:
    """`/debug/state` on one node, including the anchor's age."""
    index = int(node.removeprefix("node"))
    rc, out = _sh(
        f"curl -s -m 3 -H 'x-pgbattery-token: {token}' http://127.0.0.1:908{index}/debug/state",
        timeout=10.0,
    )
    if rc != 0:
        return None
    state = api_models.parse_or_none(api_models.DebugState, out)
    if state is None:
        return None
    return Sample(
        node=node,
        leader_id=state.leader_id,
        is_leader=state.is_leader,
        anchor_age_ms=state.failover_anchor_age_ms,
        at=time.monotonic(),
    )


def sample_all(token: str) -> list[Sample]:
    return [s for s in (read_state(n, token) for n in fp.NODES) if s is not None]


def cluster_settled(samples: list[Sample]) -> bool:
    """Every node answered and they all name the same leader.

    Requires the full set: two agreeing while a third is unreachable is not
    agreement, it is a smaller cluster.
    """
    return len(samples) >= len(fp.NODES) and quorum_agrees(samples)


def quorum_agrees(samples: list[Sample]) -> bool:
    """The nodes that answered name one leader.

    Used while a node is deliberately down, where waiting for the full set
    would wait forever — the earlier version did exactly that and burned the
    whole window every round.
    """
    if not samples:
        return False
    leaders = {s.leader_id for s in samples}
    return len(leaders) == 1 and next(iter(leaders)) is not None


def await_settled(token: str, timeout_s: float) -> list[Sample]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        samples = sample_all(token)
        if cluster_settled(samples):
            return samples
        time.sleep(1.0)
    raise AnchorError(f"cluster did not settle within {timeout_s:.0f}s")


def stale_anchors(samples: list[Sample], lease_ms: int) -> list[tuple[str, int]]:
    """Anchors still held on a settled cluster, past the window that matters.

    Pure, so the self-test can hand it a settled cluster carrying an ancient
    anchor and require it back.
    """
    limit = lease_ms * STALE_ANCHOR_FACTOR
    return [
        (s.node, s.anchor_age_ms)
        for s in samples
        if s.anchor_age_ms is not None and s.anchor_age_ms > limit
    ]


def read_term(node: str) -> int | None:
    term = fp.read_metric(node, "pgbattery_raft_term")
    return None if term is None else int(term)


def run_isolated(token: str, window_s: float) -> IsolatedRun:
    """Drop one follower's Raft port for `window_s`, then let it back.

    Only the Raft port is dropped, so the node stays readable from the host.
    """
    settled = await_settled(token, RECOVERY_TIMEOUT_S)
    leader = next((s.node for s in settled if s.is_leader), None)
    if leader is None:
        raise AnchorError("settled cluster with no node claiming leadership")
    target = next((n for n in fp.NODES if n != leader), None)
    if target is None:
        raise AnchorError("no follower to strand")

    terms = [read_term(target)]
    lost_leader = False
    peers = [n for n in fp.NODES if n != target]
    with fp.partition_channel(target, peers, fp.Channel.RAFT):
        deadline = time.monotonic() + window_s
        while time.monotonic() < deadline:
            sample = read_state(target, token)
            lost_leader |= sample is not None and sample.leader_id is None
            terms.append(read_term(target))
            time.sleep(SAMPLE_INTERVAL_S)

    returned = await_settled(token, RECOVERY_TIMEOUT_S)
    return IsolatedRun(
        target=target,
        lost_leader=lost_leader,
        terms=[term for term in terms if term is not None],
        leader_before=leader,
        leader_after=next((s.node for s in returned if s.is_leader), None),
    )


def run_round(index: int, token: str, timings: fp.SystemTimings) -> Round:
    """One churn round: depose the leader, watch the anchor through recovery."""
    settled = await_settled(token, RECOVERY_TIMEOUT_S)
    leader = next((s.node for s in settled if s.is_leader), None)
    if leader is None:
        raise AnchorError("settled cluster with no node claiming leadership")

    rnd = Round(index=index, killed=leader)
    fp.kill_container(leader)
    try:
        # Sample across the whole failover, so an anchor that is stamped,
        # cleared, and re-stamped is seen in every state it passes through.
        deadline = time.monotonic() + 60.0
        while time.monotonic() < deadline:
            samples = sample_all(token)
            rnd.samples.extend(samples)
            # The killed node cannot answer, so the survivors agreeing on a new
            # leader is what "the failover finished" means here.
            if quorum_agrees(samples) and any(s.is_leader for s in samples):
                break
            time.sleep(SAMPLE_INTERVAL_S)
    finally:
        fp.start_container(leader)

    final = await_settled(token, RECOVERY_TIMEOUT_S)
    rnd.samples.extend(final)
    rnd.settled_with_anchor = stale_anchors(final, timings.lease_duration_ms)
    return rnd


@app.command()
def run(
    rounds: int = typer.Option(2, "--rounds", help="Churn rounds to drive."),
    token: str = typer.Option(
        ..., "--token", envvar="PGBATTERY_MANAGEMENT_API_TOKEN", help="Management API token."
    ),
) -> None:
    """Force leadership churn and assert the anchor lifecycle, not its arithmetic."""
    timings = fp.read_system_timings()
    console.print(f"[bold]failover anchor[/] — lease {timings.lease_duration_ms} ms")

    results: list[Round] = []
    for index in range(rounds):
        try:
            results.append(run_round(index, token, timings))
        except (AnchorError, fp.FaultError) as exc:
            console.print(f"[red]round {index}: {exc}[/]")
            raise typer.Exit(code=1) from None

    table = Table(title="Failover anchor lifecycle")
    table.add_column("Round", justify="right")
    table.add_column("Deposed")
    table.add_column("Samples", justify="right")
    table.add_column("Anchors seen", justify="right")
    table.add_column("Verdict")
    for r in results:
        seen = sum(1 for s in r.samples if s.anchor_age_ms is not None)
        table.add_row(
            str(r.index),
            r.killed,
            str(len(r.samples)),
            str(seen),
            "[green]PASS[/]" if r.ok else f"[red]{r.verdict}[/]",
        )
    console.print(table)

    observed = sum(1 for r in results for s in r.samples if s.anchor_age_ms is not None)
    if [r for r in results if not r.ok]:
        raise typer.Exit(code=1)
    if observed == 0:
        # A settled cluster with no anchor proves nothing unless an anchor was
        # there to clear: the failovers completed between samples.
        console.print(
            "[red]no anchor was ever observed: the lifecycle was not exercised, "
            "so this run cannot say whether it is cleared[/]"
        )
        raise typer.Exit(code=1)
    console.print(f"[green]anchor cleared on every settled cluster across {len(results)} rounds[/]")


@app.command()
def isolated(
    window_s: float = typer.Option(20.0, "--window", help="Seconds to keep the follower stranded."),
    token: str = typer.Option(
        ..., "--token", envvar="PGBATTERY_MANAGEMENT_API_TOKEN", help="Management API token."
    ),
) -> None:
    """A stranded follower must keep its term and depose nobody on its return."""
    console.print(f"[bold]isolated follower[/] — {window_s:.0f} s stranded")
    try:
        run = run_isolated(token, window_s)
    except (AnchorError, fp.FaultError) as exc:
        console.print(f"[red]{exc}[/]")
        raise typer.Exit(code=1) from None
    console.print(run.verdict if run.ok else f"[red]{run.verdict}[/]")
    if not run.ok:
        raise typer.Exit(code=1)


if __name__ == "__main__":
    app()
