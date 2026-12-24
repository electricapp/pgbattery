#!/usr/bin/env -S uv run --project testing python
"""The failover anchor's lifecycle under coalesced watch transitions.

`promote_local_postgres` withholds promotion for one lease duration measured
from the lease's failover anchor. The governor stamps that anchor on the
leader-loss edge and every observed term, and clears it when another node is
the stable leader; a promotion that finds none stamps its own. A missed clear
leaves an ancient anchor, which reads as "the lease expired long ago" and lets
a promotion through while the deposed leader may still hold write authority.

The pure functions are unit-tested. This drives the live lifecycle: rapid
leadership churn is what makes the watch coalesce, and `/debug/state` reports
the anchor's age so the assertion is on the anchor itself rather than on
whether a hold-down happened to fire.

Three properties:

  stamped   each node that lost its leader carries an anchor no older than the
            failover it belongs to, never one inherited from an earlier one
  settled   a cluster with a stable leader carries no anchor anywhere — one
            left behind is the stale-anchor bug, and it would be read as
            ancient at the next failover
  isolated  a stranded follower keeps its term (`isolated` below), so nobody
            re-anchors on its account and its return deposes no leader
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final

import typer
from rich.console import Console

import api_models
import fault_primitives as fp
import settle
from fault_timing import hold
from waiting import T, WaitTimeout, await_until

app = typer.Typer(add_completion=False)
console = Console()

STATE_TIMEOUT_S: Final[float] = 120.0
"""Ends a hang. An anchor still there by then was never cleared."""


class AnchorError(RuntimeError):
    """The lifecycle is broken, or the run could not be carried out."""


@dataclass(frozen=True)
class Sample:
    node: str
    leader_id: int | None
    anchor_age_ms: int | None


def read_state(node: str, token: str) -> Sample | None:
    """`/debug/state` on one node, including the anchor's age."""
    result = fp.run(
        f"curl -s -m 3 -H 'x-pgbattery-token: {token}' "
        f"http://127.0.0.1:{fp.MGMT_PORTS[node]}/debug/state"
    )
    state = api_models.parse_or_none(api_models.DebugState, result.stdout) if result.ok else None
    return None if state is None else Sample(node, state.leader_id, state.failover_anchor_age_ms)


def _await(probe: Callable[[], T | None], what: str) -> T:
    try:
        return await_until(probe, budget=STATE_TIMEOUT_S, describe=what, interval=0.2)
    except WaitTimeout as exc:
        raise AnchorError(f"no {exc}") from exc


def anchor_problems(samples: list[Sample | None]) -> list[str]:
    """Why these are not every node of a settled cluster with its anchors cleared."""
    return [
        "a node does not answer" if s is None else f"{s.node} holds one of {s.anchor_age_ms} ms"
        for s in samples
        if s is None or s.anchor_age_ms is not None
    ]


def await_no_anchor(read: Callable[[], list[Sample | None]]) -> None:
    """Wait until a settled cluster has cleared every anchor."""
    problems: list[str] = []

    def cleared() -> bool | None:
        problems[:] = anchor_problems(read())
        return None if problems else True

    try:
        _await(cleared, "end to the anchors")
    except AnchorError as exc:
        raise AnchorError(f"an anchor survived a settled cluster: {'; '.join(problems)}") from exc


def inherited(samples: list[Sample], failover_ms: float) -> list[str]:
    """Nodes whose anchor is older than the failover it is meant to belong to."""
    return [s.node for s in samples if (s.anchor_age_ms or 0) > failover_ms]


def run_round(token: str) -> None:
    """Depose the leader with no quorum to replace it, so that the survivors
    stay anchored for as long as it takes to look; then let them elect."""

    def everyone() -> list[Sample | None]:
        return [read_state(node, token) for node in fp.NODES]

    leader = settle.healthy_leader()
    await_no_anchor(everyone)
    survivors = [n for n in fp.NODES if n != leader]
    cut, other = survivors

    def anchored() -> list[Sample] | None:
        samples = [read_state(node, token) for node in survivors]
        stamped = [s for s in samples if s is not None and s.anchor_age_ms is not None]
        return stamped if len(stamped) == len(survivors) else None

    began = time.monotonic()
    with fp.partition_channel(cut, [leader, other], fp.Channel.RAFT):
        fp.kill_container(leader)
        stamped = _await(anchored, f"anchor on each of {survivors}")
        if old := inherited(stamped, (time.monotonic() - began) * 1_000):
            raise AnchorError(f"{old} hold an anchor older than the loss of {leader}: {stamped}")
    heir = _await(lambda: fp.find_lease_holder(survivors), f"leader but {leader}")
    fp.start_container(leader)
    settle.healthy_leader()
    await_no_anchor(everyone)
    console.print(f"[green]{leader} -> {heir}[/]: both survivors anchored, then every anchor gone")


def isolation_problem(terms: tuple[int | None, int | None], leaders: tuple[str, str]) -> str | None:
    """What a stranded follower did wrong, given its term and the cluster's
    leader before and after."""
    term, term_after = terms
    leader, leader_after = leaders
    if term is None or term_after is None:
        return "its term was not readable across the cut"
    if term_after > term:
        return f"it raised its term from {term} to {term_after}"
    if leader_after != leader:
        return f"{leader} led before the cut and {leader_after} after it returned"
    return None


def read_term(node: str) -> int | None:
    term = fp.read_metric(node, "pgbattery_raft_term")
    return None if term is None else int(term)


def run_isolated(token: str) -> None:
    """Drop one follower's Raft port past several of its election timeouts,
    then let it back.

    Only the Raft port is dropped, so the node stays readable from the host.
    """
    leader = settle.healthy_leader()
    target = next(n for n in fp.NODES if n != leader)
    term = read_term(target)

    def leaderless() -> bool | None:
        sample = read_state(target, token)
        return True if sample is not None and sample.leader_id is None else None

    with fp.partition_channel(target, [n for n in fp.NODES if n != target], fp.Channel.RAFT):
        _await(leaderless, f"end to {target}'s leader")
        hold("4 x election_max")
        term_after = read_term(target)
    if problem := isolation_problem((term, term_after), (leader, settle.healthy_leader())):
        raise AnchorError(f"{target} was stranded: {problem}")
    console.print(f"[green]{target} stayed at term {term}[/], and {leader} led on")


def _checked(run_it: Callable[[], None]) -> None:
    try:
        run_it()
    except (AnchorError, fp.FaultError) as exc:
        console.print(f"[red]FAIL: {exc}[/]")
        raise typer.Exit(code=1) from None


TOKEN: Final[str] = typer.Option(
    ..., "--token", envvar="PGBATTERY_MANAGEMENT_API_TOKEN", help="Management API token."
)


@app.command()
def run(
    rounds: int = typer.Option(2, "--rounds", help="Churn rounds to drive."),
    token: str = TOKEN,
) -> None:
    """Force leadership churn and assert the anchor lifecycle, not its arithmetic."""
    for _ in range(rounds):
        _checked(lambda: run_round(token))


@app.command()
def isolated(token: str = TOKEN) -> None:
    """A stranded follower must keep its term and depose nobody on its return."""
    _checked(lambda: run_isolated(token))


if __name__ == "__main__":
    app()
