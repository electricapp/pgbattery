#!/usr/bin/env -S uv run --project testing python
"""A stranded follower must keep its term and depose nobody on its return.

A node asks before it takes a new term (pre-vote). One that nobody answers
never moves it, so the leader it comes back to leads on. This drops one
follower's Raft port past several of its election timeouts, then lets it back.
Only the Raft port is dropped, so the node stays readable from the host.
"""

from __future__ import annotations

import typer
from rich.console import Console

import api_models
import fault_primitives as fp
import settle
from fault_timing import hold
from waiting import WaitTimeout, await_until

console = Console()


class StrandedError(RuntimeError):
    """The follower disturbed the cluster, or the run could not be carried out."""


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


def strand_a_follower(token: str) -> None:
    leader = settle.healthy_leader()
    target = next(n for n in fp.NODES if n != leader)
    term = read_term(target)

    def leaderless() -> bool | None:
        read = fp.run(
            f"curl -s -m 3 -H 'x-pgbattery-token: {token}' "
            f"http://127.0.0.1:{fp.MGMT_PORTS[target]}/debug/state"
        )
        state = api_models.parse_or_none(api_models.DebugState, read.stdout) if read.ok else None
        return True if state is not None and state.leader_id is None else None

    with fp.partition_channel(target, [n for n in fp.NODES if n != target], fp.Channel.RAFT):
        await_until(leaderless, budget=120.0, describe=f"end to {target}'s leader", interval=0.2)
        hold("4 x election_max")
        term_after = read_term(target)
    if problem := isolation_problem((term, term_after), (leader, settle.healthy_leader())):
        raise StrandedError(f"{target} was stranded: {problem}")
    console.print(f"[green]{target} stayed at term {term}[/], and {leader} led on")


def main(
    token: str = typer.Option(..., "--token", envvar="PGBATTERY_MANAGEMENT_API_TOKEN"),
) -> None:
    try:
        strand_a_follower(token)
    except (StrandedError, WaitTimeout, fp.FaultError) as exc:
        console.print(f"[red]FAIL: {exc}[/]")
        raise typer.Exit(code=1) from None


if __name__ == "__main__":
    typer.run(main)
