#!/usr/bin/env -S uv run --project testing python
"""`pgbattery status` names a fault, the node and the part, from any other node.

Each fault hits one standby and leaves the cluster taking writes, so nothing
but the headline and the `Fault:` lines tells an operator that the next failure
stops them. Every fault is caused, seen to have its effect, and then has to be
named by `status` run on each node that still works; once it is undone, all
three have to call the cluster HEALTHY again.

  postgres   its server is stopped and its program moved away, so it cannot
             start again
  frozen     the container is paused: the kernel still takes connections for it
  link       the Raft port is cut between it and the leader, and the third node
             reaches both

Run with:
    ./testing/named_faults.py
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from functools import partial
from typing import Final

import typer
from rich.console import Console

import fault_primitives as fp
import settle
from topology import MGMT_CONTAINER_PORT, Node, load
from waiting import WaitTimeout, await_until

STATE_TIMEOUT_S: Final[float] = settle.DEFAULT_BUDGET_SEC
"""Ends a hang. The gauges behind a fault are a few seconds old at most, and a
node that lost its server restarts and rejoins."""

SERVER: Final[str] = "/usr/lib/postgresql/current/bin/postgres"

console = Console()
app = typer.Typer(add_completion=False, help="status names each fault.")


class UnnamedFault(RuntimeError):
    """`status` said something else."""


def status_at(node: Node) -> str:
    """What `status` prints on `node`, whatever its exit code."""
    command = f"pgbattery status --format plain --discover localhost:{MGMT_CONTAINER_PORT}"
    return fp.exec_in(node.service, command).output


def headline(status: str) -> str:
    """The word after `Cluster Status:`."""
    for line in status.splitlines():
        if line.startswith("Cluster Status:"):
            return line.removeprefix("Cluster Status:").strip()
    return ""


def healthy(status: str) -> bool:
    return headline(status) == "HEALTHY"


def names(fault: str, status: str) -> bool:
    """Whether `status` is degraded and one of its fault lines says `fault`."""
    faults = [line for line in status.splitlines() if line.startswith("Fault:")]
    return headline(status) == "DEGRADED" and any(fault in line for line in faults)


def await_status(nodes: Sequence[Node], wanted: Callable[[str], bool], what: str) -> None:
    """Wait until `status` on every one of `nodes` is as `wanted`."""
    for node in nodes:
        last = ""

        def look(node: Node = node) -> bool | None:
            nonlocal last
            last = status_at(node)
            return True if wanted(last) else None

        try:
            await_until(look, budget=STATE_TIMEOUT_S, describe=what, interval=1.0)
        except WaitTimeout as exc:
            raise UnnamedFault(f"{node.service} never said {what!r}; it says:\n{last}") from exc
        console.print(f"  {node.service}: {what}")


@contextmanager
def server_gone(node: Node) -> Iterator[None]:
    """Stop the server of `node` for as long as the block runs."""
    moved = fp.exec_in(node.service, f"mv {SERVER} {SERVER}.away && pkill -INT -o -x postgres")
    if not moved.ok:
        raise UnnamedFault(f"could not stop {node.service}'s server: {moved.output.strip()}")
    try:
        await_until(
            lambda: None if settle.pg_answers(node) else True,
            budget=STATE_TIMEOUT_S,
            describe=f"{node.service}'s server gone",
        )
        yield
    finally:

        def moved_back() -> bool | None:
            back = f"test -e {SERVER} || mv {SERVER}.away {SERVER}"
            return True if fp.exec_in(node.service, back).ok else None

        # The node may be on its way through a restart.
        await_until(moved_back, budget=STATE_TIMEOUT_S, describe="the program back")


@contextmanager
def frozen(node: Node) -> Iterator[None]:
    fp.pause_container(node.service)
    try:
        yield
    finally:
        fp.unpause_container(node.service)


@app.command()
def main() -> None:
    """Cause each fault at a standby and hold `status` to its name."""
    nodes = load().voters
    await_status(nodes, healthy, "HEALTHY")

    for case in ("postgres", "frozen", "link"):
        # Chosen anew: the fault before may have moved the leader.
        leader = next(node for node in nodes if node.service == settle.healthy_leader())
        struck = next(node for node in nodes if node is not leader)
        others = [node for node in nodes if node is not struck]
        low, high = sorted((leader.node_id, struck.node_id))
        fault: AbstractContextManager[None]
        match case:
            case "postgres":
                fault = server_gone(struck)
                says = f"PostgreSQL on node {struck.node_id} is down"
            case "frozen":
                fault = frozen(struck)
                says = f"node {struck.node_id} takes connections but does not answer"
            case _:
                fault = fp.partition_channel_both_ways(
                    leader.service, [struck.service], fp.Channel.RAFT
                )
                says = f"node {low} and node {high} do not reach each other"
        console.print(f"{case} at {struck.service}, led by {leader.service}")
        with fault:
            await_status(others, partial(names, says), says)
        await_status(nodes, healthy, "HEALTHY")


if __name__ == "__main__":
    app()
