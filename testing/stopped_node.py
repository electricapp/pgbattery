#!/usr/bin/env -S uv run --project testing python
"""A leader whose pgbattery alone is stopped lets its clients go.

The kernel keeps the sockets of a stopped process open, so whoever is connected
through it would wait until it runs again. Its guard (`src/guard.rs`) kills it
instead, with its PostgreSQL. A client in the middle of a query has to see its
connection end while nobody has resumed the process, the container has to come
back, and the cluster has to be whole again.

`leader-network-partition` and `leaderless-wedge-recovery` stop the guard too,
by the name it shares, so there the old leader itself wakes up.

Run with:
    ./testing/stopped_node.py
"""

from __future__ import annotations

import subprocess
from typing import Final

import typer
from rich.console import Console

import fault_primitives as fp
import settle
from topology import PG_CONTAINER_PORT, Node, load
from waiting import await_until

STATE_TIMEOUT_S: Final[float] = 120.0
"""Ends a hang. The guard is patient for a few seconds."""

SESSION: Final[str] = "stopped_node_client"

console = Console()
app = typer.Typer(add_completion=False, help="A stopped pgbattery lets its clients go.")


class ClientsHeld(RuntimeError):
    """The stopped node still holds a client, or never came back."""


def node_pids(processes: list[fp.ProcessInfo]) -> list[int]:
    """The node's own process, however it was started: neither its init nor its
    guard."""
    named = [(p.pid, p.args.split()) for p in processes]
    return [pid for pid, args in named if args[:1] == ["pgbattery"] and args[1:] != ["guard"]]


def client_through(beside: Node, leader: Node) -> subprocess.Popen[str]:
    """A client on `beside` with a query under way that never ends, through the
    gateway of `leader`."""
    connect = f"PGAPPNAME={SESSION} psql -h {leader.ip} -p {PG_CONTAINER_PORT} -U postgres"
    return subprocess.Popen(
        fp.compose_exec(beside.service, f"{connect} -c \"SELECT pg_sleep('infinity')\""),
        shell=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


@app.command()
def main() -> None:
    nodes = load().voters
    settle.await_settled(nodes)
    service = settle.healthy_leader()
    leader = next(node for node in nodes if node.service == service)
    beside = next(node for node in nodes if node is not leader)
    before = fp.read_container_runstate(service)
    pids = node_pids(fp.read_processes(service))
    if before is None or len(pids) != 1:
        raise ClientsHeld(f"{service}: expected one pgbattery to stop, found {pids}")

    client = client_through(beside, leader)
    try:
        asks = f"SELECT count(*) FROM pg_stat_activity WHERE application_name = '{SESSION}'"
        local = f'psql -h 127.0.0.1 -p {fp.PG_INTERNAL_PORT} -U postgres -tAc "{asks}"'
        await_until(
            lambda: True if fp.exec_in(service, local).output.strip() == "1" else None,
            budget=STATE_TIMEOUT_S,
            describe="the client's query running",
        )
        stopped = fp.exec_in(service, f"kill -STOP {pids[0]}")
        if not stopped.ok:
            raise ClientsHeld(f"could not stop {service}'s pgbattery: {stopped.output.strip()}")
        console.print(f"{service}: pgbattery {pids[0]} stopped under a client")
        try:
            said, _ = client.communicate(timeout=STATE_TIMEOUT_S)
        except subprocess.TimeoutExpired as exc:
            raise ClientsHeld(f"{service} is stopped and its client still waits") from exc
    finally:
        client.kill()
    if client.returncode == 0:
        raise ClientsHeld(f"the endless query ended by itself: {said.strip()}")
    console.print(f"  the client was let go: {said.strip().splitlines()[-1:]}")

    def came_back() -> bool | None:
        now = fp.read_container_runstate(service)
        return True if now is not None and now.started_at != before.started_at else None

    await_until(came_back, budget=STATE_TIMEOUT_S, describe=f"{service} started again")
    settle.await_settled(nodes)
    console.print("  and the cluster is whole again")


if __name__ == "__main__":
    app()
