#!/usr/bin/env -S uv run --project testing python
"""5-node topology correctness suite.

Every other test in this project runs against the 3-node compose cluster.
Three nodes is the minimum for Raft and the most common deployment, but it
cannot distinguish `>= N/2` from `> N/2`: at N=3 both give quorum 2. At N=5
they give 3 and 4, and only one of those survives two failures. That is the
arithmetic this suite exists to pin down.

Phase 1 — bootstrap, surviving two failures, losing quorum at three, and
recovering with acked writes intact.

Phase 2 — partition shapes a 3-node cluster cannot express: a 3/2 split with
the leader stranded on the minority side, a leader left with exactly one
follower (seeing *a* peer is not seeing a quorum), and a three-way split where
no group reaches 3 and nothing anywhere may write.

Each phase starts on five settled voters. A learner, or a node still down from
the phase before, would make "3 of 5" really 2: the assertions would then pass
or fail on a topology nobody chose.

Membership chaos, 2-sync/2-async replication, and Elle at five nodes are scoped
in HARDENING.md and are not here yet; the runner says so rather than implying
coverage.

Topology lives in `docker-compose.5node.yml`: its own project name, subnet, and
host ports, so it coexists with the 3-node cluster and neither one's fault
injection can reach the other. Quorum is 3.

Run with:
    ./testing/five_node_suite.py run-suite
    ./testing/five_node_suite.py down
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from itertools import combinations
from pathlib import Path
from typing import Final

import typer
from rich.console import Console
from rich.table import Table

import fault_primitives as fp
import settle
import topology
from dual_writability_prober import FIVE_NODES, ProberError, prove_single_writer
from waiting import WaitTimeout, await_until

COMPOSE_FILE: Final[str] = "docker-compose.5node.yml"
PROJECT: Final[str] = "pgbattery5"

_FIVE: Final[topology.Topology] = topology.load(topology.REPO_ROOT / COMPOSE_FILE)
"""Read from the compose file this suite starts, so the ports and addresses
cannot drift from it: a renumbered subnet would leave every peer-level fault
addressing an unused address, landing nowhere while the run reports coverage."""

NODES: Final[tuple[int, ...]] = tuple(n.node_id for n in _FIVE.voters)
NODE_IP: Final[dict[int, str]] = {n.node_id: n.ip for n in _FIVE.nodes}
QUORUM: Final[int] = 3
"""`floor(5/2) + 1`. Stated rather than computed so a wrong constant is a
visible edit rather than a silently-agreeing derivation."""

STATE_TIMEOUT_S: Final[float] = 480.0
"""Ends a hang. Five joins are promoted one after another, and a node stranded
without quorum may restart and rejoin before the cluster has settled."""

RW1_ARTIFACT: Final[Path] = Path("testing/artifacts/dual-writability-5node-rw1/result.json")

console = Console()
app = typer.Typer(add_completion=False, help="5-node topology correctness suite.")


class SuiteError(RuntimeError):
    """A precondition failed, or an assertion the suite exists to make."""


@app.callback()
def five_nodes() -> None:
    """Every command of this suite is about its own compose project."""
    os.environ.update(COMPOSE_FILE=COMPOSE_FILE, COMPOSE_PROJECT_NAME=PROJECT)


def psql(node: int, sql: str) -> fp.CommandResult:
    """Run `sql` against `node`'s internal PostgreSQL, bypassing the gateway.

    Direct rather than through the gateway because these cases ask which
    *specific* node accepts a write. A gateway would route the question away
    from the node under test.
    """
    return fp.run(
        f"docker compose exec -T node{node} psql -h 127.0.0.1 -p {fp.PG_INTERNAL_PORT} "
        f'-U postgres -v ON_ERROR_STOP=1 -qtAc "{sql}"',
        20.0,
    )


def settled_leader() -> int:
    """The leader, once all five are voters that serve."""
    return settle.await_settled(_FIVE.voters, budget=STATE_TIMEOUT_S).node_id


ACKED: Final[set[int]] = set()
"""Every row a node acknowledged, for W1."""


def writable(node: int) -> bool:
    """Whether `node` accepts a real write. The question W1 and L1 both ask."""
    inserted = psql(node, "INSERT INTO five_node_w1(note) VALUES ('probe') RETURNING id")
    if inserted.ok:
        ACKED.add(int(inserted.stdout))
    return inserted.ok


def running() -> list[int]:
    states = {n: fp.read_container_runstate(f"node{n}") for n in NODES}
    return [n for n, state in states.items() if state is not None and state.status == "running"]


def await_writers(count: int, among: Sequence[int]) -> list[int]:
    """Wait until exactly `count` of `among` accept a write.

    Asked of PostgreSQL rather than of the control plane, so a node that merely
    *believes* it leads does not count.
    """
    accepting: list[int] = []

    def found() -> list[int] | None:
        accepting[:] = [n for n in among if writable(n)]
        return accepting if len(accepting) == count else None

    try:
        return await_until(found, budget=STATE_TIMEOUT_S, describe=f"{count} writer(s)")
    except WaitTimeout as exc:
        raise SuiteError(f"no {exc} among {list(among)}: {accepting} accept writes") from exc


def phase_bootstrap() -> None:
    console.print("[bold]Phase 1a[/] bootstrap and quorum sanity")
    started = fp.run("docker compose up -d", 900.0)
    if not started.ok:
        raise SuiteError(f"compose up failed: {started.output}")
    leader = settled_leader()
    console.print(f"  leader = node{leader}, voters {list(NODES)}")
    # The names keep their rows from an earlier run on the same volumes.
    created = psql(
        leader,
        "DROP TABLE IF EXISTS five_node_w1; "
        "CREATE TABLE five_node_w1(id bigserial primary key, note text)",
    )
    if not created.ok:
        raise SuiteError(f"could not create the W1 table on the leader: {created.output}")


def phase_failures() -> None:
    """Quorum is 3 of 5, so two dead voters still leave a writable cluster, and
    a third drops it below quorum: it must go read-only rather than elect on a
    minority. At three nodes two failures *is* quorum loss.
    """
    console.print("[bold]Phase 1b[/] two simultaneous failures — must stay writable")
    leader = settled_leader()
    first, second, third, _ = [n for n in NODES if n != leader]
    for victim in (first, second):
        fp.kill_container(f"node{victim}")
    (writer,) = await_writers(1, running())
    console.print(f"  killed node{first} and node{second}; node{writer} is the one writer")

    console.print("[bold]Phase 1c[/] third failure — must lose quorum")
    fp.kill_container(f"node{third}")
    await_writers(0, running())
    console.print(f"  killed node{third}; no node accepts writes")


def phase_recovers() -> None:
    console.print("[bold]Phase 1d[/] restart — must recover with data intact")
    for n in set(NODES) - set(running()):
        fp.start_container(f"node{n}")
    leader = settled_leader()
    held = psql(leader, "SELECT id FROM five_node_w1")
    if not held.ok:
        raise SuiteError(f"could not read the rows after recovery: {held.output}")
    if lost := ACKED - set(map(int, held.stdout.split())):
        raise SuiteError(f"W1: acknowledged rows {sorted(lost)} were lost")
    console.print(f"  leader = node{leader}, all {len(ACKED)} acked rows survived")


def _iptables(node: int, peer: int, *, insert: bool) -> None:
    """Add or remove a whole-peer DROP on `node` for traffic from `peer`."""
    rule = fp.iptables_peer_drop_cmd(NODE_IP[peer], insert=insert)
    result = fp.exec_in(f"node{node}", rule if insert else f"{rule} 2>/dev/null; true")
    if insert and not result.ok:
        raise SuiteError(f"could not partition node{node} from node{peer}: {result.output}")


def cut(groups: Sequence[Sequence[int]], *, insert: bool) -> None:
    """Sever (or restore) every cross-group link, leaving intra-group links up.

    Whole-peer rather than port-granular: these shapes are about who can reach
    whom at all, so a channel-level cut would leave consensus flowing through
    the very links the shape is meant to remove.

    Installed on both endpoints of each pair. A one-sided DROP still lets the
    other direction through, and Raft only needs one direction to keep a
    follower believing in a leader it cannot answer.
    """
    for group, other in combinations(groups, 2):
        for a in group:
            for b in other:
                _iptables(a, b, insert=insert)
                _iptables(b, a, insert=insert)


@contextmanager
def partitioned(*groups: Sequence[int]) -> Iterator[None]:
    console.print(f"  groups={[list(g) for g in groups]}, {QUORUM} needed")
    try:
        cut(groups, insert=True)
        yield
    finally:
        cut(groups, insert=False)


def leader_in_a_minority() -> tuple[int, list[int], list[int]]:
    """The leader, it and one follower, and the other three."""
    leader = settled_leader()
    companion = next(n for n in NODES if n != leader)
    return leader, [leader, companion], [n for n in NODES if n not in (leader, companion)]


def phase_minority_leader() -> None:
    """Split 3/2 with the leader on the minority side.

    The majority must elect and accept writes. The leader must step down though
    it keeps a follower: seeing *a* follower is not seeing a quorum, and this is
    the shape where that is easy to get wrong. It has a live peer, an open
    replication stream, and no obvious signal that anything is missing.
    """
    console.print("[bold]Phase 2a[/] 3/2 split, leader on the minority side with one follower")
    leader, minority, majority = leader_in_a_minority()
    with partitioned(minority, majority):
        await_writers(0, minority)
        (writer,) = await_writers(1, majority)
        if stuck := [n for n in minority if writable(n)]:
            raise SuiteError(f"minority {stuck} accepted writes — L1 violated")
        console.print(f"  node{leader} stepped down, node{writer} writes for the majority")


def phase_three_way_split() -> None:
    """No group holds 3 of 5, so nothing anywhere may accept a write."""
    console.print("[bold]Phase 2b[/] three-way split — nobody may write")
    settled_leader()
    with partitioned([1, 2], [3, 4], [5]):
        await_writers(0, NODES)
        console.print("  no node accepts writes")


def phase_rw1_asymmetric() -> None:
    """RW-1: the deposed leader's lease can outlive the winner's election.

    The lease anchors at the leader's *last quorum ack*, which can be later than
    the instant the eventual winner locally observed the cluster going
    leaderless. So winning an election is not proof the old lease has expired,
    and for a bounded interval both nodes can believe they may write. The
    promotion hold-down closes the prompt case; when the deposed leader kept a
    quorum that excluded the winner, safety rests on the quorum-loss self-fence
    and on synchronous replication refusing un-acked commits.

    That window is measured in hundreds of milliseconds, so a control-plane
    sample cannot see it. The prober races real writes at every node on a 50 ms
    period, from before the partition until the winner has taken the writes, and
    asks PostgreSQL — not the control plane — which one accepted. At five nodes
    it must cover all five: probing three of them would leave two able to accept
    a write unobserved.
    """
    console.print("[bold]Phase 2c[/] RW-1 — deposed leader's lease vs. the winner")
    _, minority, majority = leader_in_a_minority()
    groups = (minority, majority)
    try:
        prove_single_writer(lambda: cut(groups, insert=True), RW1_ARTIFACT, FIVE_NODES)
    finally:
        cut(groups, insert=False)
    console.print("  at most one node accepted a write until the winner had them all")


PHASES: Final[tuple[tuple[str, Callable[[], None]], ...]] = (
    ("bootstrap: five voters, one leader", phase_bootstrap),
    ("survives 2 simultaneous failures, loses quorum at 3", phase_failures),
    ("recovers with acked writes intact", phase_recovers),
    ("3/2 split: only the majority writes", phase_minority_leader),
    ("three-way split: nobody writes", phase_three_way_split),
    ("RW-1: at most one writer across the window", phase_rw1_asymmetric),
)


@app.command()
def run_suite() -> None:
    """Run Phases 1 and 2. Exits non-zero on any failed assertion."""
    console.rule("[bold]5-NODE SUITE — Phases 1 and 2")
    table = Table(title="5-Node Suite — Phases 1 and 2")
    table.add_column("Case", style="bold")
    table.add_column("Result")
    for name, phase in PHASES:
        try:
            phase()
        except (SuiteError, ProberError, fp.FaultError) as exc:
            table.add_row(name, f"FAIL: {exc}")
            console.print(table)
            raise typer.Exit(code=1) from exc
        table.add_row(name, "PASS")
    console.print(table)
    console.print(
        "[yellow]Not implemented: membership chaos, 2-sync/2-async replication, "
        "Elle at five nodes.[/] See HARDENING.md."
    )


@app.command()
def down() -> None:
    """Tear the 5-node cluster down, volumes included."""
    removed = fp.run("docker compose down -v", 300.0)
    if not removed.ok:
        console.print(f"[red]teardown failed[/] {removed.output.strip()}")
        raise typer.Exit(code=1)
    console.print("5-node cluster removed")


if __name__ == "__main__":
    app()
