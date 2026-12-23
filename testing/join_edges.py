#!/usr/bin/env -S uv run --project testing python
"""Join / rejoin edges outside the happy path.

- ``deposed-mid-copy`` — clone source killed mid-`pg_basebackup`; the join finishes from the next.
- ``clone-interrupted`` — the joining node killed mid-`pg_basebackup`; it clones again,
  and no phantom member stays behind.
- ``orphan-slot`` — unused slot dropped and WAL released within a bound of the reconciler interval.
- ``bootstrap-wiped`` — wiped bootstrap node returns on the cluster lineage;
  peers must not wipe Raft on its interim answers.
- ``voter-emptied`` — a voter that lost its state counts again only once it holds the
  Raft log: the cluster then survives losing another.
- ``stale-lock`` — a dead postmaster's socket lock names a live thread; PostgreSQL starts.

Across the run: no membership entry applies before the node's committed node
info, and every node joined with ``--voter`` ends a voter (committed intent).
"""

from __future__ import annotations

import os
import shlex
import subprocess
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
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
INTERNAL_PG_PORT: Final[int] = fp.PG_INTERNAL_PORT
RECOVERY_TIMEOUT_S: Final[float] = 300.0

COPY_BEGINS_S: Final[float] = 120.0
REJOIN_TIMEOUT_S: Final[float] = 180.0

RAFT_DIR: Final[str] = f"{fp.PG_STATE_DIR}/raft"
PGDATA_DIR: Final[str] = fp.PG_DATA_DIR

ORPHAN_NODE_ID: Final[int] = 99
"""A node id no cluster in this repo hands out, so its slot is orphaned the
moment it exists."""

FOREIGN_SLOT: Final[str] = "operator_keepme"
"""A slot pgbattery did not mint. Dropping one would destroy an operator's WAL
reservation, so the sweep must leave it exactly where it is."""

# The reconciler ensures slots every REPLICATION_SLOT_ENSURE_INTERVAL_SECS.
# Three intervals is generous for one drop and leaves no room to call an
# unbounded slot "just slow".
SLOT_INTERVALS_ALLOWED: Final[int] = 3


class Case(StrEnum):
    DEPOSED_MID_COPY = "deposed-mid-copy"
    CLONE_INTERRUPTED = "clone-interrupted"
    ORPHAN_SLOT = "orphan-slot"
    BOOTSTRAP_WIPED = "bootstrap-wiped"
    VOTER_EMPTIED = "voter-emptied"
    STALE_LOCK = "stale-lock"


class EdgeError(RuntimeError):
    """The run could not be carried out as specified."""


@dataclass
class Result:
    case: Case
    detail: str
    ok: bool


def _sh(cmd: str, timeout: float = 60.0) -> tuple[int, str]:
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


def _psql(node: str, sql: str, timeout: float = 30.0) -> tuple[int, str]:
    return _sh(
        f"docker compose exec -T {node} psql -U postgres -h 127.0.0.1 "
        f'-p {INTERNAL_PG_PORT} -d postgres -At -c "{sql}"',
        timeout=timeout,
    )


def _pg_answers(node: str) -> bool:
    rc, out = _psql(node, "SELECT 1", timeout=20.0)
    return rc == 0 and out.strip() == "1"


def await_healthy(timeout_s: float) -> str:
    """The leader, once every node serves, votes and holds the Raft log: an
    edge takes one node away, and the other two must be able to commit."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        leader = fp.find_raft_leader()
        if (
            leader is not None
            and learners() == []
            and all(_pg_answers(n) for n in fp.NODES)
            and hollow({n: fp.read_metric(n, COMMIT_INDEX_METRIC) for n in fp.NODES}, leader) == []
        ):
            return leader
        time.sleep(2.0)
    raise EdgeError(f"cluster did not become healthy within {timeout_s:.0f}s")


COMMIT_INDEX_METRIC: Final[str] = "pgbattery_raft_commit_index"


def hollow(commit_index: dict[str, float | None], leader: str) -> list[str]:
    """Nodes whose Raft log is behind the leader's. A voter can serve
    PostgreSQL and be listed as a voter with no log at all."""
    held = commit_index[leader]
    if held is None:
        return [leader]
    return [n for n, index in commit_index.items() if index is None or index < held]


def slot_names(node: str) -> list[str]:
    rc, out = _psql(node, "SELECT slot_name FROM pg_replication_slots ORDER BY slot_name")
    if rc != 0:
        return []
    return [line.strip() for line in out.splitlines() if line.strip()]


HOLD_MID_COPY: Final[str] = """
import os, signal, sys, time
incoming, gives_up = sys.argv[1], time.monotonic() + float(sys.argv[2])
def tell(what):
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            if open("/proc/" + pid + "/comm").read() == "pg_basebackup\\n":
                os.kill(int(pid), what)
        except OSError:
            pass
while time.monotonic() < gives_up:
    tell(signal.SIGSTOP)
    if os.path.isdir(incoming) and os.listdir(incoming):
        if not os.path.exists(incoming + "/global/pg_control"):
            sys.exit(0)
        break
    tell(signal.SIGCONT)
    time.sleep(0.001)
tell(signal.SIGCONT)
sys.exit("missed the copy")
"""
"""Freezes `pg_basebackup` once it has written something and before it has
written `pg_control`, its last file. One process, because starting a program
between two looks can take longer than the copy. A miss lets the copy go on, or
the node would stay out of the cluster and fail every case after this one."""


def start_and_hold_mid_copy(node: str) -> None:
    """Start wiped `node` and freeze its clone with part of a database written."""
    fp.start_container(node)
    held = fp.exec_in(
        node,
        f"python3 -c {shlex.quote(HOLD_MID_COPY)} {PGDATA_DIR}/.pgbattery-incoming "
        f"{COPY_BEGINS_S:.0f}",
        timeout_s=COPY_BEGINS_S + 30.0,
    )
    if not held.ok:
        raise EdgeError(f"{node} was not caught half way through a clone: {held.output}")


def await_serving(case: Case, target: str) -> Result:
    deadline = time.monotonic() + REJOIN_TIMEOUT_S
    while time.monotonic() < deadline:
        if _pg_answers(target):
            return Result(case, f"{target} cloned again and serves", ok=True)
        time.sleep(2.0)
    return Result(case, f"{target} never served after its clone was cut short", ok=False)


def member_ids(node: str) -> set[int]:
    """The members as `node` lists them. Ask one that kept its Raft state: a
    wiped node lists nobody until the leader has sent it the log."""
    members = _members(node)
    if members is None or not members.members:
        raise EdgeError(f"{node} does not list the cluster's members")
    return members.node_ids


def _members(node: str) -> api_models.Members | None:
    port = fp.MGMT_PORTS[node]
    rc, out = _sh(f"curl -s -m 5 http://127.0.0.1:{port}/api/v1/cluster/members", timeout=15.0)
    return None if rc != 0 else api_models.parse_or_none(api_models.Members, out)


def learners() -> list[int] | None:
    """Members that do not vote yet; `None` when the membership is unreadable
    or a node is missing from it."""
    members = _members("node1")
    if members is None or len(members.members) < len(fp.NODES):
        return None
    return sorted(m.node_id for m in members.members if m.role != "voter")


ORPHAN_MEMBER_MARKER: Final[str] = "not found in ClusterState"
"""Logged when a membership entry applies for a node with no committed node
info. The leader commits a joiner's addresses before its membership entry, so
any line is a broken join, never the normal order."""

VOTER_INTENT_TIMEOUT_S: Final[float] = 120.0


def run_wide_failures(since: str) -> list[str]:
    """Invariants every edge must leave behind: no member applied before its
    node info, and every node joined with `--voter` back to a voter."""
    failures: list[str] = []
    rc, out = _sh(f"docker compose logs --no-color --since {since}", timeout=60.0)
    if rc != 0:
        failures.append("compose logs unreadable; the orphan-member check cannot run")
    orphans = [line.strip() for line in out.splitlines() if ORPHAN_MEMBER_MARKER in line]
    if orphans:
        failures.append(
            f"{len(orphans)} member(s) applied before their node info: {orphans[0][:200]}"
        )
    deadline = time.monotonic() + VOTER_INTENT_TIMEOUT_S
    while (waiting := learners()) != [] and time.monotonic() < deadline:
        time.sleep(2.0)
    if waiting != []:
        failures.append(f"nodes joined with --voter still learners after the edges: {waiting}")
    return failures


def run_orphan_slot(timings: fp.SystemTimings) -> Result:
    """A slot nobody consumes must be dropped, and its WAL released.

    Two slots, because the reconciler has to tell them apart: one named the way
    this cluster mints them for a node that is not in membership, and one an
    operator could have created. The first must go; the second must not.
    """
    orphan = f"{fp.replication_slot_prefix()}{ORPHAN_NODE_ID}"
    leader = await_healthy(RECOVERY_TIMEOUT_S)
    for slot in (orphan, FOREIGN_SLOT):
        rc, out = _psql(
            leader,
            f"SELECT pg_create_physical_replication_slot('{slot}', true)",
            timeout=30.0,
        )
        if rc != 0:
            return Result(Case.ORPHAN_SLOT, f"could not create {slot}: {out}", ok=False)
    present = slot_names(leader)
    if orphan not in present or FOREIGN_SLOT not in present:
        return Result(Case.ORPHAN_SLOT, f"slots were never created: {present}", ok=False)

    budget = SLOT_INTERVALS_ALLOWED * timings.slot_ensure_interval_ms / 1_000
    deadline = time.monotonic() + budget
    dropped_after: float | None = None
    while time.monotonic() < deadline:
        if orphan not in slot_names(fp.find_raft_leader() or leader):
            dropped_after = budget - (deadline - time.monotonic())
            break
        time.sleep(2.0)

    survivors = slot_names(fp.find_raft_leader() or leader)
    # Leave nothing pinned behind, whatever the verdict.
    for slot in (orphan, FOREIGN_SLOT):
        if slot in survivors:
            _psql(leader, f"SELECT pg_drop_replication_slot('{slot}')", timeout=30.0)

    if dropped_after is None:
        return Result(
            Case.ORPHAN_SLOT,
            f"{orphan} still present after {budget:.0f}s — WAL pinning is unbounded",
            ok=False,
        )
    if FOREIGN_SLOT not in survivors:
        return Result(
            Case.ORPHAN_SLOT,
            f"{FOREIGN_SLOT} was dropped — the sweep destroyed a slot it does not own",
            ok=False,
        )
    return Result(
        Case.ORPHAN_SLOT,
        f"{orphan} dropped after {dropped_after:.0f}s (budget {budget:.0f}s), "
        f"{FOREIGN_SLOT} left alone",
        ok=True,
    )


def wipe_target(leader: str) -> str:
    """A node that can be wiped and expected back.

    Never the leader (the case deposes it) and never the bootstrap node, which
    answers an empty data directory with `initdb` rather than a join.
    """
    target = next((n for n in fp.JOINING_NODES if n != leader), None)
    if target is None:
        raise EdgeError(
            f"no joining node to wipe: leader {leader}, joining {list(fp.JOINING_NODES)}"
        )
    return target


def run_deposed_mid_copy() -> Result:
    """Depose the clone source while a joining node is copying from it."""
    leader = await_healthy(RECOVERY_TIMEOUT_S)
    target = wipe_target(leader)

    fp.wipe_node_state(target, [RAFT_DIR, PGDATA_DIR])
    start_and_hold_mid_copy(target)
    fp.kill_container(leader)
    # The joining node does not vote yet, so the cluster has a leader to clone
    # only once this one is back.
    fp.start_container(leader)
    _sh(f"docker compose exec -T {target} pkill -CONT pg_basebackup")
    return await_serving(Case.DEPOSED_MID_COPY, target)


def run_clone_interrupted() -> Result:
    """Kill the joining node half way through its clone, as a power cut would.
    What is left must neither be served nor stand in the way of the next clone."""
    leader = await_healthy(RECOVERY_TIMEOUT_S)
    target = wipe_target(leader)
    before = member_ids(leader)

    fp.wipe_node_state(target, [RAFT_DIR, PGDATA_DIR])
    start_and_hold_mid_copy(target)
    fp.kill_container(target)
    fp.start_container(target)
    served = await_serving(Case.CLONE_INTERRUPTED, target)
    if gained := member_ids(leader) - before:
        return Result(
            Case.CLONE_INTERRUPTED,
            f"membership gained {sorted(gained)} that was never there before",
            ok=False,
        )
    return served


def node_lineage(node: str) -> int | None:
    """The PostgreSQL lineage a node reports for its own data directory."""
    port = fp.MGMT_PORTS[node]
    rc, out = _sh(f"curl -s -m 5 http://127.0.0.1:{port}/api/v1/cluster/identity", timeout=15.0)
    if rc != 0:
        return None
    identity = api_models.parse_or_none(api_models.ClusterIdentity, out)
    return None if identity is None else identity.cluster_lineage


def run_bootstrap_wiped() -> Result:
    """Wipe the bootstrap node and require the cluster to absorb it.

    The bootstrap node answers an empty state directory with `initdb`, so it
    comes back holding a lineage this cluster never wrote to, under an id the
    cluster still lists, on the address its peers join through. Two things must
    hold afterwards: it ends up on the cluster's lineage rather than its own,
    and no peer discarded its own Raft state on the strength of a membership
    answer from a cluster of one.
    """
    leader = await_healthy(RECOVERY_TIMEOUT_S)
    target = next((n for n in fp.NODES if n not in fp.JOINING_NODES), None)
    if target is None:
        return Result(Case.BOOTSTRAP_WIPED, "no node starts with --bootstrap", ok=False)
    survivor = leader if leader != target else _other(target)
    before = member_ids(survivor)
    lineage_before = node_lineage(survivor)
    if lineage_before is None:
        return Result(Case.BOOTSTRAP_WIPED, "the cluster reports no lineage to compare", ok=False)

    fp.wipe_node_state(target, [RAFT_DIR, PGDATA_DIR])
    fp.start_container(target)

    deadline = time.monotonic() + RECOVERY_TIMEOUT_S
    while time.monotonic() < deadline:
        if node_lineage(target) == lineage_before and _pg_answers(target):
            break
        time.sleep(2.0)
    else:
        return Result(
            Case.BOOTSTRAP_WIPED,
            f"{target} never returned to the cluster's lineage {lineage_before} "
            f"(it reports {node_lineage(target)})",
            ok=False,
        )

    after = member_ids(survivor)
    if after != before:
        return Result(
            Case.BOOTSTRAP_WIPED,
            f"membership changed across the wipe: {sorted(before)} -> {sorted(after)}",
            ok=False,
        )
    survivors = [n for n in fp.NODES if n != target]
    kept_state = [n for n in survivors if _pg_answers(n)]
    if len(kept_state) != len(survivors):
        return Result(
            Case.BOOTSTRAP_WIPED,
            f"only {kept_state} of {survivors} still serve; a peer was taken down with it",
            ok=False,
        )
    return Result(
        Case.BOOTSTRAP_WIPED,
        f"{target} re-provisioned onto lineage {lineage_before}, membership and peers intact",
        ok=True,
    )


HANDOVER_TIMEOUT_S: Final[float] = 45.0


def run_voter_emptied(token: str) -> Result:
    """Empty a voter, let it return, then lose another voter.

    What is left is the leader and the node that was emptied. They commit only
    if both hold the log, which a hand-over to that node proves: it has to win
    the vote and commit an entry of its own.
    """
    leader = await_healthy(RECOVERY_TIMEOUT_S)
    target = wipe_target(leader)
    fp.wipe_node_state(target, [RAFT_DIR, PGDATA_DIR])
    fp.start_container(target)
    leader = await_healthy(RECOVERY_TIMEOUT_S)
    if leader == target:
        raise EdgeError(f"{target} already leads, so handing over to it proves nothing")

    lost = next(n for n in fp.NODES if n not in (leader, target))
    fp.kill_container(lost)
    try:
        url = (
            f"http://127.0.0.1:{fp.MGMT_PORTS[leader]}"
            f"/api/v1/cluster/transfer-leadership/{fp.NODE_IDS[target]}"
        )
        deadline = time.monotonic() + HANDOVER_TIMEOUT_S
        answer = ""
        while time.monotonic() < deadline:
            _, answer = _sh(f"curl -s -m 30 -X POST -H 'x-pgbattery-token: {token}' {url}")
            if fp.find_raft_leader_by_metric([target]) == target:
                return Result(
                    Case.VOTER_EMPTIED,
                    f"{target} took over with {lost} gone, so it holds the log again",
                    ok=True,
                )
            time.sleep(2.0)
        return Result(
            Case.VOTER_EMPTIED,
            f"with {lost} gone, {leader} and {target} could not commit a hand-over: {answer[:200]}",
            ok=False,
        )
    finally:
        fp.start_container(lost)


SOCKET_LOCK: Final[str] = f"/var/run/postgresql/.s.PGSQL.{fp.PG_INTERNAL_PORT}.lock"
STALE_LOCK_TIMEOUT_S: Final[float] = 60.0


PLANT_LIVE_LOCK: Final[str] = f"""
set -e
pid=$(pgrep -x pgbattery | head -1)
thread=$(ls /proc/$pid/task | sort -n | sed -n 2p)
kill -STOP $pid
trap 'kill -CONT $pid' EXIT
kill -KILL $(head -1 {PGDATA_DIR}/postmaster.pid)
printf '%s\\n%s\\n' $thread {PGDATA_DIR} > {SOCKET_LOCK}
echo $thread
"""
"""Kill the postmaster and leave its socket lock naming one of `pgbattery`'s
threads. `pgbattery` is paused meanwhile, so it meets the lock already there."""


def run_stale_lock() -> Result:
    """Start PostgreSQL past a socket lock that names a `pgbattery` thread.

    A killed postmaster leaves its lock, and a restarted container hands its
    pid out again. PostgreSQL then takes the thread for a live postmaster. By
    chance that needs hundreds of restarts.
    """
    target = wipe_target(await_healthy(RECOVERY_TIMEOUT_S))
    in_node = f"docker compose exec -T {target} sh -c "
    rc, named = _sh(in_node + shlex.quote(PLANT_LIVE_LOCK))
    if rc != 0 or not named.isdigit():
        raise EdgeError(f"could not plant the lock on {target}: {named}")

    deadline = time.monotonic() + STALE_LOCK_TIMEOUT_S
    while time.monotonic() < deadline:
        if _pg_answers(target):
            live, _ = _sh(in_node + f"'test -d /proc/$(pgrep -x pgbattery | head -1)/task/{named}'")
            if live != 0:
                raise EdgeError(f"no pgbattery thread {named} on {target}: the lock was not live")
            return Result(Case.STALE_LOCK, f"{target} serves past a lock naming {named}", ok=True)
        time.sleep(1.0)
    return Result(
        Case.STALE_LOCK,
        f"{target} did not serve within {STALE_LOCK_TIMEOUT_S:.0f}s of a lock naming {named}",
        ok=False,
    )


def _other(node: str) -> str:
    return next(n for n in fp.NODES if n != node)


@app.command()
def run(
    case: str = typer.Option("all", "--case", help=f"{[c.value for c in Case]}, or 'all'."),
    token: str = typer.Option("local-ci-token", "--token", help="Management API token."),
) -> None:
    """Drive the join and rejoin edges."""
    timings = fp.read_system_timings()
    since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    selected = list(Case) if case == "all" else [Case(case)]
    results: list[Result] = []
    for chosen in selected:
        console.print(f"[dim]{chosen}[/]")
        try:
            if chosen is Case.ORPHAN_SLOT:
                results.append(run_orphan_slot(timings))
            elif chosen is Case.DEPOSED_MID_COPY:
                results.append(run_deposed_mid_copy())
            elif chosen is Case.BOOTSTRAP_WIPED:
                results.append(run_bootstrap_wiped())
            elif chosen is Case.VOTER_EMPTIED:
                results.append(run_voter_emptied(token))
            elif chosen is Case.STALE_LOCK:
                results.append(run_stale_lock())
            else:
                results.append(run_clone_interrupted())
        except (EdgeError, fp.FaultError) as exc:
            results.append(Result(chosen, f"could not be driven: {exc}", ok=False))
        try:
            await_healthy(RECOVERY_TIMEOUT_S)
        except EdgeError as exc:
            results.append(Result(chosen, f"left the cluster broken: {exc}", ok=False))

    table = Table(title="Join and rejoin edges")
    table.add_column("Case", style="bold")
    table.add_column("Result")
    table.add_column("Detail")
    for r in results:
        table.add_row(r.case.value, "[green]PASS[/]" if r.ok else "[red]FAIL[/]", r.detail)
    console.print(table)

    wide = run_wide_failures(since)
    for failure in wide:
        console.print(f"[red]FAIL[/] run-wide: {failure}")
    if wide or not all(r.ok for r in results):
        raise typer.Exit(code=1)


if __name__ == "__main__":
    app()
