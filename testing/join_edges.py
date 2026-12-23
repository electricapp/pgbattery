#!/usr/bin/env -S uv run --project testing python
"""Join / rejoin edges outside the happy path.

- ``deposed-mid-copy`` — clone source deposed mid-`pg_basebackup`; no half-copied datadir.
- ``clone-interrupted`` — slot taken mid-clone; join retries in-process (not container restart).
- ``orphan-slot`` — unused slot dropped and WAL released within a bound of the reconciler interval.
- ``learner-crash`` — learner dies mid-join; no phantom voter.
- ``bootstrap-wiped`` — wiped bootstrap node returns on the cluster lineage;
  peers must not wipe Raft on its interim answers.
- ``voter-emptied`` — a voter that lost its state counts again only once it holds the
  Raft log: the cluster then survives losing another.
- ``stale-lock`` — a dead postmaster's socket lock names a live thread; PostgreSQL starts.

Across the run: no membership entry applies before the node's committed node
info, and every node joined with ``--voter`` ends a voter (committed intent).
"""

from __future__ import annotations

import contextlib
import os
import subprocess
import tempfile
import threading
import time
from collections.abc import Iterator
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
    LEARNER_CRASH = "learner-crash"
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


def has_pg_version(node: str) -> bool:
    rc, _ = _sh(
        f"docker compose exec -T {node} test -f {PGDATA_DIR}/PG_VERSION",
        timeout=20.0,
    )
    return rc == 0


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
    fp.start_container(target)

    # Depose the source once the join has actually begun copying — waiting for
    # PGDATA to appear is the protocol state, not a sleep.
    deadline = time.monotonic() + 90.0
    copying = False
    while time.monotonic() < deadline:
        if has_pg_version(target):
            copying = True
            break
        time.sleep(0.5)

    fp.kill_container(leader)
    try:
        if not copying:
            return Result(
                Case.DEPOSED_MID_COPY,
                "the join never began copying, so the source was deposed against nothing",
                ok=False,
            )
        # The joining node must reach a decided state: serving, or down. What it
        # must never do is run on a half-copied directory.
        settle = time.monotonic() + 180.0
        while time.monotonic() < settle:
            if _pg_answers(target):
                return Result(
                    Case.DEPOSED_MID_COPY,
                    f"{target} completed its join after the source was deposed",
                    ok=True,
                )
            state = fp.read_container_runstate(target)
            if state is not None and state.status == "exited":
                return Result(
                    Case.DEPOSED_MID_COPY,
                    f"{target} refused to run rather than serve a half-copied directory",
                    ok=True,
                )
            time.sleep(2.0)
        return Result(
            Case.DEPOSED_MID_COPY,
            f"{target} neither served nor stopped within 180s",
            ok=False,
        )
    finally:
        fp.start_container(leader)


def restart_count(node: str) -> int:
    """How many times the container runtime has restarted `node`'s process."""
    state = fp.read_container_runstate(node)
    if state is None:
        raise EdgeError(f"could not read the container state of {node}")
    return state.restart_count


@contextlib.contextmanager
def slot_kept_away(leader: str, slot: str) -> Iterator[None]:
    """Drop `slot` within milliseconds of every creation. The loop runs in the
    server: a clone is over sooner than a client can ask twice."""
    loop = (
        "DO 'BEGIN LOOP "
        "BEGIN PERFORM pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
        f"WHERE slot_name = ''{slot}'' AND active_pid IS NULL; "
        "EXCEPTION WHEN OTHERS THEN NULL; END; "
        "PERFORM pg_sleep(0.005); END LOOP; END'"
    )
    dropper = threading.Thread(target=_psql, args=(leader, loop, 2 * CLONE_FAULT_BUDGET_S))
    dropper.start()
    try:
        deadline = time.monotonic() + 30.0
        while slot in slot_names(leader):
            if time.monotonic() > deadline:
                raise EdgeError(f"{slot} is still on {leader}")
            time.sleep(0.2)
        yield
    finally:
        _psql(
            leader,
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'DO %'",
        )
        dropper.join()


def give_slot_back(leader: str, slot: str) -> bool:
    """Recreate `slot`, so the next clone attempt has one to stream through.

    By hand rather than by waiting for the reconciler: it ensures slots on a
    30s interval, longer than the join's own retry budget, and what is being
    measured here is the retry rather than the reconciler.
    """
    rc, _ = _psql(
        leader,
        f"SELECT pg_create_physical_replication_slot('{slot}') WHERE NOT EXISTS "
        f"(SELECT 1 FROM pg_replication_slots WHERE slot_name = '{slot}')",
    )
    return rc == 0


CLONE_FAILURE_MARKERS: Final[tuple[str, ...]] = (
    "pg_basebackup: error:",
    "Clone from the leader failed",
)
"""What a clone that could not finish says. `pg_basebackup`'s own message and
pgbattery's: the second only appears once the join retries rather than exits,
and the first proves the copy failed either way."""

CLONE_FAULT_BUDGET_S: Final[float] = 120.0
"""How long to wait for a clone to meet the missing slot, container restarts
included."""


def clone_failed_since(node: str, since: str) -> bool:
    """Whether `node` has failed a clone since `since` (an RFC3339 timestamp).

    Scoped to this incarnation rather than the whole log: these nodes are
    re-wiped by other cases, and an older failure would read as this one.
    """
    rc, out = _sh(f"docker compose logs --no-color --since {since} {node}", timeout=30.0)
    return rc == 0 and any(marker in out for marker in CLONE_FAILURE_MARKERS)


def run_clone_interrupted() -> Result:
    """Take the replication slot a clone needs out from under it.

    `pg_basebackup` fails, for a reason that is the leader's and not this
    node's. A join that reads that as final ends the process, which hands the
    retry to the container runtime — at the cost of a fresh `initdb` and a
    fresh filesystem mount per attempt, and a longer wait before each one. The
    node must finish its join anyway, and its container must not restart to do
    it.
    """
    leader = await_healthy(RECOVERY_TIMEOUT_S)
    target = wipe_target(leader)
    slot = f"{fp.replication_slot_prefix()}{fp.NODE_IDS[target]}"

    fp.wipe_node_state(target, [RAFT_DIR, PGDATA_DIR])
    with slot_kept_away(leader, slot):
        fp.start_container(target)
        started = fp.read_container_runstate(target)
        if started is None:
            raise EdgeError(f"could not read the container state of {target}")

        deadline = time.monotonic() + CLONE_FAULT_BUDGET_S
        while time.monotonic() < deadline and not clone_failed_since(target, started.started_at):
            time.sleep(0.3)

    if not clone_failed_since(target, started.started_at):
        return Result(
            Case.CLONE_INTERRUPTED,
            f"{target} cloned without ever meeting a missing slot, so nothing was measured",
            ok=False,
        )

    if not give_slot_back(leader, slot):
        raise EdgeError(f"could not put {slot} back on {leader}")

    settle = time.monotonic() + 180.0
    while time.monotonic() < settle:
        if _pg_answers(target):
            restarts_after = restart_count(target)
            if restarts_after != started.restart_count:
                return Result(
                    Case.CLONE_INTERRUPTED,
                    f"{target} joined, but only after its container restarted "
                    f"{restarts_after - started.restart_count} time(s): the clone was "
                    f"retried by the runtime rather than by the join",
                    ok=False,
                )
            return Result(
                Case.CLONE_INTERRUPTED,
                f"{target} joined through a failed clone without restarting",
                ok=True,
            )
        time.sleep(2.0)

    return Result(
        Case.CLONE_INTERRUPTED,
        f"{target} never served after its clone was interrupted",
        ok=False,
    )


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


def pgbattery_threads(node: str) -> list[int]:
    """Every thread id of the node's `pgbattery` process, lowest first."""
    rc, out = _sh(
        f"docker compose exec -T {node} sh -c "
        "'for p in /proc/[0-9]*; do grep -qx pgbattery $p/comm && ls $p/task; done 2>/dev/null'"
    )
    return sorted(int(t) for t in out.split() if t.isdigit()) if rc == 0 or out else []


def run_stale_lock() -> Result:
    """Restart a node whose socket lock names one of `pgbattery`'s threads.

    A killed postmaster leaves its lock, and a restarted container hands its
    pid out again. PostgreSQL then takes the thread for a live postmaster. By
    chance that needs hundreds of restarts; here the lock names a thread that
    is certain to be there.
    """
    leader = await_healthy(RECOVERY_TIMEOUT_S)
    target = wipe_target(leader)
    threads = pgbattery_threads(target)
    if len(threads) < 2:
        raise EdgeError(f"could not read pgbattery's threads on {target}: {threads}")
    # The first one started, which is the same number in every incarnation.
    named = threads[1]

    fp.kill_container(target)
    with tempfile.NamedTemporaryFile("w", suffix=".lock") as lock:
        lock.write(f"{named}\n{PGDATA_DIR}\n")
        lock.flush()
        os.chmod(lock.name, 0o644)
        rc, out = _sh(f"docker cp {lock.name} {fp.container_id(target)}:{SOCKET_LOCK}")
    fp.start_container(target)
    if rc != 0:
        raise EdgeError(f"could not plant the lock on {target}: {out}")

    deadline = time.monotonic() + STALE_LOCK_TIMEOUT_S
    while time.monotonic() < deadline:
        if _pg_answers(target):
            if named not in pgbattery_threads(target):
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


def run_learner_crash() -> Result:
    """A node that dies mid-join must not leave a phantom member behind."""
    leader = await_healthy(RECOVERY_TIMEOUT_S)
    target = wipe_target(leader)
    before = member_ids(leader)

    fp.wipe_node_state(target, [RAFT_DIR, PGDATA_DIR])
    fp.start_container(target)
    # Kill it the moment the clone starts — the join has registered by then.
    deadline = time.monotonic() + 90.0
    while time.monotonic() < deadline and not has_pg_version(target):
        time.sleep(0.2)
    fp.kill_container(target)

    after = member_ids(leader)
    fp.start_container(target)
    with contextlib.suppress(EdgeError):
        await_healthy(RECOVERY_TIMEOUT_S)
    final = member_ids(leader)

    if final - before:
        return Result(
            Case.LEARNER_CRASH,
            f"membership gained {sorted(final - before)} that was never there before",
            ok=False,
        )
    return Result(
        Case.LEARNER_CRASH,
        f"membership unchanged across the crash ({sorted(before)} -> {sorted(final)}, "
        f"mid-crash {sorted(after)})",
        ok=True,
    )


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
            elif chosen is Case.CLONE_INTERRUPTED:
                results.append(run_clone_interrupted())
            elif chosen is Case.BOOTSTRAP_WIPED:
                results.append(run_bootstrap_wiped())
            elif chosen is Case.VOTER_EMPTIED:
                results.append(run_voter_emptied(token))
            elif chosen is Case.STALE_LOCK:
                results.append(run_stale_lock())
            else:
                results.append(run_learner_crash())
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
