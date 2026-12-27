#!/usr/bin/env -S uv run --project testing python
"""RW-11: the replicated sync mode must not stay looser than the live GUC.

What a rewind may discard comes from the replicated
`ClusterState::sync_replication_active`, while the durability it is supposed to
describe is the leader's live `synchronous_standby_names`. When the flag says
async and the GUC says sync, async's RPO is allowed while sync replication is
acknowledging writes.

The disagreement is one-directional by design. `check_and_update_sync_standbys`
commits the flag from the GUC it just set rather than from PostgreSQL
confirming a standby is `sync`, because committing `active=true` only tightens
the gate. So:

  flag true, GUC empty      tighter than reality. Safe, and the deliberate
                            ordering; not a finding
  flag false, GUC non-empty looser than reality. This is RW-11
  flag None, either way     no transition observed, which allows nothing; safe

The flag trails the GUC for as long as the re-commit takes, which is no fixed
time. The defect is a flag that never follows.

Two phases, because there are two ways in:

  heal      the leader falls back to async with its standbys' replication
            severed, then gets them back. The same leader must re-commit.
  failover  the leader dies with the fallback still in force. The new leader
            arms a sync list at promotion and must re-commit from its own view
            rather than inheriting the dead leader's.
"""

from __future__ import annotations

import json
import subprocess
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Final

import typer
from rich.console import Console

import api_models
import fault_primitives as fp
import settle
import topology
from waiting import T, WaitTimeout, await_until

app = typer.Typer(add_completion=False, help="RW-11: replicated sync mode vs the live GUC.")
console = Console()

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parent.parent

SYNC_FIELD: Final[str] = "sync_replication_active"
"""The `/debug/state` key this whole suite decides on. Checked for presence
before anything is measured: `None` is a legitimate value, so a field that had
been removed would parse to the same thing and every sample would read as
'no transition observed' — a green that looked at nothing."""

TRANSITION_TIMEOUT_S: Final[float] = 180.0
"""Ends a hang. The longest transition is the fallback, which begins only once
`async_fallback_after_ms` is over."""


class Phase(StrEnum):
    HEAL = "heal"
    FAILOVER = "failover"


ALL_PHASES: Final[tuple[Phase, ...]] = tuple(Phase)
"""Both phases, which is what `--phase` runs when it is not given."""


def selected_phases(raw: str) -> tuple[Phase, ...]:
    """Parse `--phase`, refusing a name that is not a phase.

    An unrecognised name must not silently select nothing: a run that executes
    no phase reports no violation, which is the same output a clean run gives.
    """
    names = [part.strip() for part in raw.split(",") if part.strip()]
    if not names:
        return ALL_PHASES
    unknown = [n for n in names if n not in {str(p) for p in Phase}]
    if unknown:
        raise PreconditionError(
            f"unknown phase(s) {', '.join(unknown)}; known: {', '.join(str(p) for p in Phase)}"
        )
    return tuple(Phase(n) for n in names)


class SyncModeViolation(RuntimeError):
    """The committed mode allowed async's RPO while sync replication was in force."""


class PreconditionError(RuntimeError):
    """The run could not be carried out as specified."""


@dataclass(frozen=True, slots=True)
class Sample:
    """One paired reading of the two views of sync mode.

    `guc` is `None` when the node could not be asked, which is not the same as
    an empty list: an unreachable node is an absence of evidence, and counting
    it as "no sync standbys" would manufacture the very disagreement this
    looks for.
    """

    leader: str | None
    replicated: bool | None
    guc: str | None

    @property
    def disagrees(self) -> bool:
        """The flag is looser than the GUC — the RW-11 shape."""
        return self.leader is not None and self.replicated is False and bool(self.guc)

    @property
    def fallen_back(self) -> bool:
        return self.leader is not None and self.replicated is False and self.guc == ""

    @property
    def in_force(self) -> bool:
        return self.leader is not None and self.replicated is True and bool(self.guc)


def _sh(cmd: str, timeout: float = 30.0) -> tuple[int, str]:
    proc = subprocess.run(
        cmd,
        shell=True,
        capture_output=True,
        text=True,
        timeout=timeout,
        cwd=PROJECT_ROOT,
        check=False,
    )
    return proc.returncode, proc.stdout.strip()


def _debug_state(node: str, token: str) -> str | None:
    port = topology.TOPOLOGY.by_service(node).mgmt_port
    rc, out = _sh(
        f"curl -s -m 5 -H 'x-pgbattery-token: {token}' http://127.0.0.1:{port}/debug/state"
    )
    return out if rc == 0 else None


def require_sync_field(node: str, token: str) -> None:
    """Refuse to measure until `/debug/state` actually carries the field."""
    out = _debug_state(node, token)
    if out is None:
        raise PreconditionError(f"{node}: /debug/state did not answer")
    try:
        payload = json.loads(out)
    except json.JSONDecodeError as exc:
        raise PreconditionError(f"{node}: /debug/state is not JSON: {exc}") from None
    if SYNC_FIELD not in payload:
        raise PreconditionError(
            f"{node}: /debug/state has no {SYNC_FIELD!r}. Every sample would read as "
            "'no transition observed' and the run would pass having measured nothing."
        )


WRITE_TABLE: Final[str] = "rw11_sync_mode_load"


def _psql(node: str, sql: str) -> tuple[int, str]:
    return _sh(
        f"docker compose exec -T {node} psql -U postgres -h 127.0.0.1 "
        f'-p {fp.PG_INTERNAL_PORT} -d postgres -At -c "{sql}"',
        timeout=15.0,
    )


@contextmanager
def write_load(node: str) -> Iterator[None]:
    """Keep WAL flowing so the replication channel carries traffic.

    Without it there is nothing to stream, the `--dport` rule matches no packet,
    and `partition_channel` correctly refuses the window as uninjected. Writes
    are expected to block once the sync standbys are severed — that is the state
    being produced — so failures are ignored rather than raised.
    """
    stop = threading.Event()

    def loop() -> None:
        _psql(node, f"CREATE TABLE IF NOT EXISTS {WRITE_TABLE}(payload text)")
        while not stop.wait(0.05):
            try:
                _psql(
                    node,
                    f"INSERT INTO {WRITE_TABLE}(payload) "
                    "SELECT repeat('x', 4096) FROM generate_series(1, 32)",
                )
            except subprocess.TimeoutExpired:
                # A commit blocks for as long as the severed sync standbys owe
                # it an ack. That is the state this load exists to produce.
                continue

    worker = threading.Thread(target=loop, name="rw11-load", daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join(timeout=30.0)


def sample_leader(token: str) -> Sample:
    """One paired reading, taken from whichever node may write."""
    leader = fp.find_lease_holder()
    body = None if leader is None else _debug_state(leader, token)
    if leader is None or body is None:
        return Sample(leader=leader, replicated=None, guc=None)
    state = api_models.parse_or_none(api_models.DebugState, body)
    rc, guc = _psql(leader, "SHOW synchronous_standby_names")
    return Sample(
        leader=leader,
        replicated=None if state is None else state.sync_replication_active,
        guc=None if rc != 0 else guc.strip(),
    )


def _await(probe: Callable[[], T | None], what: str) -> T:
    try:
        return await_until(probe, budget=TRANSITION_TIMEOUT_S, describe=what, interval=0.5)
    except WaitTimeout as exc:
        raise PreconditionError(f"no {exc}") from exc


def await_flag_follows(sample: Callable[[], Sample]) -> Sample:
    """Wait until the sync list is back and the flag with it."""
    last = Sample(leader=None, replicated=None, guc=None)

    def followed() -> Sample | None:
        nonlocal last
        last = sample()
        return last if last.in_force else None

    try:
        return _await(followed, "sync list with the flag to match")
    except PreconditionError as exc:
        if last.disagrees:
            raise SyncModeViolation(f"the flag never followed the sync list: {last}") from exc
        raise PreconditionError(f"{exc}; last seen: {last}") from exc


def run_phase(phase: Phase, token: str) -> None:
    """Drive one way into the disagreement, and see it end."""
    leader = settle.healthy_leader()
    require_sync_field(leader, token)
    standbys = [n for n in fp.NODES if n != leader]
    console.print(f"[bold]{phase}[/]: leader {leader}, standbys {', '.join(standbys)}")

    # Sever replication at both standbys, leaving Raft up. One severed standby
    # is not enough: the other takes the sync slot and no fallback happens. The
    # load runs first, so the channel is carrying traffic when the rules go in
    # and the primitive can see them match.
    with (
        write_load(leader),
        fp.partition_channel(standbys[0], [leader], fp.Channel.REPLICATION),
        fp.partition_channel(standbys[1], [leader], fp.Channel.REPLICATION),
    ):
        _await(lambda: True if sample_leader(token).fallen_back else None, "async fallback")
        if phase is Phase.FAILOVER:
            fp.kill_container(leader)
            heir = _await(lambda: fp.find_lease_holder(standbys), f"leader but {leader}")
            console.print(f"  {heir} took over from {leader} with the fallback in force")

    if phase is Phase.FAILOVER:
        fp.start_container(leader)
    followed = await_flag_follows(lambda: sample_leader(token))
    console.print(f"  [green]the flag followed[/]: {followed}")


@app.command()
def main(
    token: str = typer.Option("local-ci-token", "--token", help="Management API token."),
    phases: str = typer.Option(
        "", "--phase", help="Comma-separated phases to run; empty runs both."
    ),
) -> None:
    """See the replicated flag follow the live GUC back from an async fallback."""
    try:
        fp.require_async_fallback()
        for chosen in selected_phases(phases):
            run_phase(chosen, token)
    except (SyncModeViolation, PreconditionError, fp.FaultError) as exc:
        console.print(f"[red]{type(exc).__name__}[/]: {exc}")
        raise typer.Exit(code=1) from None


if __name__ == "__main__":
    app()
