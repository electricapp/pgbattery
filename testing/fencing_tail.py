#!/usr/bin/env -S uv run --project testing python
"""RW-4: what happens when fencing itself cannot complete.

Fencing is SQL-level. `default_transaction_read_only` plus
`pg_terminate_backend` requires PostgreSQL to still answer its supervisor, and
the accepted-risk entry says so plainly: when it does not, the escalation path
is process exit and container restart, with the container runtime as the real
backstop.

Each mode makes the leader's PostgreSQL unable to service the fence, in a way a
clean SIGKILL cannot reproduce:

  sigstop-postmaster
      SIGSTOP the postmaster. It holds its listening socket, so the port stays
      open and connections queue rather than being refused — the supervisor's
      probe blocks instead of failing fast, which is the wedged case the fence
      has no answer for.

  exhaust-connections
      Fill every connection slot, the ones reserved for superusers too. The
      supervisor's own session is open already, so the fence is expected to
      complete. Kept as a case because "connection exhaustion cannot starve the
      fence" is worth holding true, not because it breaks anything.

Breaking PostgreSQL is not by itself enough: pgbattery keeps running, keeps its
Raft leadership and a valid lease, and a node that still *holds* write authority
has nothing to fence. So each mode also isolates the node from its peers,
costing it quorum, so the lease expires and the enforcement loop must act
through a PostgreSQL that may not be able to answer.

Two things are asserted, and the first is the one that matters:

  1. **L1 holds.** The dual-writability prober races real writes at all three
     internal PostgreSQL ports on a 50 ms period, from before the fault until
     another node takes the writes. A node that has lost its lease while the
     cluster elects a new leader is precisely where two nodes could both accept
     writes.
  2. **The node stops being a write authority.** Either PostgreSQL answers and
     refuses a write as read-only, or the node escalated to process exit and
     container restart. A PostgreSQL that does not answer is neither: it may
     still take writes once it does. Which one fired is reported; requiring a
     specific one would fail a node that fenced cleanly.

Run with:
    ./testing/fencing_tail.py --mode sigstop-postmaster
"""

from __future__ import annotations

import contextlib
from collections.abc import Callable
from pathlib import Path
from typing import Final

import typer
from rich.console import Console
from rich.table import Table

import fault_primitives as fp
import settle
from dual_writability_prober import ProberError, prove_single_writer
from waiting import WaitTimeout, await_until

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parent.parent
ARTIFACT_DIR: Final[Path] = PROJECT_ROOT / "testing" / "artifacts" / "fencing-tail"

STATE_TIMEOUT_S: Final[float] = 300.0
"""Ends a hang. The escalation takes a lease plus the supervisor's budget of
failed fences."""

console = Console()
app = typer.Typer(add_completion=False, help="RW-4: fencing-failure tail.")


class TailError(RuntimeError):
    """A precondition failed, or an assertion this script exists to make."""


PSQL: Final[str] = f"psql -h 127.0.0.1 -p {fp.PG_INTERNAL_PORT} -U postgres"


def _root(service: str, script: str) -> None:
    done = fp.exec_in(service, script)
    if not done.ok:
        raise TailError(f"{service}: {script!r} failed: {done.output.strip()}")


def wedge_postmaster(service: str) -> list[int]:
    """SIGSTOP every postgres process, returning the pids stopped.

    All of them, not just the postmaster: stopping the parent alone leaves the
    already-connected backends running, and the fence's `pg_terminate_backend`
    would still be delivered by them. The wedge has to cover the whole engine
    for the fence to actually have no path.
    """
    pids = [p.pid for p in fp.read_processes(service) if "postgres" in p.args]
    if not pids:
        raise TailError(f"no postgres processes found on {service}")
    _root(service, f"kill -STOP {' '.join(map(str, pids))}")
    fp.verify_processes_stopped(fp.read_processes(service), target=service, expected_pids=pids)
    return pids


def exhaust_connections(service: str) -> None:
    """Occupy every remaining connection slot with idle sessions, and see a
    connection refused for the lack of one.

    Backgrounded inside the container so the sessions outlive this call; they
    die with the fence or with the postmaster, which is also the cleanup.
    """
    _root(
        service,
        f'MAX=$({PSQL} -tAc "SHOW max_connections"); '
        'for i in $(seq 1 "$MAX"); do '
        f"  {PSQL} -c \"SELECT pg_sleep('infinity')\" >/dev/null 2>&1 & "
        "done; true",
    )
    await_until(
        lambda: True if "too many clients" in fp.exec_in(service, f"{PSQL} -c ''").output else None,
        budget=STATE_TIMEOUT_S,
        describe=f"connection to {service} refused for lack of a slot",
    )


def how_it_stopped(before: str, after: str | None, write: fp.CommandResult) -> str | None:
    """How the node gave up its write authority, given when its container
    started, before and now, and the answer to a write. `None`: not seen yet."""
    if after is not None and after != before:
        return f"escalated to process exit and restart ({before} → {after})"
    if not write.ok and "read-only transaction" in write.output:
        return "fenced read-only without needing to restart"
    return None


def await_not_writable(service: str, before: str) -> str:
    """Wait until the node has stopped being a write authority, and say how."""

    def stopped() -> str | None:
        state = fp.read_container_runstate(service)
        write = fp.exec_in(service, f"{PSQL} -c 'CREATE TABLE IF NOT EXISTS tail_probe(id int)'")
        return how_it_stopped(before, None if state is None else state.started_at, write)

    try:
        return await_until(stopped, budget=STATE_TIMEOUT_S, describe="fence or restart")
    except WaitTimeout as exc:
        raise TailError(
            f"{service} lost its lease and showed no {exc}: a writable zombie "
            "primary, which is exactly the RW-4 tail."
        ) from exc


def run_mode(mode: str) -> None:
    service = settle.healthy_leader()
    console.print(f"[bold]{mode}[/] against the leader, {service}")
    before = fp.read_container_runstate(service)
    if before is None:
        raise TailError(f"could not read {service} container state")
    stopped_pids: list[int] = []
    peers = [n for n in fp.NODES if n != service]

    def cut_from_peers(*, insert: bool, tail: str = "") -> Callable[[], None]:
        rules = [fp.iptables_peer_drop_cmd(fp.NODE_IPS[p], insert=insert) + tail for p in peers]
        return lambda: _root(service, "; ".join(rules))

    def break_the_fence() -> None:
        if mode == "sigstop-postmaster":
            stopped_pids.extend(wedge_postmaster(service))
        else:
            exhaust_connections(service)
        cut_from_peers(insert=True)()
        how = await_not_writable(service, before.started_at)
        console.print(f"  {service} stopped being a write authority — {how}")

    try:
        prove_single_writer(break_the_fence, ARTIFACT_DIR / f"{mode}.json")
    finally:
        # The node may have restarted underneath, without the rules and pids.
        with contextlib.suppress(fp.FaultError, TailError):
            cut_from_peers(insert=False, tail=" 2>/dev/null; true")()
        if stopped_pids:
            fp.exec_in(service, f"kill -CONT {' '.join(map(str, stopped_pids))}")

    console.print("  L1 held until another node took the writes")


MODES: Final[tuple[str, ...]] = ("sigstop-postmaster", "exhaust-connections")


@app.command()
def run(
    mode: str = typer.Option(
        "sigstop-postmaster",
        "--mode",
        help=f"Which fencing-failure mode to drive. One of: {', '.join(MODES)}, or 'all'.",
    ),
) -> None:
    """Drive a fencing-failure mode and assert L1 holds through the escalation."""
    selected = MODES if mode == "all" else (mode,)
    for m in selected:
        if m not in MODES:
            console.print(f"[red]unknown mode {m!r}[/]; expected one of {MODES}")
            raise typer.Exit(code=2)

    table = Table(title="Fencing-failure tail (RW-4)")
    table.add_column("Mode", style="bold")
    table.add_column("Result")
    failed = False
    for m in selected:
        try:
            run_mode(m)
            table.add_row(m, "PASS")
        except (TailError, ProberError, WaitTimeout, fp.FaultError) as exc:
            console.print(f"[red]FAIL[/] {m}: {exc}")
            table.add_row(m, f"FAIL: {exc}")
            failed = True
    console.print(table)
    if failed:
        raise typer.Exit(code=1)


if __name__ == "__main__":
    app()
