#!/usr/bin/env -S uv run --project testing python
"""RW-2: the post-promotion window, entered on protocol state rather than a sleep.

Between `pg_ctl promote` and the reconciler's next pass, whatever sits
in `synchronous_standby_names` is the durability contract the new primary runs
under. If nothing is holding the commit, a crash there loses an acknowledged
write (W1, R2).

The window measured ~120 ms on a live cluster, so a `sleep` cannot reach it. A
session opened on each standby before the failover parks on
`pg_is_in_recovery()` and commits the instant it flips.

Verdicts: REFUSED (fenced read-only) and SYNC_ACK (however long the commit
waited, a sync standby held it) pass; UNBACKED is RW-2 open. No promotion
observed is INDETERMINATE, never a pass.

`classify` is pure and tested in `test_post_promotion_sync_gap.py`, including
that it calls the unfixed behaviour a violation.
"""

from __future__ import annotations

import subprocess
import threading
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Final

import typer
from rich.console import Console
from rich.table import Table

import fault_primitives as fp
import settle
from waiting import await_until

app = typer.Typer(add_completion=False)
console = Console()

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parent.parent
PROBE_SQL: Final[Path] = (
    Path(__file__).resolve().parent / "sql" / "post-promotion-sync-gap-probe.sql"
)

INTERNAL_PG_PORT: Final[int] = fp.PG_INTERNAL_PORT

# Ends a hang: the standby nobody promotes parks for 90 s, and a commit waits
# only until the other one follows the new primary.
PROBE_TIMEOUT_S: Final[float] = 300.0

# The primary refused the write outright rather than acknowledging it. This is
# the strongest safe outcome: a node that is primary but not yet honouring its
# synchronous configuration is fenced read-only, so a client gets an immediate
# error instead of an acknowledgement no standby holds — or an unbounded wait,
# which is what an ungated commit turns into once the wait engages.
READ_ONLY_MARKER: Final[str] = "read-only transaction"


class GapError(RuntimeError):
    """The run could not be carried out as specified."""


class Verdict(StrEnum):
    REFUSED = "REFUSED"
    SYNC_ACK = "SYNC_ACK"
    UNBACKED = "UNBACKED"
    INDETERMINATE = "INDETERMINATE"

    @property
    def is_pass(self) -> bool:
        return self in (Verdict.REFUSED, Verdict.SYNC_ACK)


@dataclass(frozen=True)
class ProbeResult:
    """What one standby's probe session observed."""

    service: str
    promoted: bool
    sync_list_at_promotion: str | None
    standbys_at_promotion: int | None
    acked: bool
    sync_list_at_ack: str | None
    sync_acks: int | None
    refused_read_only: bool
    sync_standbys_at_ack: int | None = None
    read_only_at_promotion: str | None = None
    read_only_at_ack: str | None = None
    raw: str = field(repr=False, default="")

    @property
    def entered_empty_window(self) -> bool:
        """Out of recovery with an empty sync list — RW-2's precondition.

        Diagnostic only; the verdict rests on what the commit did.
        """
        if not self.promoted:
            return False
        return self.sync_list_at_promotion == "" or self.sync_list_at_ack == ""


def parse_probe(service: str, text: str) -> ProbeResult:
    """Read one probe session's markers; every field defaults to "not observed"."""
    promoted = False
    sync_list_at_promotion: str | None = None
    standbys_at_promotion: int | None = None
    read_only_at_promotion: str | None = None
    acked = False
    sync_list_at_ack: str | None = None
    read_only_at_ack: str | None = None
    sync_standbys_at_ack: int | None = None
    sync_acks: int | None = None

    for line in text.splitlines():
        parts = line.split("|")
        head = parts[0].strip()
        if head == "PROMOTED" and len(parts) >= 4:
            promoted = True
            sync_list_at_promotion = parts[2]
            standbys_at_promotion = _maybe_int(parts[3])
            if len(parts) >= 5:
                read_only_at_promotion = parts[4].strip()
        elif head == "ACKED" and len(parts) >= 4:
            acked = True
            sync_list_at_ack = parts[3]
            if len(parts) >= 5:
                read_only_at_ack = parts[4].strip()
        elif head == "SYNCNOW" and len(parts) >= 2:
            sync_standbys_at_ack = _maybe_int(parts[1])
        elif head == "SYNCACK" and len(parts) >= 2:
            sync_acks = _maybe_int(parts[1])

    return ProbeResult(
        service=service,
        promoted=promoted,
        sync_list_at_promotion=sync_list_at_promotion,
        standbys_at_promotion=standbys_at_promotion,
        read_only_at_promotion=read_only_at_promotion,
        acked=acked,
        sync_list_at_ack=sync_list_at_ack,
        read_only_at_ack=read_only_at_ack,
        sync_standbys_at_ack=sync_standbys_at_ack,
        sync_acks=sync_acks,
        refused_read_only=READ_ONLY_MARKER in text,
        raw=text,
    )


def _tristate(value: bool | None) -> str:
    """Render an observation that may not have been made at all."""
    if value is None:
        return "-"
    return "yes" if value else "no"


def _acked_cell(probe: ProbeResult) -> str:
    """How the commit ended, for the summary table."""
    if probe.acked:
        return "yes"
    if probe.refused_read_only:
        return "refused (read-only)"
    return "no"


def _maybe_int(text: str) -> int | None:
    try:
        return int(text.strip())
    except ValueError:
        return None


def classify(results: list[ProbeResult]) -> tuple[Verdict, str]:
    """The verdict for a run. Pure, so the inversion tests can require a failure back."""
    promoted = [r for r in results if r.promoted]
    if not promoted:
        return (
            Verdict.INDETERMINATE,
            "no probe observed a promotion — the fault produced no failover, "
            "so nothing about the window was tested",
        )
    if len(promoted) > 1:
        # Two primaries at once is a far bigger finding than RW-2, and it must
        # not be reported as a sync-gap pass.
        names = ", ".join(sorted(r.service for r in promoted))
        return (
            Verdict.INDETERMINATE,
            f"more than one node reported itself primary ({names}) — "
            "investigate as split brain, not as a sync gap",
        )

    probe = promoted[0]
    if not probe.acked:
        if probe.refused_read_only:
            return (
                Verdict.REFUSED,
                f"{probe.service} refused the write outright — primary but "
                "fenced read-only until its synchronous configuration is in "
                f"force (sync list at promotion: {probe.sync_list_at_promotion!r}, "
                f"{probe.standbys_at_promotion} standbys connected)",
            )
        return (
            Verdict.INDETERMINATE,
            f"{probe.service} was promoted but the commit was neither "
            "acknowledged nor refused; the probe session did not run to "
            "completion",
        )

    if probe.sync_standbys_at_ack is None and probe.sync_acks is None:
        return (
            Verdict.INDETERMINATE,
            f"{probe.service} acknowledged the commit but the standby-ack count "
            "was never read, so the ack cannot be shown to be backed",
        )
    # A designated sync standby is the verdict: with synchronous_commit on, the
    # commit could not have returned without it. The LSN count only corroborates
    # — `commit_lsn` is read after the commit and drifts past the record.
    if (probe.sync_standbys_at_ack or 0) > 0 or (probe.sync_acks or 0) > 0:
        return (
            Verdict.SYNC_ACK,
            f"{probe.service} acknowledged the commit with "
            f"{probe.sync_standbys_at_ack} standby(s) designated sync "
            f"({probe.sync_acks} of them already past the commit position)",
        )
    return (
        Verdict.UNBACKED,
        f"{probe.service} acknowledged a commit that no standby held "
        f"(sync list at promotion: {probe.sync_list_at_promotion!r}, "
        f"at ack: {probe.sync_list_at_ack!r}) — RW-2 is open: a crash here "
        "loses an acknowledged write",
    )


def _compose_env() -> dict[str, str]:
    import os

    env = dict(os.environ)
    env.setdefault("PGBATTERY_MANAGEMENT_API_TOKEN", "ci-token")
    return env


def arm_probe(service: str, sink: dict[str, str]) -> threading.Thread:
    """Park a probe session on `service` before the fault, so the commit costs no connect."""

    def _run() -> None:
        try:
            proc = subprocess.run(
                [
                    "docker",
                    "compose",
                    "exec",
                    "-T",
                    service,
                    "psql",
                    "-U",
                    "postgres",
                    "-h",
                    "127.0.0.1",
                    "-p",
                    str(INTERNAL_PG_PORT),
                    "-d",
                    "postgres",
                ],
                stdin=PROBE_SQL.open("rb"),
                capture_output=True,
                text=True,
                timeout=PROBE_TIMEOUT_S,
                cwd=PROJECT_ROOT,
                env=_compose_env(),
                check=False,
            )
            sink[service] = proc.stdout + proc.stderr
        except subprocess.TimeoutExpired:
            sink[service] = "probe session exceeded its timeout"

    thread = threading.Thread(target=_run, name=f"rw2-probe-{service}", daemon=True)
    thread.start()
    return thread


def ensure_probe_table(service: str) -> None:
    """Create the probe table on the leader so it replicates before the fault."""
    sql = (
        "CREATE TABLE IF NOT EXISTS rw2_probe("
        "id bigserial primary key, tag text, at timestamptz default clock_timestamp())"
    )
    rc, out, err = _sh(
        f"docker compose exec -T {service} psql -U postgres -h 127.0.0.1 "
        f'-p {INTERNAL_PG_PORT} -d postgres -At -c "{sql}"'
    )
    if rc != 0:
        raise GapError(f"could not create the probe table on {service}: {err or out}")


def _sh(cmd: str, timeout: float = 60.0) -> tuple[int, str, str]:
    proc = subprocess.run(
        cmd,
        shell=True,
        capture_output=True,
        text=True,
        timeout=timeout,
        cwd=PROJECT_ROOT,
        env=_compose_env(),
        check=False,
    )
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


@app.command()
def run(
    restore: bool = typer.Option(
        True,
        "--restore/--no-restore",
        help="Restart the killed leader and wait for the cluster to recover.",
    ),
) -> None:
    """Enter the post-promotion window on protocol state and judge the commit."""
    console.print("[bold]RW-2 — post-promotion sync gap[/]")

    leader = settle.healthy_leader()
    console.print(f"leader: [bold]{leader}[/]")

    ensure_probe_table(leader)

    standbys = [n for n in fp.NODES if n != leader]
    sink: dict[str, str] = {}
    threads = [arm_probe(s, sink) for s in standbys]
    # The sessions must be parked on pg_is_in_recovery() before the fault, or a
    # fast failover promotes a node whose probe has not connected yet and the
    # run is indeterminate for a reason that has nothing to do with the window.
    _await_probes_parked(standbys)
    console.print(f"probes armed on: {', '.join(standbys)}")

    console.print(f"killing the leader ({leader})")
    fp.kill_container(leader)

    for thread in threads:
        thread.join(timeout=PROBE_TIMEOUT_S)

    results = [parse_probe(s, sink.get(s, "")) for s in standbys]
    verdict, detail = classify(results)

    table = Table(title="Post-promotion window (RW-2)")
    table.add_column("Node", style="bold")
    table.add_column("Promoted")
    table.add_column("Sync list at promotion")
    table.add_column("Standbys")
    table.add_column("Fenced at promotion")
    table.add_column("Fenced at ack")
    table.add_column("Acked")
    table.add_column("Sync standbys at ack")
    for r in results:
        table.add_row(
            r.service,
            "yes" if r.promoted else "no",
            "(empty)" if r.sync_list_at_promotion == "" else str(r.sync_list_at_promotion),
            "-" if r.standbys_at_promotion is None else str(r.standbys_at_promotion),
            r.read_only_at_promotion or "-",
            r.read_only_at_ack or "-",
            _acked_cell(r),
            "-" if r.sync_standbys_at_ack is None else str(r.sync_standbys_at_ack),
        )
    console.print(table)

    if restore:
        console.print(f"restoring {leader}")
        fp.start_container(leader)
        try:
            settle.healthy_leader()
        except settle.ClusterNotSettled as exc:
            console.print(f"[yellow]cluster did not fully recover: {exc}[/]")

    style = "green" if verdict.is_pass else "red"
    console.print(f"[{style}]{verdict}[/]: {detail}")
    if not verdict.is_pass:
        raise typer.Exit(code=1)


def _await_probes_parked(services: list[str]) -> None:
    """Wait until every probe session is in `pg_stat_activity` — a missing one must fail loudly."""

    def _parked() -> bool | None:
        for service in services:
            rc, out, _ = _sh(
                f"docker compose exec -T {service} psql -U postgres -h 127.0.0.1 "
                f"-p {INTERNAL_PG_PORT} -d postgres -At -c "
                "\"SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%pg_is_in_recovery%' "
                'AND pid <> pg_backend_pid()"',
                timeout=20.0,
            )
            if rc != 0 or _maybe_int(out) in (None, 0):
                return None
        return True

    await_until(_parked, budget=60.0, describe="every probe session parked")


if __name__ == "__main__":
    app()
