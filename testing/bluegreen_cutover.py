#!/usr/bin/env -S uv run --project testing python
"""Track C blue/green cutover e2e.

``COMPOSE_FILE=docker-compose.bluegreen.yml`` — ports from topology.py only.

Phases:
  1. Wait blue + green Raft healthy; refuse unless blue runs ``--from-major``
     (18) and green ``--to-major`` (19), which the image is built from too
  2. Seed schema + logical publication (blue) / subscription (green)
  3. Writes on blue's gateway, each acked key recorded for the U2 ledger
  4. Cutover: arm -> seal (server fences, then reads its own final LSN)
     -> drain observed against that LSN -> sequences advanced -> reverse
     slot -> transfer -> green accepts authority
  5. U2 (every pre-seal ack present on green), U3 (no sequence collision),
     U1 (six-port prober as the app role)
  6. Optional --chaos {arm-seal,seal-transfer,mid-drain,blue-quorum}
  7. Optional --rollback-drill: reverse protocol, green -> blue
  8. Optional --via-cli: seed green through the product's seed endpoint and
     hand off with `pgbattery upgrade postgres --blue-green` instead of
     driving each step from here
  9. Both clusters' recorded transitions against `cutover_authority.tla`
     (`trace_cutover.py`); the chaos cases kill nodes, and their traces

Exit 0 on success; non-zero on contract failure or infra error.
"""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Final

import httpx
import psycopg
import typer
from rich.console import Console

os.environ.setdefault("COMPOSE_FILE", "docker-compose.bluegreen.yml")

import fault_primitives as fp
import settle
import topology
import trace_check as tc
import trace_cutover
from topology import Node, Topology, load
from trace_run import EventReader, judge
from waiting import WaitTimeout, await_until

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parent.parent
APP_ROLE: Final[str] = "bg_app"
# The U1 prober's table, created here as the superuser and granted to the app
# role. Letting the prober create it would need CREATE on schema public, and a
# role that can create a table it owns writes to it whatever the fence revoked.
PROBE_TABLE_DDL: Final[str] = f"""
CREATE TABLE IF NOT EXISTS pgb_dual_write_probe (
  node_id   integer PRIMARY KEY,
  round_seq bigint  NOT NULL,
  probe_ns  bigint  NOT NULL
);
GRANT SELECT, INSERT, UPDATE, DELETE ON pgb_dual_write_probe TO {APP_ROLE};
"""
# Bounds any single docker call; the image is built by the job beforehand.
COMPOSE_TIMEOUT_SEC: Final[float] = 300.0
SUB_OWNER: Final[str] = "postgres"
TOKEN_ENV: Final[str] = "PGBATTERY_MANAGEMENT_API_TOKEN"
BLUE_CLUSTER: Final[str] = "blue"
GREEN_CLUSTER: Final[str] = "green"
ARTIFACT_DIR: Final[Path] = PROJECT_ROOT / "testing/artifacts/bluegreen-u1"
TRACE_DIR: Final[Path] = PROJECT_ROOT / "testing/artifacts/bluegreen-trace"

console = Console()
app = typer.Typer(add_completion=False)


class ContractFailure(RuntimeError):
    """A Track C contract did not hold. Never an infrastructure problem."""


def _token() -> str:
    t = os.environ.get(TOKEN_ENV, "").strip()
    if not t:
        raise SystemExit(f"{TOKEN_ENV} required")
    return t


def _headers() -> dict[str, str]:
    return {"x-pgbattery-token": _token()}


def _mgmt(node: Node) -> str:
    return f"http://127.0.0.1:{node.mgmt_port}"


def _pg_addr(node: Node) -> str:
    return f"{node.ip}:{topology.PG_INTERNAL_PORT}"


def _compose(
    *args: str, check: bool = False, timeout: float = COMPOSE_TIMEOUT_SEC
) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            ["docker", "compose", *args],
            cwd=PROJECT_ROOT,
            check=check,
            text=True,
            capture_output=True,
            env={**os.environ},
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        # Naming the wedged command beats letting the step budget kill the
        # harness with nothing said about which docker call hung.
        raise SystemExit(f"docker compose {' '.join(args)} hung for {timeout:g}s") from exc


def _wait_leader(node: Node, timeout: float = 120.0) -> dict[str, Any]:
    last = ""

    def leader() -> dict[str, Any] | None:
        nonlocal last
        try:
            r = httpx.get(f"{_mgmt(node)}/api/v1/cluster/leader", timeout=2.0)
        except httpx.HTTPError as exc:
            last = str(exc)
            return None
        if r.status_code != 200:
            last = r.text
            return None
        body = r.json()
        if body.get("leader_id") is None:
            last = str(body)
            return None
        return {str(k): v for k, v in body.items()}

    try:
        return await_until(leader, budget=timeout, describe=f"a leader via {node.service}")
    except WaitTimeout as exc:
        raise TimeoutError(f"no leader via {node.service}: {last} ({exc})") from exc


def _psql(node: Node, sql: str, user: str = SUB_OWNER) -> str:
    """Run SQL against one node's own PostgreSQL, not through its gateway."""
    proc = _compose(
        "exec",
        "-T",
        node.service,
        "psql",
        "-U",
        user,
        "-h",
        "127.0.0.1",
        "-p",
        str(topology.PG_INTERNAL_PORT),
        "-v",
        "ON_ERROR_STOP=1",
        "-At",
        "-c",
        sql,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"psql on {node.service} failed: {proc.stderr or proc.stdout}")
    return proc.stdout.strip()


# The only errors the fence itself produces: the REVOKE-based client fence
# denies with 42501, a read-only-transaction fence with 25006. Anything else
# from the probe (missing role, missing table, refused connection) proves
# nothing about the fence and must never read as "fenced".
FENCE_DENIALS: Final[tuple[str, ...]] = (
    "permission denied",
    "read-only transaction",
)


def _classify_write_probe(returncode: int, stdout: str, stderr: str) -> bool:
    """True: the write went through. False: the fence explicitly denied it.

    Raises on any other failure — a broken probe is a broken probe, not a
    fence. Treating every non-zero exit as "fenced" is how the boot-fence
    assertion passed against a green that had no role to fence.
    """
    if returncode == 0:
        return True
    detail = f"{stderr}\n{stdout}".strip()
    if any(denial in detail for denial in FENCE_DENIALS):
        return False
    raise RuntimeError(f"fence probe broken, not fenced (rc={returncode}): {detail}")


# The cutover's DDL freeze refuses with exactly this; any other DDL failure
# says nothing about the freeze.
DDL_FREEZE_REFUSAL: Final[str] = "DDL is frozen"
DDL_PROBE_TABLE: Final[str] = "bg_ddl_freeze_probe"


def _classify_ddl_probe(returncode: int, stdout: str, stderr: str) -> bool:
    """True: the DDL ran. False: the cutover's DDL freeze refused it.

    Raises on any other failure, so a broken probe never reads as frozen.
    """
    if returncode == 0:
        return True
    detail = f"{stderr}\n{stdout}".strip()
    if DDL_FREEZE_REFUSAL in detail:
        return False
    raise RuntimeError(f"DDL probe broken, not frozen (rc={returncode}): {detail}")


def _ddl_runs(node: Node) -> bool:
    """Whether a superuser `CREATE TABLE` runs on `node` right now."""
    proc = _compose(
        "exec",
        "-T",
        node.service,
        "psql",
        "-U",
        SUB_OWNER,
        "-h",
        "127.0.0.1",
        "-p",
        str(topology.PG_INTERNAL_PORT),
        "-v",
        "ON_ERROR_STOP=1",
        "-At",
        "-c",
        f"CREATE TABLE {DDL_PROBE_TABLE} (i int);",
    )
    return _classify_ddl_probe(proc.returncode, proc.stdout, proc.stderr)


def _assert_ddl_frozen(donor_leader: Node) -> None:
    """While sealed, DDL on the donor is refused, superuser included.

    Logical replication carries no DDL, and the schema digest was compared
    before ARM: a column added now is one the cutover silently drops.
    """
    if _ddl_runs(donor_leader):
        _psql(donor_leader, f"DROP TABLE {DDL_PROBE_TABLE};")
        raise ContractFailure(
            f"the DDL freeze let a superuser CREATE TABLE through on sealed {donor_leader.service}"
        )
    console.print(f"DDL freeze OK: sealed {donor_leader.service} refused a superuser CREATE TABLE")


def _assert_ddl_thawed(donor_leader: Node, why: str, budget: float = 30.0) -> None:
    """The freeze comes down once the cutover leaves the sealed window: one
    left installed would refuse every DDL forever."""

    def ran() -> bool | None:
        return True if _ddl_runs(donor_leader) else None

    try:
        await_until(ran, budget=budget, describe=f"the DDL freeze to come down after {why}")
    except WaitTimeout as exc:
        raise ContractFailure(f"DDL still frozen on {donor_leader.service} after {why}") from exc
    _psql(donor_leader, f"DROP TABLE {DDL_PROBE_TABLE};")
    console.print(f"DDL thaw OK: {donor_leader.service} runs DDL again after {why}")


def _psql_allowed(node: Node, sql: str, user: str) -> bool:
    """Whether `user` may run `sql` on `node`. Used to prove a fence holds.

    Raises when psql fails for any reason other than the fence's own denial.
    """
    proc = _compose(
        "exec",
        "-T",
        node.service,
        "psql",
        "-U",
        user,
        # Explicit: psql defaults dbname to the user, and no "bg_app"
        # database exists — the probe must fail only on the fence's denial.
        "-d",
        "postgres",
        "-h",
        "127.0.0.1",
        "-p",
        str(topology.PG_INTERNAL_PORT),
        "-v",
        "ON_ERROR_STOP=1",
        "-At",
        "-c",
        sql,
    )
    return _classify_write_probe(proc.returncode, proc.stdout, proc.stderr)


def _blue_green(topo: Topology) -> tuple[list[Node], list[Node]]:
    blue = [n for n in topo.nodes if n.service.startswith("blue")]
    green = [n for n in topo.nodes if n.service.startswith("green")]
    if len(blue) != 3 or len(green) != 3:
        raise SystemExit(f"need 3+3 nodes, got {len(blue)}+{len(green)}")
    return blue, green


def _leader_node(nodes: list[Node]) -> Node:
    for n in nodes:
        try:
            body = _wait_leader(n, timeout=5.0)
            lid = int(body["leader_id"])
            for cand in nodes:
                if cand.node_id == lid:
                    return cand
        except TimeoutError:
            continue
    raise TimeoutError("no leader among cluster")


def _lsn_bytes(text: str) -> int:
    upper, lower = text.split("/")
    return (int(upper, 16) << 32) | int(lower, 16)


def _cutover_status(node: Node) -> dict[str, Any]:
    r = httpx.get(f"{_mgmt(node)}/api/v1/cutover/status", timeout=10.0)
    r.raise_for_status()
    return dict(r.json())


def _setup_schema(blue_leader: Node) -> None:
    _psql(
        blue_leader,
        f"""
        DO $$ BEGIN
          CREATE ROLE {APP_ROLE} LOGIN;
        EXCEPTION WHEN duplicate_object THEN NULL; END $$;
        GRANT CONNECT ON DATABASE postgres TO {APP_ROLE};
        CREATE TABLE IF NOT EXISTS bg_kv (
          k text PRIMARY KEY,
          v text NOT NULL,
          seq bigserial
        );
        GRANT SELECT, INSERT, UPDATE, DELETE ON bg_kv TO {APP_ROLE};
        GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO {APP_ROLE};
        {PROBE_TABLE_DDL}
        """,
    )


def _setup_green_schema(green_leader: Node) -> None:
    """Green's role and tables, before any fence probe targets them.

    Logical replication carries rows, not DDL, so green needs the schema
    either way. It must exist before the boot-fence probe: probing a green
    with no `bg_app` role fails on the missing role, which is not a fence.
    `seq` is a real identity column so pg_get_serial_sequence resolves it —
    a plain bigint would make the U3 setval a silent no-op. The whole batch
    is one implicit transaction, so the fence reconciler never observes the
    role without its grants.
    """
    _psql(
        green_leader,
        f"""
        DO $$ BEGIN
          CREATE ROLE {APP_ROLE} LOGIN;
        EXCEPTION WHEN duplicate_object THEN NULL; END $$;
        GRANT CONNECT ON DATABASE postgres TO {APP_ROLE};
        CREATE TABLE IF NOT EXISTS bg_kv (
          k text PRIMARY KEY,
          v text NOT NULL,
          seq bigint GENERATED BY DEFAULT AS IDENTITY
        );
        GRANT SELECT, INSERT, UPDATE, DELETE ON bg_kv TO {APP_ROLE};
        GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO {APP_ROLE};
        {PROBE_TABLE_DDL}
        """,
    )


def _assert_green_boot_fenced(green_leader: Node, budget: float = 60.0) -> None:
    """U1: green refuses app-role writes before any cutover entry exists.

    Polled: the fence's REVOKE cannot precede the role it targets, so it
    engages one reconcile pass after the role appears. Only the fence's own
    explicit denial counts as fenced; any other probe failure raises.
    """

    def fenced() -> bool | None:
        allowed = _psql_allowed(
            green_leader,
            "INSERT INTO bg_kv(k, v) VALUES ('boot-fence-probe', 'x') "
            "ON CONFLICT (k) DO UPDATE SET v = excluded.v;",
            APP_ROLE,
        )
        return None if allowed else True

    try:
        await_until(fenced, budget=budget, describe="green to deny the app role")
    except WaitTimeout as exc:
        raise ContractFailure(
            f"U1 violated: green kept accepting app-role writes before cutover ({exc})"
        ) from exc
    # A probe write that slipped in before the fence engaged is green-local
    # state blue never issued; leave none behind.
    _psql(green_leader, "DELETE FROM bg_kv WHERE k = 'boot-fence-probe';")
    console.print("green is fenced from boot: the app role got an explicit denial")


def _assert_arm_refused_without_authority(green_leader: Node) -> None:
    """U1 inversion: a cluster without write authority must refuse to arm.

    Arming claims authority for the local cluster, so one authenticated arm
    call on a boot-fenced recipient would self-elect it into authority while
    the donor still holds it. The refusal must be the authority guard's own,
    not some earlier validation — a probe refused for the wrong reason has
    not tested the guard.
    """
    r = _post(green_leader, "arm", {"target_cluster_id": BLUE_CLUSTER})
    if r.is_success:
        raise ContractFailure(
            f"U1 violated: green armed a cutover while blue holds write authority ({r.text})"
        )
    body: dict[str, Any] = {}
    with contextlib.suppress(ValueError):
        body = dict(r.json())
    if body.get("success") is True:
        raise ContractFailure(f"U1 violated: arm on green reported success in the body: {body}")
    message = str(body.get("message", r.text))
    if "authority" not in message:
        raise ContractFailure(
            f"arm on green was refused, but not by the authority guard: {r.status_code} {message}"
        )
    console.print(f"arm-guard OK: green refused to arm without authority ({r.status_code})")


def _seed_logical(blue_leader: Node, green_leader: Node) -> None:
    _psql(
        blue_leader,
        """
        SELECT pg_create_logical_replication_slot('bg_slot', 'pgoutput')
        WHERE NOT EXISTS (
          SELECT 1 FROM pg_replication_slots WHERE slot_name = 'bg_slot'
        );
        """,
    )
    _psql(
        blue_leader,
        """
        DO $$ BEGIN
          CREATE PUBLICATION bg_pub FOR TABLE bg_kv;
        EXCEPTION WHEN duplicate_object THEN NULL; END $$;
        """,
    )
    blue_conn = (
        f"host={blue_leader.ip} port={topology.PG_INTERNAL_PORT} user={SUB_OWNER} dbname=postgres"
    )
    _psql(
        green_leader,
        f"""
        DO $$ BEGIN
          CREATE SUBSCRIPTION bg_sub
            CONNECTION '{blue_conn}'
            PUBLICATION bg_pub
            WITH (copy_data = true, create_slot = false, slot_name = 'bg_slot');
        EXCEPTION WHEN duplicate_object THEN NULL; END $$;
        """,
    )
    _psql(green_leader, f"COMMENT ON SUBSCRIPTION bg_sub IS '{FORWARD_MARKER}';")
    _await_slot_confirms(blue_leader, _blue_flush_lsn(blue_leader), timeout=120.0)


# The product's mark on a subscription that carries the cutover donor to a
# recipient (seed_green::FORWARD_MARKER): taking write authority retires it.
FORWARD_MARKER: Final[str] = "pgbattery: forward stream from the cutover donor"


def _assert_no_apply_errors(*nodes: Node) -> None:
    """No subscription on these nodes has hit an apply error.

    A forward stream left running after the handoff loops the new primary's
    writes back to it through the reverse stream; applying them collides with
    the rows already there, and the stream wedges while its donor's slot holds
    WAL. Every check of what arrived still passes, so the errors are read.
    """
    for node in nodes:
        errors = _psql(
            node,
            "SELECT coalesce(string_agg(subname || '=' || apply_error_count, ','), '') "
            "FROM pg_stat_subscription_stats WHERE apply_error_count > 0;",
        )
        if errors:
            raise ContractFailure(f"{node.service}: subscriptions hit apply errors: {errors}")


SEED_PUBLICATION: Final[str] = "bg_seed_pub"
SEED_SUBSCRIPTION: Final[str] = "bg_seed_sub"
# What `receive-authority` names the reverse publication and slot when the
# caller names none, as the CLI does.
PRODUCT_REVERSE: Final[str] = "pgbattery_reverse"


def _create_green_role(green_leader: Node) -> None:
    """The app role alone: the seed restores the donor's schema with its ACLs,
    so the role those GRANTs name must exist before it runs."""
    _psql(
        green_leader,
        f"""
        DO $$ BEGIN
          CREATE ROLE {APP_ROLE} LOGIN;
        EXCEPTION WHEN duplicate_object THEN NULL; END $$;
        GRANT CONNECT ON DATABASE postgres TO {APP_ROLE};
        """,
    )


def _seed_through_product(blue_leader: Node, green_leader: Node) -> None:
    """Seed green with the product's own endpoint: the donor's schema restored
    in one transaction, then a subscription that copies the existing rows."""
    donor = (
        f"host={blue_leader.ip} port={topology.PG_INTERNAL_PORT} user={SUB_OWNER} dbname=postgres"
    )
    r = _post(
        green_leader,
        "seed",
        {
            "donor_conninfo": donor,
            "publication": SEED_PUBLICATION,
            "subscription": SEED_SUBSCRIPTION,
            "required_roles": [APP_ROLE],
        },
    )
    body: dict[str, Any] = {}
    with contextlib.suppress(ValueError):
        body = dict(r.json())
    if not r.is_success or body.get("success") is not True:
        raise ContractFailure(f"seed refused on {green_leader.service}: {r.status_code} {r.text}")
    console.print(f"seed OK: {green_leader.service} restored blue's schema and subscribed")


def _await_initial_copy(green_leader: Node, timeout: float = 180.0) -> None:
    """Every table the seed subscribed has finished its initial copy, read
    from the product's own progress endpoint."""

    def copied() -> dict[str, Any] | None:
        r = httpx.get(
            f"{_mgmt(green_leader)}/api/v1/cutover/subscription-progress",
            headers=_headers(),
            timeout=10.0,
        )
        r.raise_for_status()
        progress = dict(r.json())
        total = int(progress.get("tables_total", 0))
        ready = int(progress.get("tables_ready", 0))
        return progress if total > 0 and ready == total else None

    try:
        progress = await_until(copied, budget=timeout, describe="the seed's initial copy")
    except WaitTimeout as exc:
        raise ContractFailure(f"the seed's initial copy never finished: {exc}") from exc
    console.print(f"initial copy OK: {progress['tables_ready']} tables ready on green")


def _major(node: Node) -> int:
    return int(_psql(node, "SHOW server_version_num;").strip()) // 10_000


def _run_cli_cutover(blue_leader: Node, green_leader: Node) -> None:
    """Hand off with the product's own command, run from a donor node: its
    drain wait, its majority read of the donor, and its single-authority
    postflight all run for real."""
    proc = _compose(
        "exec",
        "-T",
        blue_leader.service,
        "pgbattery",
        "upgrade",
        "postgres",
        "--to",
        str(_major(green_leader)),
        "--blue-green",
        "--experimental",
        "--node",
        f"{blue_leader.ip}:{topology.MGMT_CONTAINER_PORT}",
        "--green-node",
        f"{green_leader.ip}:{topology.MGMT_CONTAINER_PORT}",
        "--green-cluster-id",
        GREEN_CLUSTER,
        "--app-role",
        APP_ROLE,
        timeout=COMPOSE_TIMEOUT_SEC,
    )
    output = f"{proc.stdout}\n{proc.stderr}".strip()
    if proc.returncode != 0:
        raise ContractFailure(f"`pgbattery upgrade postgres --blue-green` failed: {output}")
    if "Cutover complete" not in output:
        raise ContractFailure(f"the CLI exited 0 without reporting the handoff: {output}")
    console.print("CLI handoff OK: `pgbattery upgrade postgres --blue-green` completed")


def _blue_flush_lsn(blue_leader: Node) -> int:
    return _lsn_bytes(_psql(blue_leader, "SELECT pg_current_wal_flush_lsn()::text;"))


def _slot_confirmed_lsn(blue_leader: Node, slot: str = "bg_slot") -> int | None:
    """How far the subscriber has confirmed, read from blue's own catalog."""
    raw = _psql(
        blue_leader,
        f"SELECT COALESCE(confirmed_flush_lsn::text, '') "
        f"FROM pg_replication_slots WHERE slot_name = '{slot}';",
    )
    return _lsn_bytes(raw) if raw else None


def _await_slot_confirms(
    blue_leader: Node, target_lsn: int, timeout: float, slot: str = "bg_slot"
) -> int:
    """The drain gate. Row counts cannot answer it; an UPDATE moves the LSN only.

    `slot` differs by direction: the reverse drain reads green's reverse slot.
    """
    last: int | None = None

    def confirmed() -> int | None:
        nonlocal last
        last = _slot_confirmed_lsn(blue_leader, slot)
        return last if last is not None and last >= target_lsn else None

    try:
        return await_until(
            confirmed,
            budget=timeout,
            describe=f"slot {slot} on {blue_leader.service} to confirm {target_lsn}",
        )
    except WaitTimeout as exc:
        raise ContractFailure(
            f"U2: subscriber confirmed only {last} of the donor's {target_lsn} ({exc})"
        ) from exc


def _sequence_values(node: Node) -> list[dict[str, Any]]:
    """The donor's user sequences via its own endpoint (token-gated)."""
    r = httpx.get(
        f"{_mgmt(node)}/api/v1/cutover/sequence-values",
        headers=_headers(),
        timeout=30.0,
    )
    r.raise_for_status()
    return list(r.json().get("sequences", []))


def _advance_sequences(green_leader: Node, blue_leader: Node) -> int:
    """Push green's sequences past every value blue issued (U3).

    Driven through the product's endpoints — donor read, recipient advance —
    so the harness exercises the same path the CLI cutover runs.
    `_assert_no_sequence_collision` stays the independent oracle.
    """
    blue_max = int(_psql(blue_leader, "SELECT COALESCE(max(seq), 0)::text FROM bg_kv;") or "0")
    sequences = _sequence_values(blue_leader)
    if not sequences:
        raise ContractFailure(
            "U3: the donor reports zero user sequences, but bg_kv.seq must own "
            "one — the advance would be a no-op and the collision check would "
            "run blind"
        )
    r = _post(green_leader, "advance-sequences", {"sequences": sequences, "margin": 10_000})
    if not r.is_success:
        raise ContractFailure(f"U3: advance-sequences refused on green: {r.status_code} {r.text}")
    return blue_max


def _assert_no_sequence_collision(green_leader: Node, blue_max: int) -> None:
    """U3: green must not issue a sequence value blue already used."""
    # Wrapped in a CTE so the result is a row set: a bare INSERT ... RETURNING
    # makes psql print the `INSERT 0 1` command tag alongside the value.
    issued = int(
        _psql(
            green_leader,
            "WITH probe AS ("
            "  INSERT INTO bg_kv(k, v) VALUES ('u3-probe', 'x') "
            "  ON CONFLICT (k) DO UPDATE SET v = excluded.v RETURNING seq"
            ") SELECT seq FROM probe;",
        )
    )
    if issued <= blue_max:
        raise ContractFailure(
            f"U3 violated: green issued seq {issued}, blue had already issued up to {blue_max}"
        )
    console.print(f"U3 OK: green issued {issued} > blue max {blue_max}")


# Key prefixes the U2 ledger writes under: the two superuser bursts and the
# app-role writer that races the seal.
PRE_SEAL_PREFIXES: Final[tuple[str, ...]] = ("pre", "stream", "seal")


def _assert_drain_complete(green_leader: Node, acked: set[str]) -> None:
    """U2: every key blue acked before SEAL is present on green."""
    if not acked:
        raise ContractFailure("U2 check is vacuous: no pre-seal writes were acked")
    like = " OR ".join(f"k LIKE '{prefix}-%'" for prefix in PRE_SEAL_PREFIXES)
    present = set(
        _psql(
            green_leader,
            f"SELECT string_agg(k, E'\\n') FROM bg_kv WHERE {like};",
        ).splitlines()
    )
    missing = acked - present
    if missing:
        raise ContractFailure(
            f"U2 violated: {len(missing)} of {len(acked)} pre-seal acked writes "
            f"missing on green, e.g. {sorted(missing)[:5]}"
        )
    console.print(f"U2 OK: all {len(acked)} pre-seal acked writes present on green")


def _post(node: Node, path: str, body: dict[str, Any] | None = None) -> httpx.Response:
    return httpx.post(
        f"{_mgmt(node)}/api/v1/admin/cutover/{path}",
        headers=_headers(),
        json=body or {},
        timeout=60.0,
    )


class SealRaceWriter(threading.Thread):
    """App-role writes racing ARM and SEAL, recording only what the server acked.

    Connects as the app role because the seal fences that role: acks stop at
    the fence, so every recorded key carries an LSN at or before the sealed
    final LSN. A superuser writer would keep collecting acks past it and turn
    the U2 drain gate into a race.
    """

    def __init__(self, gateway_port: int) -> None:
        super().__init__(name="seal-race-writer", daemon=True)
        self._port = gateway_port
        # Not `_stop`: that is a Thread internal on CPython 3.12, and
        # rebinding it makes join() raise at teardown.
        self._stop_event = threading.Event()
        self.acked: list[str] = []
        self.errors = 0

    def run(self) -> None:
        i = 0
        while not self._stop_event.is_set():
            try:
                with psycopg.connect(
                    host="127.0.0.1",
                    port=self._port,
                    user=APP_ROLE,
                    dbname="postgres",
                    connect_timeout=3,
                ) as conn:
                    conn.autocommit = True
                    with conn.cursor() as cur:
                        while not self._stop_event.is_set():
                            key = f"seal-{i}"
                            cur.execute(
                                "INSERT INTO bg_kv(k, v) VALUES (%s, %s) "
                                "ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v",
                                (key, "race"),
                            )
                            self.acked.append(key)
                            i += 1
                            time.sleep(0.02)
            except (psycopg.Error, OSError):
                self.errors += 1
                time.sleep(0.2)

    def acked_now(self) -> set[str]:
        return set(self.acked)

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=10)


def _cutover(
    blue_leader: Node,
    green_leader: Node,
    blue: list[Node],
    seal_writer: SealRaceWriter | None = None,
) -> set[str]:
    """Run the cutover; returns the keys acked before the seal response arrived."""
    _post(blue_leader, "arm", {"target_cluster_id": GREEN_CLUSTER}).raise_for_status()

    # The server fences first and reads its own final LSN after; passing one
    # in from here would leave a window of acked writes past it.
    _post(blue_leader, "seal", {"app_roles": [APP_ROLE]}).raise_for_status()
    # The U2 boundary, taken the moment the seal response arrives: every key
    # acked before it must drain to green; a key acked later is not required.
    sealed_acked: set[str] = seal_writer.acked_now() if seal_writer is not None else set()

    status = _cutover_status(blue_leader)
    final_lsn = status.get("sealed_final_lsn")
    if not isinstance(final_lsn, int):
        raise ContractFailure(f"SEAL recorded no final LSN: {status}")
    if status.get("holds_client_write_authority"):
        raise ContractFailure("blue still reports write authority after SEAL")

    # The fence is the contract, not the gateway hold: prove the app role
    # cannot write through blue's internal port either.
    if _psql_allowed(blue_leader, "INSERT INTO bg_kv(k,v) VALUES ('fence-probe','x');", APP_ROLE):
        raise ContractFailure("U1: app role still writes to blue's internal port after SEAL")
    console.print(f"SEAL OK: final_lsn={final_lsn}, app role fenced on the internal port")
    _assert_ddl_frozen(blue_leader)

    _await_slot_confirms(blue_leader, final_lsn, timeout=180.0)
    _post(blue_leader, "drain-observed").raise_for_status()

    blue_max = _advance_sequences(green_leader, blue_leader)

    # The publication's scope is the operator's choice; the product creates
    # the reverse slot itself before green's fence lifts (U5).
    _psql(
        green_leader,
        """
        DO $$ BEGIN
          CREATE PUBLICATION bg_reverse FOR TABLE bg_kv;
        EXCEPTION WHEN duplicate_object THEN NULL; END $$;
        """,
    )

    _post(
        blue_leader,
        "transfer",
        {
            "target_cluster_id": GREEN_CLUSTER,
            "target_pg_addr": _pg_addr(green_leader),
        },
    ).raise_for_status()

    epoch = int(_cutover_status(blue_leader)["epoch"])
    _receive_authority(
        green_leader, epoch, BLUE_CLUSTER, blue, blue_leader, "bg_reverse", "bg_reverse_slot"
    )
    slot = _psql(
        green_leader,
        "SELECT slot_type FROM pg_replication_slots WHERE slot_name = 'bg_reverse_slot';",
    ).strip()
    if slot != "logical":
        raise ContractFailure(f"U5: green took authority without its reverse slot ({slot!r})")
    _assert_minority_cannot_hand_over(green_leader, epoch, blue)
    _assert_authority_is_green_only(blue, green_leader, epoch)
    _assert_no_sequence_collision(green_leader, blue_max)
    _assert_ddl_thawed(blue_leader, "TRANSFER")
    return sealed_acked


def _cutover_through_cli(blue_leader: Node, green_leader: Node, blue: list[Node]) -> set[str]:
    """Run the handoff with `pgbattery upgrade postgres --blue-green` while an
    app-role writer races it; returns every key that writer had acked.

    The command's own seal boundary is not visible from here, so the U2
    ledger is stricter than the endpoint path's: every acked key must reach
    green. Before the seal a write is drained; after it the fence refuses the
    app role until the transfer, after which the gateway relays it to green.
    """
    writer = SealRaceWriter(blue_leader.gateway_port)
    writer.start()
    try:
        await_until(
            lambda: True if writer.acked else None,
            budget=30.0,
            describe="the racing writer's first acked key",
        )
        _run_cli_cutover(blue_leader, green_leader)
    finally:
        writer.stop()
    acked = writer.acked_now()

    status = _cutover_status(blue_leader)
    if status.get("phase") != "transferred":
        raise ContractFailure(f"the CLI reported success but blue is not transferred: {status}")
    epoch = int(status["epoch"])
    slot = _psql(
        green_leader,
        f"SELECT slot_type FROM pg_replication_slots WHERE slot_name = '{PRODUCT_REVERSE}';",
    ).strip()
    if slot != "logical":
        raise ContractFailure(f"U5: green took authority without its reverse slot ({slot!r})")
    _assert_authority_is_green_only(blue, green_leader, epoch)
    blue_max = int(_psql(blue_leader, "SELECT COALESCE(max(seq), 0)::text FROM bg_kv;") or "0")
    _assert_no_sequence_collision(green_leader, blue_max)
    _assert_ddl_thawed(blue_leader, "TRANSFER")
    return acked


def _mgmt_addrs(nodes: list[Node]) -> list[str]:
    return [f"{n.ip}:{topology.MGMT_CONTAINER_PORT}" for n in nodes]


def _receive_authority(
    recipient: Node,
    epoch: int,
    donor_cluster: str,
    donors: list[Node],
    donor_leader: Node,
    reverse_publication: str,
    reverse_slot: str,
) -> None:
    """The recipient confirms the handoff against a majority of donor nodes.

    Not `accept_unverified_provenance`: that is the break-glass for an
    unreachable donor, and using it here would leave the verification path
    untested in the only case that runs it. The donor's final sequence values
    travel with the request so the recipient can refuse (U3) before its fence
    lifts; it ensures its own reverse slot (U5) in the same step.
    """
    r = _post(
        recipient,
        "receive-authority",
        {
            "epoch": epoch,
            "from_cluster_id": donor_cluster,
            "donor_mgmt_addrs": _mgmt_addrs(donors),
            "donor_sequences": _sequence_values(donor_leader),
            "reverse_publication": reverse_publication,
            "reverse_slot": reverse_slot,
        },
    )
    if not r.is_success:
        raise ContractFailure(f"receive-authority refused: {r.status_code} {r.text}")


def _assert_minority_cannot_hand_over(recipient: Node, epoch: int, donors: list[Node]) -> None:
    """U4: one donor node's word is not a committed handoff.

    Takes the server's full donor-quorum budget: a minority now is not proof
    that a majority will not arrive, so the recipient waits before refusing.
    """
    r = _post(
        recipient,
        "receive-authority",
        {
            "epoch": epoch + 1,
            "from_cluster_id": BLUE_CLUSTER,
            "donor_mgmt_addrs": _mgmt_addrs(donors[:1]),
        },
    )
    if r.status_code == 200:
        raise ContractFailure("U4 violated: the recipient took authority on one donor node's word")
    console.print(f"U4 OK: a single donor node cannot hand over ({r.status_code})")


def _assert_authority_is_green_only(blue: list[Node], green_leader: Node, epoch: int) -> None:
    """U1: exactly one cluster reports write authority, and it is green."""
    for n in blue:
        st = _cutover_status(n)
        if st.get("holds_client_write_authority"):
            raise ContractFailure(f"U1 violated: {n.service} still claims authority: {st}")
    gs = _cutover_status(green_leader)
    if not gs.get("holds_client_write_authority"):
        raise ContractFailure(f"green did not take authority: {gs}")
    if int(gs.get("epoch", 0)) != epoch:
        raise ContractFailure(f"green epoch {gs.get('epoch')} != blue's {epoch}")
    console.print(f"U1 OK: authority is green at epoch {epoch}; no blue node claims it")


def _assert_relay_wrote_nothing_local(before: int, after: int, relayed: int) -> None:
    """U1: with no reverse subscription wired, the relay adds nothing to blue.

    Probed before `_wire_reverse`: once the reverse stream runs, blue legally
    grows by exactly the relayed rows — the same number a dual-writing gateway
    would add, so a post-wiring bound can never fail.
    """
    if after != before:
        raise ContractFailure(
            f"U1 violated: blue's own database changed by {after - before} rows "
            f"behind {relayed} relayed writes with no reverse subscription wired"
        )


def _await_reverse_arrival(blue_leader: Node, relayed: set[str], timeout: float = 90.0) -> None:
    """The reverse stream is live: green's rows actually reach blue through it."""
    missing: set[str] = set(relayed)

    def arrived() -> bool | None:
        nonlocal missing
        present = set(
            _psql(
                blue_leader,
                "SELECT string_agg(k, E'\\n') FROM bg_kv WHERE k LIKE 'post-%';",
            ).splitlines()
        )
        missing = relayed - present
        return True if not missing else None

    try:
        await_until(arrived, budget=timeout, describe="the reverse stream to reach blue")
    except WaitTimeout as exc:
        raise ContractFailure(
            f"rollback unavailable: {len(missing)} relayed rows never reached blue "
            f"through the reverse stream, e.g. {sorted(missing)[:5]} ({exc})"
        ) from exc


def _wire_reverse(
    blue_leader: Node,
    green_leader: Node,
    publication: str = "bg_reverse",
    slot: str = "bg_reverse_slot",
) -> None:
    green_conn = (
        f"host={green_leader.ip} port={topology.PG_INTERNAL_PORT} user={SUB_OWNER} dbname=postgres"
    )
    _psql(
        blue_leader,
        f"""
        DO $$ BEGIN
          CREATE SUBSCRIPTION bg_reverse_sub
            CONNECTION '{green_conn}'
            PUBLICATION {publication}
            WITH (copy_data = false, create_slot = false,
                  slot_name = '{slot}');
        EXCEPTION WHEN duplicate_object THEN NULL; END $$;
        """,
    )
    # Blue's forward stream if it takes authority back: retired when it does.
    _psql(blue_leader, f"COMMENT ON SUBSCRIPTION bg_reverse_sub IS '{FORWARD_MARKER}';")


def _rollback_available(blue_leader: Node) -> bool:
    st = _psql(
        blue_leader,
        "SELECT count(*)::text FROM pg_stat_subscription "
        "WHERE subname = 'bg_reverse_sub' AND pid IS NOT NULL;",
    )
    return st == "1"


def _write_burst(gateway_port: int, n: int, prefix: str, user: str = SUB_OWNER) -> set[str]:
    """Write `n` rows, returning only the keys the server acked."""
    acked: set[str] = set()
    with psycopg.connect(
        host="127.0.0.1",
        port=gateway_port,
        user=user,
        dbname="postgres",
        connect_timeout=5,
    ) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            for i in range(n):
                key = f"{prefix}-{i}"
                cur.execute(
                    "INSERT INTO bg_kv(k, v) VALUES (%s, %s) "
                    "ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v",
                    (key, f"v-{i}"),
                )
                acked.add(key)
    return acked


def _run_prober() -> None:
    """U1 across all six internal ports, connected as the app role."""
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    result = ARTIFACT_DIR / "result.json"
    proc = subprocess.run(
        [
            "./testing/dual_writability_prober.py",
            "--topology",
            "bluegreen",
            "--duration",
            "15",
            "--user",
            APP_ROLE,
            # A run where nothing ever accepts is not evidence that at most
            # one node did.
            "--min-single-acceptance-rate",
            "0.5",
            "--json",
            str(result),
        ],
        cwd=PROJECT_ROOT,
        check=False,
        env={**os.environ},
    )
    if proc.returncode != 0:
        detail = result.read_text() if result.exists() else "no result file"
        raise ContractFailure(f"U1 prober rc={proc.returncode}: {detail}")
    console.print("U1 prober PASS across six ports as the app role")


def _hold_to_spec(readers: dict[str, EventReader], voters: int) -> None:
    """Hold what both clusters recorded of this run to `cutover_authority`."""
    for cluster, reader in readers.items():
        reader.stop()
        reader.dump(TRACE_DIR / f"{cluster}.json")
    problems = judge(
        console,
        "Trace against cutover_authority",
        trace_cutover.Handoff({cluster: r.trace() for cluster, r in readers.items()}),
        tc.Bounds(fp.read_system_timings().promotion_holddown_ms, voters),
        trace_cutover.RULES,
        trace_cutover.check,
        trace_cutover.DRIFTS,
    )
    if problems:
        raise ContractFailure(f"the run departs from cutover_authority: {problems}")


def _kill_and_await_down(node: Node, budget: float = 30.0) -> None:
    """Kill a container and confirm the fault's effect: it is not running."""
    _compose("kill", node.service, check=True)

    def down() -> bool | None:
        state = _compose("ps", "-a", "--format", "{{.Service}} {{.State}}").stdout
        for line in state.splitlines():
            service, _, status = line.partition(" ")
            if service == node.service and status.strip().startswith("running"):
                return None
        return True

    try:
        await_until(down, budget=budget, describe=f"{node.service} to be down after the kill")
    except WaitTimeout as exc:
        raise ContractFailure(f"the kill did not land: {exc}") from exc


def _await_survivor_leader(nodes: list[Node], dead: Node, budget: float = 90.0) -> Node:
    """The survivors' own view has moved past the killed leader."""
    survivors = [n for n in nodes if n.service != dead.service]

    def elected() -> Node | None:
        for n in survivors:
            try:
                r = httpx.get(f"{_mgmt(n)}/api/v1/cluster/leader", timeout=2.0)
            except httpx.HTTPError:
                continue
            if r.status_code != 200:
                continue
            lid = r.json().get("leader_id")
            if lid is None or int(lid) == dead.node_id:
                continue
            for cand in survivors:
                if cand.node_id == int(lid):
                    return cand
        return None

    try:
        return await_until(
            elected,
            budget=budget,
            describe=f"a leader among the survivors of {dead.service}",
        )
    except WaitTimeout as exc:
        raise ContractFailure(f"no survivor took over after {dead.service} died: {exc}") from exc


def _assert_green_stays_fenced(green_leader: Node, window_sec: float, why: str) -> None:
    """U4: green refuses app-role writes across the whole window.

    Elapsed time is the point here: green must not take authority on its own
    at any moment while the donor is down, so this probes continuously
    instead of once after a blind sleep.
    """
    deadline = time.monotonic() + window_sec
    probes = 0
    while time.monotonic() < deadline:
        if _psql_allowed(
            green_leader,
            "INSERT INTO bg_kv(k, v) VALUES ('chaos', 'x') "
            "ON CONFLICT (k) DO UPDATE SET v = excluded.v;",
            APP_ROLE,
        ):
            raise ContractFailure(f"U4 violated: green accepted an app-role write {why}")
        probes += 1
        time.sleep(1.0)
    console.print(f"green refused {probes} app-role writes over {window_sec:g}s {why}")


def _chaos_arm_seal(blue_leader: Node, green_leader: Node, blue: list[Node]) -> None:
    _post(blue_leader, "arm", {"target_cluster_id": GREEN_CLUSTER}).raise_for_status()
    _kill_and_await_down(blue_leader)
    survivor = _await_survivor_leader(blue, dead=blue_leader)
    _assert_green_stays_fenced(green_leader, 10.0, "with blue's leader dead after ARM")
    console.print(f"chaos arm-seal OK: kill landed, {survivor.service} took blue, green read-only")


def _chaos_seal_transfer(blue_leader: Node, green_leader: Node, blue: list[Node]) -> None:
    _post(blue_leader, "arm", {"target_cluster_id": GREEN_CLUSTER}).raise_for_status()
    _post(blue_leader, "seal", {"app_roles": [APP_ROLE]}).raise_for_status()
    _kill_and_await_down(blue_leader)
    survivor = _await_survivor_leader(blue, dead=blue_leader)
    _assert_green_stays_fenced(green_leader, 10.0, "with blue's leader dead after SEAL")
    console.print(
        f"chaos seal-transfer OK: kill landed, {survivor.service} took blue, green read-only"
    )


def _chaos_mid_drain(blue_leader: Node, green_leader: Node, _blue: list[Node]) -> None:
    _post(blue_leader, "arm", {"target_cluster_id": GREEN_CLUSTER}).raise_for_status()
    _post(blue_leader, "seal", {"app_roles": [APP_ROLE]}).raise_for_status()
    _assert_ddl_frozen(blue_leader)
    _kill_and_await_down(green_leader)
    r = _post(blue_leader, "abort")
    r.raise_for_status()
    st = _cutover_status(blue_leader)
    if st.get("phase") != "aborted":
        raise ContractFailure(f"abort did not unseal blue: {st}")
    if not st.get("holds_client_write_authority"):
        raise ContractFailure(f"blue did not reclaim authority after abort: {st}")
    if int(st.get("epoch", 0)) < 1:
        raise ContractFailure(f"abort must unseal into a new epoch: {st}")

    def unsealed() -> bool | None:
        allowed = _psql_allowed(
            blue_leader,
            "INSERT INTO bg_kv(k, v) VALUES ('unsealed', 'x') "
            "ON CONFLICT (k) DO UPDATE SET v = excluded.v;",
            APP_ROLE,
        )
        return True if allowed else None

    try:
        await_until(unsealed, budget=60.0, describe="blue to accept app-role writes again")
    except WaitTimeout as exc:
        raise ContractFailure(
            f"abort reported success but blue never accepted a write again: {exc}"
        ) from exc
    _assert_ddl_thawed(blue_leader, "ABORT")
    console.print(
        f"chaos mid-drain OK: green's leader confirmed dead, blue unsealed, epoch {st['epoch']}"
    )


def _voter_ids(node: Node) -> list[int]:
    """Raft voters as `node` sees them. Learners cannot carry a quorum."""
    r = httpx.get(f"{_mgmt(node)}/api/v1/cluster/members", timeout=10.0)
    r.raise_for_status()
    members = r.json().get("members") or []
    return [int(m["node_id"]) for m in members if str(m.get("role", "")).lower() == "voter"]


def _assert_three_voters(node: Node) -> None:
    """Stopping two only removes quorum if all three are voters, not learners."""
    voters = _voter_ids(node)
    if len(voters) != 3:
        raise ContractFailure(
            f"blue has {len(voters)} voters {voters}, not 3; stopping two would "
            "not remove quorum and the case cannot test what it claims"
        )


def _assert_stopped(nodes: list[Node]) -> None:
    """With the containers confirmed down, no majority can ack and timing is moot."""
    for n in nodes:
        state = _compose("ps", "-a", "--format", "{{.Service}} {{.State}}").stdout
        for line in state.splitlines():
            service, _, status = line.partition(" ")
            if service == n.service and status.strip().startswith("running"):
                raise ContractFailure(f"{n.service} still running after compose stop: {status}")


def _chaos_blue_quorum(blue_leader: Node, green_leader: Node, blue: list[Node]) -> None:
    _post(blue_leader, "arm", {"target_cluster_id": GREEN_CLUSTER}).raise_for_status()
    _post(blue_leader, "seal", {"app_roles": [APP_ROLE]}).raise_for_status()
    followers = [n for n in blue if n.service != blue_leader.service]
    _assert_three_voters(blue_leader)
    stopped = followers[:2]
    for f in stopped:
        _compose("stop", f.service, check=True)
    _assert_stopped(stopped)

    body = {
        "target_cluster_id": GREEN_CLUSTER,
        "target_pg_addr": _pg_addr(green_leader),
        "accept_write_loss": True,
    }
    # Fail-closed has two shapes without quorum, both acceptable: a bounded
    # refusal once the leader's lease projection has noticed the loss, or the
    # request blocking until it gives up — the transfer commits to blue's log,
    # so a blocked call has granted nothing. A 200 is the only failure: it
    # would mean authority moved without a committed entry.
    try:
        r = _post(blue_leader, "force-transfer", body)
        if r.status_code == 200:
            raise ContractFailure(
                "force-transfer succeeded without blue quorum: it commits to blue's "
                "log, so it must fail closed until quorum returns"
            )
        outcome = f"refused ({r.status_code})"
    except (httpx.ReadTimeout, httpx.ConnectError, httpx.RemoteProtocolError):
        outcome = "blocked, granting nothing"
    if _psql_allowed(green_leader, "INSERT INTO bg_kv(k,v) VALUES ('chaos','x');", APP_ROLE):
        raise ContractFailure("U4 violated: green wrote while blue had no quorum")
    console.print(f"chaos blue-quorum: force-transfer failed closed ({outcome}), green read-only")

    for f in followers[:2]:
        _compose("start", f.service)
    # Quorum loss made the lone node step down; when the two followers return,
    # the election may seat a different blue node, so re-resolve the leader
    # each round. The forced transfer that blocked without quorum appended to
    # the leader's log, so it commits once quorum returns — the contract is
    # that the forced transfer completes, not that a fresh call returns 200.
    # Check the committed state first; a fresh transfer is out-of-phase (409)
    # once the original has landed. Fire one only while still not transferred,
    # to drive the case where nothing was appended.
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            leader = _leader_node(blue)
        except TimeoutError:
            time.sleep(3)
            continue
        st = _cutover_status(leader)
        if st.get("transfer_forced") and st.get("phase") == "transferred":
            console.print("chaos blue-quorum OK: forced transfer recorded, write loss accepted")
            return
        _post(leader, "force-transfer", body)
        time.sleep(3)
    raise ContractFailure("force-transfer never completed after quorum returned")


CHAOS: Final[dict[str, Callable[[Node, Node, list[Node]], None]]] = {
    "arm-seal": _chaos_arm_seal,
    "seal-transfer": _chaos_seal_transfer,
    "mid-drain": _chaos_mid_drain,
    "blue-quorum": _chaos_blue_quorum,
}


def _rollback_drill(
    blue_leader: Node, green_leader: Node, blue: list[Node], green: list[Node]
) -> None:
    """U5: reverse the protocol, green -> blue, and prove the window held."""
    green_acked = _write_burst(green_leader.gateway_port, 5, "rb")

    _post(green_leader, "arm", {"target_cluster_id": BLUE_CLUSTER}).raise_for_status()
    _post(green_leader, "seal", {"app_roles": [APP_ROLE]}).raise_for_status()
    st = _cutover_status(green_leader)
    final_lsn = st.get("sealed_final_lsn")
    if not isinstance(final_lsn, int):
        raise ContractFailure(f"reverse SEAL recorded no final LSN: {st}")

    _await_slot_confirms(green_leader, final_lsn, timeout=120.0, slot="bg_reverse_slot")
    _post(green_leader, "drain-observed").raise_for_status()
    # Green issued sequence values blue never saw; blue must clear them
    # before it takes writes again (U3 in the reverse direction).
    _advance_sequences(blue_leader, green_leader)
    _post(
        green_leader,
        "transfer",
        {
            "target_cluster_id": BLUE_CLUSTER,
            "target_pg_addr": _pg_addr(blue_leader),
        },
    ).raise_for_status()
    epoch = int(_cutover_status(green_leader)["epoch"])
    # Green retired the original forward stream when it took authority, so
    # blue names a fresh slot on its publication for any later cutover.
    _receive_authority(blue_leader, epoch, GREEN_CLUSTER, green, green_leader, "bg_pub", "bg_sub")
    _assert_no_apply_errors(blue_leader, green_leader)
    leftover = _psql(
        blue_leader,
        "SELECT coalesce(string_agg(subname, ','), '') FROM pg_subscription;",
    )
    if leftover:
        raise ContractFailure(f"blue took authority back still applying from green: {leftover}")

    present = set(
        _psql(
            blue_leader,
            "SELECT string_agg(k, E'\\n') FROM bg_kv WHERE k LIKE 'rb-%';",
        ).splitlines()
    )
    missing = green_acked - present
    if missing:
        raise ContractFailure(
            f"U5 violated: {len(missing)} writes green acked never reached blue: {sorted(missing)}"
        )
    gs = _cutover_status(green_leader)
    if gs.get("holds_client_write_authority"):
        raise ContractFailure(f"U1 violated: green kept authority after rollback: {gs}")
    holders = [n.service for n in blue if _cutover_status(n).get("holds_client_write_authority")]
    if len(holders) != len(blue):
        raise ContractFailure(
            f"U1 violated: only {holders} of {[n.service for n in blue]} took authority back"
        )
    console.print(
        f"rollback drill OK: all {len(green_acked)} green writes on blue, authority back at {epoch}"
    )


@app.command()
def main(
    chaos: str | None = typer.Option(None, help=" | ".join(CHAOS)),
    rollback_drill: bool = typer.Option(False, "--rollback-drill"),
    via_cli: bool = typer.Option(
        False,
        "--via-cli",
        help="Seed green with the product's seed endpoint and hand off with "
        "`pgbattery upgrade postgres --blue-green`, instead of driving each step from here",
    ),
    no_up: bool = typer.Option(False, "--no-up", help="Skip docker compose up"),
    from_major: int = typer.Option(18, help="PostgreSQL major of the blue cluster"),
    to_major: int = typer.Option(19, help="PostgreSQL major of the green cluster"),
) -> None:
    if chaos is not None and chaos not in CHAOS:
        raise SystemExit(f"unknown --chaos {chaos!r}; expected one of {sorted(CHAOS)}")
    if via_cli and (chaos is not None or rollback_drill):
        raise SystemExit("--via-cli runs the forward handoff alone")

    os.environ["COMPOSE_FILE"] = "docker-compose.bluegreen.yml"
    # Compose builds the image from these two.
    os.environ["PG_OLD_MAJOR"] = str(from_major)
    os.environ["PG_MAJOR"] = str(to_major)
    if not no_up:
        _compose("down", "-v", "--remove-orphans")
        _compose("up", "-d", "--remove-orphans", check=True)

    topo = load()
    blue, green = _blue_green(topo)
    console.print(f"topology: blue={[n.service for n in blue]} green={[n.service for n in green]}")

    # Each cluster settles on its own: a leader alone races the joins, and a
    # one-voter blue cannot lose the quorum the chaos cases take away.
    blue_leader = settle.await_settled(blue)
    green_leader = settle.await_settled(green)

    bm, gm = _major(blue_leader), _major(green_leader)
    if (bm, gm) != (from_major, to_major):
        raise SystemExit(
            f"anti-vacuity: expected blue@{from_major} green@{to_major}, got blue@{bm} green@{gm}"
        )
    console.print(f"leaders: blue={blue_leader.service}@{bm} green={green_leader.service}@{gm}")

    _setup_schema(blue_leader)
    acked = _write_burst(blue_leader.gateway_port, 20, "pre")
    if via_cli:
        _create_green_role(green_leader)
        _assert_arm_refused_without_authority(green_leader)
        _seed_through_product(blue_leader, green_leader)
        # The seed's restore granted the app role its privileges; the fence
        # must refuse them the moment the seed answers, with no window for a
        # direct writer before a later reconcile.
        _assert_green_boot_fenced(green_leader, budget=0.0)
        _await_initial_copy(green_leader)
    else:
        _setup_green_schema(green_leader)
        # Green must refuse client writes before any cutover entry exists: a
        # second Raft group electing itself into authority is the failure
        # this whole track is built to prevent.
        _assert_green_boot_fenced(green_leader)
        _assert_arm_refused_without_authority(green_leader)
        _seed_logical(blue_leader, green_leader)
    acked |= _write_burst(blue_leader.gateway_port, 30, "stream")

    if chaos:
        CHAOS[chaos](blue_leader, green_leader, blue)
        console.print(f"chaos={chaos} passed")
        return

    readers = {
        BLUE_CLUSTER: EventReader(blue, _token()),
        GREEN_CLUSTER: EventReader(green, _token()),
    }
    for reader in readers.values():
        reader.start()

    if via_cli:
        raced = _cutover_through_cli(blue_leader, green_leader, blue)
        if not raced:
            raise ContractFailure("U2 is vacuous: the racing writer had no acked key")
        console.print(f"CLI race: {len(raced)} app-role keys acked across the handoff")
        _assert_drain_complete(green_leader, acked | raced)
        reverse_publication, reverse_slot = PRODUCT_REVERSE, PRODUCT_REVERSE
    else:
        # A writer keeps writing as the app role through ARM and SEAL, so the
        # U2 ledger includes keys acked at the seal boundary, not only a burst
        # that finished long before it.
        seal_writer = SealRaceWriter(blue_leader.gateway_port)
        seal_writer.start()
        try:
            await_until(
                lambda: True if seal_writer.acked else None,
                budget=30.0,
                describe="the seal-race writer's first acked key",
            )
            sealed_acked = _cutover(blue_leader, green_leader, blue, seal_writer)
        finally:
            seal_writer.stop()
        if not sealed_acked:
            raise ContractFailure(
                "U2 seal race is vacuous: the app-role writer had no acked key "
                "by the time the seal response arrived"
            )
        console.print(
            f"seal race: {len(sealed_acked)} app-role keys acked before the seal response"
        )
        _assert_drain_complete(green_leader, acked | sealed_acked)
        reverse_publication, reverse_slot = "bg_reverse", "bg_reverse_slot"

    status = _cutover_status(blue_leader)
    console.print("cutover status:", json.dumps(status, indent=2))
    if status.get("phase") != "transferred":
        raise ContractFailure(f"expected transferred, got {status}")

    # Blue's gateway is a relay now: these writes must land on green, and
    # blue's own database must not grow at all behind them. This runs before
    # reverse wiring, where zero growth is the only legal answer.
    blue_rows_before = int(_psql(blue_leader, "SELECT count(*)::text FROM bg_kv;"))
    relayed = _write_burst(blue_leader.gateway_port, 10, "post")
    # A follower's gateway relays too: its backend is green, never its own
    # leader, and a staleness check against the leader severed every batch.
    blue_follower = next(n for n in blue if n.service != blue_leader.service)
    try:
        relayed |= _write_burst(blue_follower.gateway_port, 10, "post-f")
    except psycopg.Error as exc:
        raise ContractFailure(
            f"blue follower {blue_follower.service}'s gateway did not relay: {exc}"
        ) from exc
    on_green = int(_psql(green_leader, "SELECT count(*)::text FROM bg_kv WHERE k LIKE 'post-%';"))
    if on_green != len(relayed):
        raise ContractFailure(
            f"blue's gateway relayed {on_green} of {len(relayed)} writes to green"
        )
    blue_rows_after = int(_psql(blue_leader, "SELECT count(*)::text FROM bg_kv;"))
    _assert_relay_wrote_nothing_local(blue_rows_before, blue_rows_after, len(relayed))
    console.print(f"relay OK: {on_green} writes through blue's gateway landed on green only")

    _wire_reverse(blue_leader, green_leader, reverse_publication, reverse_slot)
    if not _rollback_available(blue_leader):
        raise ContractFailure("reverse subscription not active — rollback unavailable")
    _await_reverse_arrival(blue_leader, relayed)
    _assert_no_apply_errors(blue_leader, green_leader)
    console.print("reverse stream OK: green's rows reach blue, and nothing loops back")

    if rollback_drill:
        _rollback_drill(blue_leader, green_leader, blue, green)

    _run_prober()
    _hold_to_spec(readers, voters=len(blue))
    console.print("bluegreen cutover e2e OK")


if __name__ == "__main__":
    app()
