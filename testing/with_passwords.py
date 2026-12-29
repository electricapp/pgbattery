#!/usr/bin/env -S uv run --project testing python
"""A cluster changes from `trust` to passwords, and fails over with them.

The change is the one docs/DEPLOYMENT.md tells an operator to make: a password
for every role, then one node after another restarted with `scram`, the leader
last. From then on nobody gets in without a password, by any way in. A leader
that is killed is replaced, a session that was idle on it ends with SQLSTATE
08006 instead of waiting, its client logs in again and finds every acknowledged
row, and the killed node comes back as a standby.

Run with:
    ./testing/with_passwords.py
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Sequence
from typing import Final

import psycopg
import typer
from rich.console import Console

import fault_primitives as fp
import settle
from topology import PG_CONTAINER_PORT, REPO_ROOT, Node, active_compose_file, load
from waiting import await_until

OVERLAY: Final[str] = "docker-compose.passwords.yml"
COMPOSE_TIMEOUT_S: Final[float] = 300.0
STATE_TIMEOUT_S: Final[float] = 120.0
"""Ends a hang."""
ROLE: Final[str] = "app"
SOCKET_DIR: Final[str] = "/var/run/postgresql"
NO_PASSWORD: Final[str] = "no password supplied"
WRONG_PASSWORD: Final[str] = "password authentication failed"

console = Console()
app = typer.Typer(add_completion=False, help="From trust to passwords, and through a failover.")


class PasswordFailure(RuntimeError):
    """Somebody got in without a password, or somebody with one did not."""


def compose(arguments: str) -> None:
    done = fp.run(f"docker compose {arguments}", COMPOSE_TIMEOUT_S)
    if not done.ok:
        raise PasswordFailure(f"docker compose {arguments}: {done.output.strip()}")


def ways_in(node: Node) -> dict[str, str]:
    """Every way to `node`'s PostgreSQL from inside its container, as psql's
    options. The gateway is one: it connects from this host itself."""
    internal = f"-p {fp.PG_INTERNAL_PORT}"
    return {
        "the network": f"-h {node.ip} {internal}",
        "this host": f"-h 127.0.0.1 {internal}",
        "the socket": f"-h {SOCKET_DIR} {internal}",
        "the gateway": f"-h 127.0.0.1 -p {PG_CONTAINER_PORT}",
    }


def login(way: str, password: str | None) -> str:
    """A login as the superuser that does without the node's password file."""
    given = f"PGPASSWORD={password} " if password else ""
    return f"PGPASSFILE=/nowhere {given}psql -w {way} -U postgres -d postgres -tAc 'SELECT 1' 2>&1"


def lets_nobody_in(nodes: Sequence[Node], password: str) -> None:
    for node in nodes:
        for name, way in ways_in(node).items():
            for tried, refusal in ((None, NO_PASSWORD), ("a-guess", WRONG_PASSWORD)):
                said = fp.exec_in(node.service, login(way, tried))
                if said.ok or refusal not in said.output:
                    raise PasswordFailure(
                        f"{node.service} through {name} with {tried}: {said.output.strip()}"
                    )
            said = fp.exec_in(node.service, login(way, password))
            if not said.ok:
                raise PasswordFailure(f"{node.service} through {name}: {said.output.strip()}")
    console.print("nobody gets in without the password, and with it by every way")


def connect(node: Node, user: str, password: str | None) -> psycopg.Connection:
    """Through `node`'s gateway."""
    return psycopg.connect(
        host="127.0.0.1",
        port=node.gateway_port,
        user=user,
        password=password,
        dbname="postgres",
        connect_timeout=5,
        autocommit=True,
    )


def change_to_passwords(nodes: Sequence[Node], superuser: str, role: str) -> None:
    leader = settle.await_settled(nodes)
    with connect(leader, "postgres", None) as conn:
        # Neither statement takes a parameter. Both passwords are plain hex.
        conn.execute(f"ALTER ROLE postgres PASSWORD '{superuser}'")
        conn.execute(f"CREATE ROLE {ROLE} LOGIN PASSWORD '{role}'")
        conn.execute(f"CREATE TABLE kept (id int PRIMARY KEY); GRANT ALL ON kept TO {ROLE}")

    os.environ["SUPERUSER_PASSWORD"] = superuser
    layers = [str(active_compose_file()), str(REPO_ROOT / OVERLAY)]
    os.environ["COMPOSE_FILE"] = os.pathsep.join(layers)
    os.environ["COMPOSE_PATH_SEPARATOR"] = os.pathsep
    for node in [*(node for node in nodes if node is not leader), leader]:
        compose(f"up -d --no-build --no-deps {node.service}")
        settle.await_settled(nodes)
        console.print(f"{node.service} runs with passwords")


def fail_over(nodes: Sequence[Node], role: str) -> None:
    before = settle.await_settled(nodes)
    beside = next(node for node in nodes if node is not before)
    with connect(before, ROLE, role) as conn:
        conn.execute("INSERT INTO kept SELECT generate_series(1, 100)")
    idle = connect(beside, ROLE, role)
    idle.execute("SELECT 1")
    # What reaches a session between two queries is a notice to libpq.
    told: list[str | None] = []
    idle.add_notice_handler(lambda notice: told.append(notice.sqlstate))

    compose(f"kill -s SIGKILL {before.service}")
    console.print(f"{before.service}, the leader, was killed under an idle session")

    def ended() -> bool | None:
        try:
            idle.execute("SELECT 1")
        except psycopg.OperationalError as error:
            told.append(error.sqlstate)
            return True
        return None

    await_until(ended, budget=STATE_TIMEOUT_S, describe="the idle session's end")
    if "08006" not in told:
        raise PasswordFailure(f"the idle session was told {told}, not SQLSTATE 08006")

    def rows() -> int | None:
        try:
            with connect(beside, ROLE, role) as conn:
                conn.execute("INSERT INTO kept VALUES (101) ON CONFLICT DO NOTHING")
                found = conn.execute("SELECT count(*) FROM kept").fetchone()
        except psycopg.OperationalError:
            return None
        return int(found[0]) if found else None

    kept = await_until(rows, budget=STATE_TIMEOUT_S, describe="a login at the new leader")
    if kept != 101:
        raise PasswordFailure(f"{kept} rows of 101 after the failover")
    console.print("  its client was told, logged in again, and found every row")

    compose(f"start {before.service}")
    after = settle.await_settled(nodes)
    if after is before:
        raise PasswordFailure(f"{before.service} leads again: nobody took over from it")
    console.print(f"  {before.service} is back as a standby of {after.service}")


@app.command()
def main() -> None:
    nodes = load().voters
    superuser, role = secrets.token_hex(16), secrets.token_hex(16)
    change_to_passwords(nodes, superuser, role)
    lets_nobody_in(nodes, superuser)
    fail_over(nodes, role)
    lets_nobody_in(nodes, superuser)


if __name__ == "__main__":
    app()
