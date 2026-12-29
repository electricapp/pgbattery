#!/usr/bin/env -S uv run --project testing python
"""Nodes that are all started with `pgbattery run` found one cluster, and one only.

With one of three missing nobody may found it, however long the other two wait:
the missing one may have the data. Once it is there, they are a cluster of three
voters. Then the founder loses its disks while the others are down. Started by
itself it has to wait, and once they are back it has to be a member of the same
cluster again, with its rows and its lineage.

Run with:
    ./testing/one_command.py
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from typing import Final

import httpx
import psycopg
import typer
from pydantic import BaseModel, ValidationError
from rich.console import Console

import fault_primitives as fp
import settle
from topology import REPO_ROOT, Node, active_compose_file, load
from waiting import await_until

OVERLAY: Final[str] = "docker-compose.one-command.yml"
COMPOSE_TIMEOUT_S: Final[float] = 300.0
STATE_TIMEOUT_S: Final[float] = 300.0
"""Ends a hang."""
ROWS: Final[int] = 100
GOES_ON_ASKING: Final[str] = "no peer lists it"
"""Said by a node that has asked all its peers many times over."""

console = Console()
app = typer.Typer(add_completion=False, help="One command founds one cluster.")


class Blank(BaseModel):
    """What a node says that is in no cluster yet."""

    node_id: int
    founder: int


class Identity(BaseModel):
    cluster_lineage: int | None


class WrongCluster(RuntimeError):
    """There is a cluster too many, or one too few."""


def compose(arguments: str) -> str:
    done = fp.run(f"docker compose {arguments}", COMPOSE_TIMEOUT_S)
    if not done.ok:
        raise WrongCluster(f"docker compose {arguments}: {done.output.strip()}")
    return done.output


def says_blank(node: Node) -> Blank | None:
    try:
        said = httpx.get(f"http://127.0.0.1:{node.mgmt_port}/api/v1/cluster/blank", timeout=3.0)
        return Blank.model_validate_json(said.content) if said.is_success else None
    except (httpx.HTTPError, ValidationError):
        return None


def lineage(node: Node) -> int:
    said = httpx.get(f"http://127.0.0.1:{node.mgmt_port}/api/v1/cluster/identity", timeout=5.0)
    found = Identity.model_validate_json(said.raise_for_status().content).cluster_lineage
    if found is None:
        raise WrongCluster(f"{node.service} names no lineage")
    return found


def founds_nothing(waiting: Sequence[Node], founder: Node) -> None:
    """Each of `waiting` has asked for long, and is in no cluster still."""
    for node in waiting:
        await_until(
            lambda node=node: (  # type: ignore[misc]
                True if GOES_ON_ASKING in compose(f"logs --no-color {node.service}") else None
            ),
            budget=STATE_TIMEOUT_S,
            describe=f"{node.service} to have asked its peers for long",
        )
        said = says_blank(node)
        if said != Blank(node_id=node.node_id, founder=founder.node_id):
            raise WrongCluster(f"{node.service} should wait for its peers, and says {said}")
    console.print(f"{[node.service for node in waiting]} wait, and found nothing")


def write_rows(node: Node) -> None:
    with connect(node) as conn:
        conn.execute(f"CREATE TABLE kept AS SELECT generate_series(1, {ROWS}) AS id")


def count_rows(node: Node) -> int:
    with connect(node) as conn:
        found = conn.execute("SELECT count(*) FROM kept").fetchone()
    return int(found[0]) if found else 0


def connect(node: Node) -> psycopg.Connection:
    return psycopg.connect(
        host="127.0.0.1",
        port=node.gateway_port,
        user="postgres",
        dbname="postgres",
        connect_timeout=5,
        autocommit=True,
    )


def lose_disks(node: Node) -> None:
    compose(f"rm --stop --force {node.service}")
    volume = f"{fp.compose_project()}_{node.service}_state"
    gone = fp.run(f"docker volume rm {volume}", COMPOSE_TIMEOUT_S)
    if not gone.ok:
        raise WrongCluster(f"could not remove {volume}: {gone.output.strip()}")


@app.command()
def main() -> None:
    nodes = load().voters
    founder, *others = sorted(nodes, key=lambda node: node.node_id)
    layers = [str(active_compose_file()), str(REPO_ROOT / OVERLAY)]
    os.environ["COMPOSE_FILE"] = os.pathsep.join(layers)
    os.environ["COMPOSE_PATH_SEPARATOR"] = os.pathsep
    start = "up -d --no-build --no-deps"

    compose("down --volumes --remove-orphans")
    *present, last = others
    compose(f"{start} {founder.service} {' '.join(node.service for node in present)}")
    founds_nothing([founder, *present], founder)
    compose(f"{start} {last.service}")
    leader = settle.await_settled(nodes)
    console.print(f"with {last.service} they are a cluster of {len(nodes)} voters")

    write_rows(leader)
    before = lineage(leader)
    compose("stop")
    lose_disks(founder)
    compose(f"{start} {founder.service}")
    founds_nothing([founder], founder)
    compose(f"start {' '.join(node.service for node in others)}")
    leader = settle.await_settled(nodes)
    after = (count_rows(leader), lineage(founder))
    if after != (ROWS, before):
        raise WrongCluster(f"{ROWS} rows of lineage {before} became {after}")
    console.print(f"{founder.service} lost its disks, and is back in the same cluster")


if __name__ == "__main__":
    app()
