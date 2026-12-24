#!/usr/bin/env -S uv run --project testing python
"""Hold a real failover's trace to `lease_fencing`, `clearance`,
`timeline_verification` and `read_lease`.

Every node records the transitions the specs model (`SpecEvent`). This case
reads them from each node's `/debug/events` for the whole run, cuts the
leader's Raft port both ways so the cluster elects past a deposed leader that
is still running, heals it so that leader follows the new one, and checks the
merged trace with `trace_check`, `trace_timeline` and `trace_lease`:

  - no rule is violated
  - every rule decided at least one instance, so none passed by looking away
  - every drift, written into a copy of this trace, trips the rule it targets
    and no rule it does not name

A rule that would need an evicted event reports it unverifiable, never
violated. The raw events land in `testing/artifacts/trace-validation/`.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Final

import httpx
import typer
from rich.console import Console

import api_models
import fault_primitives as fp
import settle
import trace_check as tc
import trace_lease
import trace_timeline
from topology import Node, load
from trace_run import EventReader, judge
from waiting import await_until

app = typer.Typer(add_completion=False)
console = Console()

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parent.parent
ARTIFACT_DIR: Final[Path] = PROJECT_ROOT / "testing" / "artifacts" / "trace-validation"
# An election past the partitioned leader, its hold-down, and the open.
PARTITION_BUDGET_S: Final[float] = 90.0
FOLLOWERS_METRIC: Final[str] = "pgbattery_healthy_replicas"


class TraceValidationError(RuntimeError):
    """The run could not be carried out as specified."""


def leader_seen_by(node: Node) -> int | None:
    try:
        r = httpx.get(f"http://127.0.0.1:{node.mgmt_port}/api/v1/cluster/leader", timeout=2.0)
    except httpx.HTTPError:
        return None
    if r.status_code != 200:
        return None
    info = api_models.parse_or_none(api_models.LeaderInfo, r.text)
    return None if info is None else info.leader_id


def failover(reader: EventReader, nodes: list[Node]) -> Node:
    """Cut the leader's Raft port both ways until another node leads and opens."""
    leader = settle.await_settled(nodes)
    peers = [n for n in nodes if n.node_id != leader.node_id]
    if unread := [n.service for n in nodes if reader.seq(n) == 0]:
        raise TraceValidationError(f"no events read from {unread} before the fault")
    marks = {p.node_id: reader.seq(p) for p in peers}
    console.print(f"leader {leader.service}; cutting its Raft port both ways")
    with fp.partition_channel_both_ways(
        leader.service, [p.service for p in peers], fp.Channel.RAFT
    ):
        deadline = time.monotonic() + PARTITION_BUDGET_S
        new_leader: Node | None = None
        while new_leader is None:
            if time.monotonic() >= deadline:
                raise TraceValidationError(
                    f"no leader other than {leader.service} within {PARTITION_BUDGET_S:g}s"
                )
            views = {leader_seen_by(p) for p in peers}
            new_leader = next((n for n in peers if views == {n.node_id}), None)
            time.sleep(0.2)
        mark = marks[new_leader.node_id]
        console.print(f"{new_leader.service} leads; waiting for its write gate to open")
        while not reader.opened_after(new_leader, mark):
            if time.monotonic() >= deadline:
                raise TraceValidationError(
                    f"{new_leader.service} recorded no open after seq {mark}"
                )
            time.sleep(0.2)
    # The deposed leader's steps onto the new one belong to the trace too.
    leads = settle.await_settled(nodes)
    await_until(
        lambda: fp.read_metric(leads.service, FOLLOWERS_METRIC) == len(peers) or None,
        budget=PARTITION_BUDGET_S,
        describe=f"{leader.service} to follow {leads.service}",
    )
    return new_leader


def check(trace: tc.Trace, bounds: tc.Bounds) -> tc.Report:
    report = tc.check(trace, bounds)
    trace_timeline.check(trace, report)
    trace_lease.check(trace, bounds, report)
    return report


@app.command()
def main(
    token: str = typer.Option(
        ...,
        envvar="PGBATTERY_MANAGEMENT_API_TOKEN",
        help="Management API token; /debug/events is gated.",
    ),
) -> None:
    topo = load()
    nodes = [n for n in topo.nodes if n.is_voter]
    timings = fp.read_system_timings()
    bounds = tc.Bounds(hold_down_ms=timings.promotion_holddown_ms, voters=len(nodes))
    reader = EventReader(nodes, token)
    reader.read_once()
    reader.start()
    try:
        new_leader = failover(reader, nodes)
    finally:
        reader.stop()
    reader.dump(ARTIFACT_DIR / "events.json")
    console.print(f"new leader {new_leader.service}; events in {ARTIFACT_DIR / 'events.json'}")

    if judge(
        console,
        "Trace against lease_fencing, clearance, timeline_verification and read_lease",
        reader.trace(),
        bounds,
        (*tc.RULES, *trace_timeline.RULES, *trace_lease.RULES),
        check,
        (*tc.DRIFTS, *trace_timeline.DRIFTS, *trace_lease.DRIFTS),
    ):
        raise typer.Exit(code=1)


if __name__ == "__main__":
    app()
