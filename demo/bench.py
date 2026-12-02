#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "psycopg[binary]>=3.2",
#   "rich>=13",
#   "httpx>=0.27",
# ]
# ///
"""Reproducible pgbattery benchmark.

Runs against the local 3-node demo cluster (docker-compose). Produces:
  - Baseline pgbench TPS (no fault)
  - Heartbeat gap during SIGKILL of the leader (client-observed unavailability)
  - Resource snapshot (docker stats during steady-state)
  - JSON results at demo/bench-results.json
  - Markdown table on stdout for paste into README

Assumes:
  - 3 nodes up: pgbattery-node{1,2,3}-1, healthy
  - Gateway: 127.0.0.1:5432; mgmt API: 127.0.0.1:9081
  - PGBATTERY_MANAGEMENT_API_TOKEN exported (only needed if mutating; we don't)
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import httpx
import psycopg
from rich.console import Console
from rich.table import Table

GATEWAY_HOST = "127.0.0.1"
GATEWAY_PORT = 5432
MGMT_BASE = "http://127.0.0.1:9081"
DSN = f"postgresql://postgres@{GATEWAY_HOST}:{GATEWAY_PORT}/postgres"

PGBENCH_CLIENTS = 4
BASELINE_DURATION_S = 30
HEARTBEAT_DURATION_S = 30
HEARTBEAT_INTERVAL_S = 0.05
KILL_AT_S = 10

console = Console()


@dataclass
class BenchResults:
    baseline_tps: float = 0.0
    baseline_latency_ms: float = 0.0
    heartbeat_max_gap_ms: float = 0.0
    heartbeat_p99_gap_ms: float = 0.0
    heartbeat_recovery_ms: float = 0.0
    leader_before: int = 0
    leader_after: int = 0
    election_s: float = 0.0
    heartbeat_reconnects: int = 0
    docker_stats: list[dict[str, str]] = field(default_factory=list)


def get_leader(mgmt_base: str = MGMT_BASE) -> dict[str, object]:
    r = httpx.get(f"{mgmt_base}/api/v1/cluster/leader", timeout=5)
    r.raise_for_status()
    return r.json()


def gateway_port(node_id: int) -> int:
    """Host port of `node_id`'s gateway (node1 5432, node2 5433, node3 5434)."""
    return GATEWAY_PORT + node_id - 1


def mgmt_base(node_id: int) -> str:
    """Host URL of `node_id`'s management API (node1 9081, ...)."""
    return f"http://127.0.0.1:{9080 + node_id}"


def container_for_leader(leader_id: int) -> str:
    return f"pgbattery-node{leader_id}-1"


def run_pgbench_init() -> None:
    console.print("[dim]Initializing pgbench schema (scale=1)...[/]")
    subprocess.run(
        [
            "pgbench",
            "-i",
            "-q",
            "-s",
            "1",
            "-h",
            GATEWAY_HOST,
            "-p",
            str(GATEWAY_PORT),
            "-U",
            "postgres",
            "postgres",
        ],
        check=True,
        capture_output=True,
    )


def run_pgbench_baseline(duration_s: int) -> tuple[float, float]:
    console.print(
        f"[bold]Baseline pgbench[/]: {PGBENCH_CLIENTS} clients × {duration_s}s"
    )
    result = subprocess.run(
        [
            "pgbench",
            "-c",
            str(PGBENCH_CLIENTS),
            "-j",
            str(PGBENCH_CLIENTS),
            "-T",
            str(duration_s),
            "-r",
            "-h",
            GATEWAY_HOST,
            "-p",
            str(GATEWAY_PORT),
            "-U",
            "postgres",
            "postgres",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    tps_match = re.search(r"tps = ([\d.]+) ", result.stdout)
    lat_match = re.search(r"latency average = ([\d.]+) ms", result.stdout)
    if not tps_match or not lat_match:
        console.print("[red]could not parse pgbench output:[/]")
        console.print(result.stdout)
        sys.exit(1)
    return float(tps_match.group(1)), float(lat_match.group(1))


@dataclass
class Heartbeat:
    """What one heartbeat connection saw.

    A gap is the time between consecutive *successful* queries, so an outage
    shows up as one long gap; counting ticks that only failed would hide it.
    """

    gaps_ms: list[float] = field(default_factory=list)
    oks: list[float] = field(default_factory=list)
    errors: int = 0
    connects: int = 0


def heartbeat_worker(stop_event: threading.Event, port: int, beat: Heartbeat) -> None:
    """SELECT every 50 ms on one connection through the gateway on `port`,
    reconnecting only when the connection itself is lost."""
    last_ok = time.monotonic()
    dsn = f"postgresql://postgres@{GATEWAY_HOST}:{port}/postgres"
    while not stop_event.is_set():
        try:
            with psycopg.connect(dsn, connect_timeout=2, autocommit=True) as conn:
                beat.connects += 1
                with conn.cursor() as cur:
                    while not stop_event.is_set():
                        try:
                            cur.execute("SELECT 1")
                            cur.fetchone()
                        except Exception:
                            beat.errors += 1
                            break
                        now = time.monotonic()
                        beat.gaps_ms.append((now - last_ok) * 1000.0)
                        beat.oks.append(now)
                        last_ok = now
                        time.sleep(HEARTBEAT_INTERVAL_S)
        except Exception:
            beat.errors += 1
            time.sleep(0.1)


def measure_failover() -> tuple[float, float, float, float, float, int]:
    """Kill the leader under an idle heartbeat held through a surviving node's
    gateway, and measure what that connection saw until a new leader serves it.

    The killed node is restarted only after another node leads, so the run is
    a failover rather than a restart; a run in which leadership did not move
    is refused.

    Returns:
      (max_gap_ms, p99_gap_ms, recovery_ms, election_s, leader_after, reconnects)
    """
    leader_id_before = int(get_leader()["leader_id"])  # type: ignore[arg-type]
    container = container_for_leader(leader_id_before)
    survivor = next(n for n in (1, 2, 3) if n != leader_id_before)

    console.print(
        f"[bold]Failover heartbeat[/] through node{survivor}'s gateway: "
        f"kill {container} at T={KILL_AT_S}s"
    )

    stop = threading.Event()
    beat = Heartbeat()
    t = threading.Thread(
        target=heartbeat_worker, args=(stop, gateway_port(survivor), beat), daemon=True
    )
    t.start()

    time.sleep(KILL_AT_S)
    kill_t = time.monotonic()
    subprocess.run(
        ["docker", "kill", "-s", "SIGKILL", container], check=True, capture_output=True
    )
    console.print(f"  [yellow]→ SIGKILL sent to {container}[/]")

    # A new leader, read from a survivor: the killed node stays down until then.
    new_leader_id: int | None = None
    deadline = kill_t + 60
    while time.monotonic() < deadline:
        try:
            seen = get_leader(mgmt_base(survivor)).get("leader_id")
            if isinstance(seen, int) and seen != leader_id_before:
                new_leader_id = seen
                break
        except Exception:
            pass
        time.sleep(0.1)
    election_s = time.monotonic() - kill_t

    # Served again: the first successful heartbeat after the new leader.
    recovered_t: float | None = None
    while new_leader_id is not None and time.monotonic() < deadline:
        after = [ok for ok in beat.oks if ok > kill_t + election_s]
        if after:
            recovered_t = after[0]
            break
        time.sleep(0.05)
    time.sleep(2)
    stop.set()
    t.join(timeout=2)

    subprocess.run(["docker", "start", container], check=True, capture_output=True)
    console.print(f"  [green]→ restarted {container}[/]")

    if new_leader_id is None:
        raise RuntimeError(
            "no other node took leadership within 60 s; no failover to measure"
        )
    if recovered_t is None:
        raise RuntimeError("the heartbeat was never served after the failover")
    if not beat.gaps_ms:
        raise RuntimeError("the heartbeat recorded nothing")

    sorted_gaps = sorted(beat.gaps_ms)
    p99 = sorted_gaps[int(len(sorted_gaps) * 0.99)]
    recovery_ms = (recovered_t - kill_t) * 1000.0
    return (
        max(beat.gaps_ms),
        p99,
        recovery_ms,
        election_s,
        float(new_leader_id),
        beat.connects - 1,
    )


def docker_stats_snapshot() -> list[dict[str, str]]:
    """One-shot `docker stats` for the three demo nodes."""
    out = subprocess.run(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    rows: list[dict[str, str]] = []
    for line in out.strip().splitlines():
        parts = line.split("\t")
        if len(parts) != 3:
            continue
        name, cpu, mem = parts
        if name.startswith("pgbattery-node"):
            rows.append({"container": name, "cpu": cpu, "mem": mem})
    return rows


def wait_cluster_ready(timeout_s: int = 60) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            get_leader()
            with psycopg.connect(DSN, connect_timeout=2) as conn, conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
            return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError("cluster did not become ready in time")


def main() -> int:
    wait_cluster_ready()
    results = BenchResults()
    leader = get_leader()
    results.leader_before = int(leader["leader_id"])  # type: ignore[arg-type]

    run_pgbench_init()
    results.baseline_tps, results.baseline_latency_ms = run_pgbench_baseline(
        BASELINE_DURATION_S
    )

    results.docker_stats = docker_stats_snapshot()

    (
        results.heartbeat_max_gap_ms,
        results.heartbeat_p99_gap_ms,
        results.heartbeat_recovery_ms,
        results.election_s,
        new_leader,
        results.heartbeat_reconnects,
    ) = measure_failover()
    results.leader_after = int(new_leader)

    wait_cluster_ready()

    out_path = Path(__file__).parent / "bench-results.json"
    out_path.write_text(json.dumps(results.__dict__, indent=2))

    t = Table(title="pgbattery benchmark results", show_lines=False)
    t.add_column("Metric", style="bold")
    t.add_column("Value", justify="right")
    t.add_row("Baseline TPS (4 clients, 30s)", f"{results.baseline_tps:,.0f}")
    t.add_row("Baseline latency (avg)", f"{results.baseline_latency_ms:.2f} ms")
    t.add_row("Election after the kill", f"{results.election_s:.1f} s")
    t.add_row(
        "Heartbeat served again after the kill",
        f"{results.heartbeat_recovery_ms:.0f} ms",
    )
    t.add_row("Heartbeat max gap", f"{results.heartbeat_max_gap_ms:.0f} ms")
    t.add_row("Heartbeat p99 gap", f"{results.heartbeat_p99_gap_ms:.0f} ms")
    t.add_row("Heartbeat reconnects", f"{results.heartbeat_reconnects}")
    t.add_row(
        "Leader before → after",
        f"node{results.leader_before} → node{results.leader_after}",
    )
    console.print(t)

    console.print("\n[bold]Resource snapshot (steady-state):[/]")
    rt = Table(show_lines=False)
    rt.add_column("Container")
    rt.add_column("CPU", justify="right")
    rt.add_column("Memory", justify="right")
    for row in results.docker_stats:
        rt.add_row(row["container"], row["cpu"], row["mem"])
    console.print(rt)

    console.print(f"\n[dim]→ wrote {out_path}[/]")
    return 0


if __name__ == "__main__":
    sys.exit(main())
