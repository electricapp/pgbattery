"""Read the spec trace of a live cluster, and hold it to its rules.

What `trace_validation` and `bluegreen_cutover` share: a reader that keeps
every node's debug events for a whole run, and the verdict on what it read.
"""

from __future__ import annotations

import json
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Final

import httpx
from rich.console import Console
from rich.table import Table

import api_models
import trace_check as tc
from topology import Node

POLL_INTERVAL_S: Final[float] = 0.3
# The ring holds 1_000 events; one read returns them all.
EVENTS_LIMIT: Final[int] = 10_000


class TraceReadError(RuntimeError):
    """The events of a run could not be read as one trace."""


class EventReader(threading.Thread):
    """Reads every node's debug events until stopped, keeping all of them."""

    def __init__(self, nodes: list[Node], token: str) -> None:
        super().__init__(daemon=True)
        self.nodes = nodes
        self.headers = {"x-pgbattery-token": token}
        self.events: defaultdict[int, dict[int, api_models.DebugEvent]] = defaultdict(dict)
        self.current: dict[int, int] = {}
        self.failure: str | None = None
        self._stop_event = threading.Event()
        self._lock = threading.Lock()

    def read_once(self) -> None:
        for node in self.nodes:
            since = self.current.get(node.node_id, 0)
            try:
                r = httpx.get(
                    f"http://127.0.0.1:{node.mgmt_port}/debug/events",
                    params={"since": since, "limit": EVENTS_LIMIT},
                    headers=self.headers,
                    timeout=2.0,
                )
            except httpx.HTTPError:
                continue
            if r.status_code in (401, 403):
                with self._lock:
                    self.failure = f"{node.service} refused the management token"
                return
            if r.status_code != 200:
                continue
            page = api_models.parse(api_models.DebugEvents, r.text)
            with self._lock:
                if page.current_seq < since:
                    self.failure = f"{node.service} restarted: seq {page.current_seq} after {since}"
                    return
                for event in page.events:
                    self.events[node.node_id][event.seq] = event
                self.current[node.node_id] = page.current_seq

    def run(self) -> None:
        while not self._stop_event.is_set():
            self.read_once()
            time.sleep(POLL_INTERVAL_S)

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=10)
        self.read_once()

    def seq(self, node: Node) -> int:
        with self._lock:
            if self.failure:
                raise TraceReadError(self.failure)
            return self.current.get(node.node_id, 0)

    def opened_after(self, node: Node, seq: int) -> bool:
        """Whether `node` recorded a write-gate open after `seq`."""
        with self._lock:
            if self.failure:
                raise TraceReadError(self.failure)
            events = list(self.events[node.node_id].values())
        return any(
            e.seq > seq and e.event_type == tc.SPEC_EVENT_TYPE and e.data.get("kind") == "open"
            for e in events
        )

    def trace(self) -> tc.Trace:
        with self._lock:
            if self.failure:
                raise TraceReadError(self.failure)
            missing = sorted(n.service for n in self.nodes if n.node_id not in self.current)
            if missing:
                raise TraceReadError(f"never read the events of {missing}")
            return tc.Trace(
                {
                    node: tc.node_trace(node, events.values(), self.current[node])
                    for node, events in self.events.items()
                }
            )

    def dump(self, path: Path) -> None:
        with self._lock:
            body = {
                str(node): {
                    "current_seq": self.current.get(node, 0),
                    "events": [e.model_dump() for _, e in sorted(events.items())],
                }
                for node, events in self.events.items()
            }
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(body, indent=1), encoding="utf-8")


def _report_table(title: str, rules: tuple[tc.Rule, ...], report: tc.Report) -> Table:
    table = Table(title=title)
    for column in ("rule", "cites", "checked", "violated", "unverifiable"):
        table.add_column(column)
    for rule in rules:
        table.add_row(
            rule.name,
            ", ".join(rule.refs),
            str(report.checked[rule.name]),
            str(len(report.violated(rule))),
            str(sum(1 for f in report.unverifiable if f.rule == rule.name)),
        )
    return table


def drift_problems(
    trace: tc.TraceT,
    bounds: tc.Bounds,
    check: Callable[[tc.TraceT, tc.Bounds], tc.Report],
    drifts: tuple[tc.Drift[tc.TraceT], ...],
) -> list[str]:
    """Drifts this trace could not carry, that the checker missed, or that
    tripped a rule they do not name."""
    problems = []
    for drift in drifts:
        try:
            drifted = drift.apply(trace, bounds)
        except tc.DriftNotApplicable as exc:
            problems.append(f"drift '{drift.name}' does not apply to this run: {exc}")
            continue
        tripped = {f.rule for f in check(drifted, bounds).violations}
        if drift.trips.name not in tripped:
            problems.append(f"drift '{drift.name}' did not trip {drift.trips.name}")
        if others := tripped - {r.name for r in (drift.trips, *drift.also)}:
            problems.append(f"drift '{drift.name}' also tripped {sorted(others)}")
    return problems


def judge(
    console: Console,
    title: str,
    trace: tc.TraceT,
    bounds: tc.Bounds,
    rules: tuple[tc.Rule, ...],
    check: Callable[[tc.TraceT, tc.Bounds], tc.Report],
    drifts: tuple[tc.Drift[tc.TraceT], ...],
) -> list[str]:
    """Print how `rules` came out on `trace`, and return all that is wrong: a
    violation, a rule that decided nothing, a drift the checker misread."""
    report = check(trace, bounds)
    console.print(_report_table(title, rules, report))
    for f in report.unverifiable:
        console.print(f"[yellow]unverifiable[/] {f.rule} on node {f.node}: {f.detail}")
    problems = [f"{f.rule} on node {f.node}: {f.detail}" for f in report.violations]
    problems += [
        f"{r.name} decided no instance: the run did not exercise it"
        for r in rules
        if report.checked[r.name] == 0
    ]
    if not report.violations:
        problems += drift_problems(trace, bounds, check, drifts)
    for problem in problems:
        console.print(f"[red]FAIL[/] {problem}")
    if not problems:
        console.print(
            f"[green]TRACE OK[/]: {sum(report.checked.values())} instances checked, "
            f"{len(drifts)} drifts caught"
        )
    return problems
