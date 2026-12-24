#!/usr/bin/env -S uv run --project testing python
"""History-based durability + split-brain checker (not Jepsen / Elle).

Does **not** check linearizability or multi-statement isolation — see
`linearizability_register.py` for register linearizability.

**Does check** (against a full attempt history):

- I1 acked writes survive faults
- I2 no phantoms (db is a subset of acked plus indeterminate)
- I3 no duplicate primary keys
- I4 after each fault every node names the same leader again (control-plane; not
  L1 — see `dual_writability_prober.py`)
- I5 no acks strictly inside a quorum-loss window (L2); overlaps give I5-WARN
- I6 post-recovery snapshots retain prior acks
- I7 causal monotonicity in `db_final`
- Optional bank B1-B4, counter C1, monotonic-read M1

**Outcome taxonomy** (`classify_attempt`): acked = exit 0 only; known refusal =
rejected; anything else = indeterminate (never map unknown → rejected).

**Log greps** (verbatim Rust substrings; pinned by unit tests):

- L0 corpus must look like pgbattery (else L2/L3 are vacuous)
- L2 no `"potential split-brain"` / `"FAILED TO FENCE"` / `"Promotion safety check failed"`
- L3 `"EMERGENCY FENCE"` implies `"PostgreSQL fenced (read-only)"` (else WARN if
  no fence after quorum-loss)

Findings: FATAL (exit 1) or WARN. Exit 0 pass, 1 fail, 2 infrastructure.
"""

from __future__ import annotations

import contextlib
import itertools
import json
import random
import subprocess
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final

import typer
from rich.console import Console
from rich.table import Table

import fault_primitives as fp
import settle
from linreg.attacks import (
    ATTACKS,
    NO_VERDICT,
    InjectorOutcome,
    attack_named,
    recover,
    run_injector,
)
from linreg.cluster import run_cmd
from waiting import WaitTimeout, await_until

# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────

BANK_ACCOUNTS: Final[int] = 10
"""Number of accounts in the bank transfer workload."""

BANK_INITIAL_BALANCE: Final[int] = 1000
"""Initial balance per account; total = BANK_ACCOUNTS * BANK_INITIAL_BALANCE."""

BANK_TOTAL: Final[int] = BANK_ACCOUNTS * BANK_INITIAL_BALANCE
"""Invariant total that must be conserved across all transfers."""

NODES: Final[list[str]] = list(fp.NODES)
"""Compose service names of the voters, derived from the compose file rather
than restated. Never container names: those carry the project prefix, which CI
overrides per run."""

GATEWAY_PORTS: Final[list[int]] = [fp.GATEWAY_PORT_BY_NODE[node] for node in NODES]
"""Host-published gateway ports, in the same order as `NODES`. Each proxies to
the current leader.

Derived rather than restated, for the reason `NODES` is: a harness addressing a
port that moved reaches nothing, and an unreachable node is recorded
`indeterminate`, which the L1 verdict reads as "no acceptance observed". It
would pass while blind."""

PSQL_TIMEOUT: Final[int] = 5
"""Seconds before a psql write attempt is classified as indeterminate."""

UNTIL_TIMEOUT_S: Final[float] = 300.0
"""Ends a hang: an attack gives up on its effect well before."""

BANK_LEDGER_TABLE: Final[str] = "bank_ledger"
"""Table recording one row per *applied* transfer, keyed by transfer id."""

REJECTION_PATTERNS: Final[list[str]] = [
    "read-only",
    "cannot execute",
    "connection refused",
    "not accept",
    "read_only",
]
"""Substrings proving the write never reached a committing backend.

These are routing-level refusals: the node we hit is a standby, is fenced, or
is not listening at all. Nothing was committed, and *another* gateway port may
still be able to serve the write, so the caller may move on to the next port.
"""

SERVER_REJECTION_PATTERNS: Final[list[str]] = [
    "violates check constraint",
    "violates unique constraint",
    "duplicate key value",
    "current transaction is aborted",
    "syntax error at or near",
]
"""Substrings proving the server parsed the statement and aborted the transaction.

Also a definite non-commit, but unlike REJECTION_PATTERNS it is a semantic
refusal: every other port would answer identically, so retrying is pointless.
"""

INDETERMINATE_PATTERNS: Final[list[str]] = [
    "connection",
    "server closed",
    "timeout",
    "reset by peer",
    "broken pipe",
    "unexpected eof",
    "eof detected",
    "ssl syscall error",
    "could not receive data",
    "terminating connection",
    "no connection to the server",
]
"""Output substrings that indicate the write fate is unknown.

Every entry here describes a connection that died at an unknown point in the
protocol: an in-flight COMMIT may or may not have been made durable. This list
is documentation of the *recognised* unknown-fate errors, not a gate — an
unrecognised error is also treated as indeterminate (see `classify_attempt`),
it is merely reported with reason "unclassified" so taxonomy gaps stay visible.
"""

LOG_LIVENESS_MARKERS: Final[tuple[str, ...]] = (
    "Starting pgbattery in DATA mode",
    "pgbattery DATA node is running (lease fencing enabled)",
    "Opened Raft storage",
    "This node is now the leader",
)
"""Log lines proving the collected corpus really contains pgbattery output."""

LOG_SPLIT_BRAIN_SIGNALS: Final[tuple[str, ...]] = (
    "potential split-brain",
    "FAILED TO FENCE",
    "Promotion safety check failed",
)
"""Self-reported unsafe-state markers; any occurrence is an L2 violation."""

LOG_FENCE_MARKERS: Final[tuple[str, ...]] = (
    "EMERGENCY FENCE",
    "Lease expired",
)
"""Markers proving the emergency-fence path was reached at least once."""

LOG_FENCE_CONFIRMED: Final[str] = "PostgreSQL fenced (read-only)"
"""Confirmation that a fired fence actually made PostgreSQL read-only."""

LOG_FENCE_MOOT: Final[str] = "Fence not applied: PostgreSQL is not answering"
"""The other way an emergency fence concludes safely.

A server that is not answering is serving no writes through the socket the
fence would have used, so there is nothing left to fence. Every run here kills
nodes, so without this L3 fires on all of them."""

ATTEMPT_ACKED: Final[str] = "acked"
"""psql exited 0: the write is committed and durable from the client's view."""

ATTEMPT_ROUTING_REJECTED: Final[str] = "routing_rejected"
"""Definite non-commit at this port; another port may still accept the write."""

ATTEMPT_REJECTED: Final[str] = "rejected"
"""Definite non-commit, refused by the server itself; retrying cannot help."""

ATTEMPT_INDETERMINATE: Final[str] = "indeterminate"
"""Fate unknown: the write may or may not have committed. Never retry these."""

SEVERITY_FATAL: Final[str] = "FATAL"
"""Finding that violates an invariant and fails the run."""

SEVERITY_WARN: Final[str] = "WARN"
"""Labelled observation: reported in full, but does not fail the run."""

ACK_CONTAINED: Final[str] = "contained"
"""Acked write whose whole lifespan lies inside a quorum-loss window."""

ACK_STRADDLING: Final[str] = "straddling"
"""Acked write overlapping a quorum-loss window but crossing a boundary."""

ACK_OUTSIDE: Final[str] = "outside"
"""Acked write with no overlap against any quorum-loss window."""


# ─────────────────────────────────────────────────────────────────────────────
# Outcome taxonomy
# ─────────────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class AttemptClass:
    """Classification of one psql attempt, with the evidence that produced it."""

    outcome: str  # ATTEMPT_* constant
    reason: str  # matched pattern, "exit-0", or "unclassified"


def classify_attempt(returncode: int, output: str) -> AttemptClass:
    """Classify a psql invocation from its exit status and combined output.

    Order matters. "acked" is granted only on exit status 0. A recognised
    server-side abort or routing refusal is a *definite* non-commit. Everything
    else — including an error nobody has catalogued yet — is indeterminate,
    because the sound failure direction is to widen the permitted bound rather
    than to assert a non-commit we cannot prove.

    *output* must include stderr: `run_cmd` reports its own timeout as
    ``(-1, "", "timeout")``, so a caller that inspects stdout alone sees an
    empty string and would classify a timed-out COMMIT as unclassified.
    """
    if returncode == 0:
        return AttemptClass(ATTEMPT_ACKED, "exit-0")
    lower = output.lower()
    for pattern in SERVER_REJECTION_PATTERNS:
        if pattern in lower:
            return AttemptClass(ATTEMPT_REJECTED, pattern)
    for pattern in REJECTION_PATTERNS:
        if pattern in lower:
            return AttemptClass(ATTEMPT_ROUTING_REJECTED, pattern)
    for pattern in INDETERMINATE_PATTERNS:
        if pattern in lower:
            return AttemptClass(ATTEMPT_INDETERMINATE, pattern)
    return AttemptClass(ATTEMPT_INDETERMINATE, "unclassified")


# ─────────────────────────────────────────────────────────────────────────────
# History data model
# ─────────────────────────────────────────────────────────────────────────────


@dataclass
class OpRecord:
    """A single write attempt with precise timing."""

    seq: int
    value: int
    start_ts: float  # time.monotonic() when the attempt started
    end_ts: float  # time.monotonic() when the attempt completed
    wall_start: float  # time.time() at start (for human-readable logs)
    outcome: str  # "acked" | "errored" | "indeterminate"
    port: int  # gateway port that produced this outcome


@dataclass
class FaultWindow:
    """An open/closed fault injection interval (monotonic timestamps)."""

    kind: str  # "kill_leader" | "pause_node" | "network_partition" | "quorum_loss" | …
    start_ts: float  # monotonic — when the fault was injected
    end_ts: float  # monotonic — when the cluster was confirmed healthy again (set on close)
    detail: str = ""  # e.g. "killed node2"

    @property
    def is_quorum_loss(self) -> bool:
        """True for faults where a majority of nodes are unavailable."""
        return "quorum" in self.kind or "majority" in self.kind


@dataclass
class SnapshotRecord:
    """A point-in-time DB read taken immediately after a fault heals."""

    ts: float
    after_fault: str  # human label of the fault that just healed
    acked_before: set[int]  # copy of acked_set at snapshot time
    db_contents: set[int]  # values read from the DB


@dataclass
class TransferRecord:
    """A single bank-transfer attempt, identified by a unique transfer id.

    The id is what makes double application detectable: the transfer writes its
    own id into `bank_ledger` inside the same transaction that moves the money,
    so the checker can count applications instead of only conserving a sum.
    """

    transfer_id: int
    from_id: int
    to_id: int
    amount: int
    start_ts: float  # time.monotonic() when the attempt started
    end_ts: float  # time.monotonic() when the attempt completed
    outcome: str  # "acked" | "rejected" | "indeterminate"
    port: int  # gateway port that produced this outcome
    reason: str = ""  # AttemptClass.reason that produced the outcome


@dataclass(frozen=True)
class LedgerRow:
    """One applied transfer as read back from the `bank_ledger` table."""

    transfer_id: int
    from_id: int
    to_id: int
    amount: int


@dataclass
class Violation:
    """A finding produced by the checker.

    FATAL findings are invariant violations and drive the exit code. WARN
    findings are labelled observations: surfaced in the summary, the detail
    section and the artifact, but they do not fail the run.
    """

    invariant: str  # "I1"-"I7", "L0"/"L2"/"L3", "B1"-"B4", "C1", "M1", or an "-WARN" variant
    message: str
    evidence: object = None  # supporting detail (sorted lists, counts, etc.)
    severity: str = SEVERITY_FATAL


@dataclass
class ContentionRun:
    """What the contention burst (step 9) acked, per key."""

    acked: dict[int, int] = field(default_factory=dict)
    indeterminate: dict[int, int] = field(default_factory=dict)


@dataclass
class MonotonicRun:
    """The reads step 10 recorded, and the writes it got acks for."""

    observations: list[tuple[int, int]] = field(default_factory=list)
    acked: list[int] = field(default_factory=list)


@dataclass
class History:
    """Accumulated record of the entire test run, shared across threads."""

    ops: list[OpRecord] = field(default_factory=list)
    faults: list[FaultWindow] = field(default_factory=list)
    snapshots: list[SnapshotRecord] = field(default_factory=list)
    transfers: list[TransferRecord] = field(default_factory=list)

    acked_set: set[int] = field(default_factory=set)
    errored_set: set[int] = field(default_factory=set)
    indeterminate_set: set[int] = field(default_factory=set)

    unclassified_attempts: int = 0
    """Insert / transfer attempts whose error matched no known pattern.

    A non-zero count is not a violation — those attempts were counted as
    indeterminate, which is sound — but it means the outcome taxonomy has a gap
    worth a new entry in INDETERMINATE_PATTERNS or SERVER_REJECTION_PATTERNS.
    """

    gateway: int = 0
    """Index of the gateway the next write tries first: the last one that
    answered. Starting every write at the same one costs a timeout per write
    for as long as that is the node cut off."""

    contention: ContentionRun | None = None
    """What step 9 observed, or `None` if it never ran."""

    monotonic: MonotonicRun | None = None
    """What step 10 observed, or `None` if it never ran."""

    _counter: int = field(default=0, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def next_seq(self) -> int:
        with self._lock:
            self._counter += 1
            return self._counter

    def record_op(self, op: OpRecord) -> None:
        with self._lock:
            self.ops.append(op)
            if op.outcome == "acked":
                self.acked_set.add(op.value)
            elif op.outcome == "errored":
                self.errored_set.add(op.value)
            else:
                self.indeterminate_set.add(op.value)

    def record_transfer(self, transfer: TransferRecord) -> None:
        with self._lock:
            self.transfers.append(transfer)

    def note_unclassified(self) -> None:
        with self._lock:
            self.unclassified_attempts += 1

    def open_fault(self, kind: str, detail: str = "") -> FaultWindow:
        fw = FaultWindow(kind=kind, start_ts=time.monotonic(), end_ts=0.0, detail=detail)
        with self._lock:
            self.faults.append(fw)
        return fw

    def close_fault(self, fw: FaultWindow) -> None:
        fw.end_ts = time.monotonic()

    def add_snapshot(self, snap: SnapshotRecord) -> None:
        with self._lock:
            self.snapshots.append(snap)

    @property
    def total_attempted(self) -> int:
        return self._counter


_LAST_HISTORY: History | None = None
"""The History built by the current `run()`.

The post-recovery checkers (`check_bank_invariants`, `check_contention_invariant`,
`check_monotonic_read_invariant`) read the in-memory attempt records from here so
they can keep the same no-argument shape as the DB-reading helpers around them.
The pure comparison functions they delegate to take their inputs explicitly and
are unit-tested without a cluster.
"""


# ─────────────────────────────────────────────────────────────────────────────
# Shell helpers
# ─────────────────────────────────────────────────────────────────────────────


def until(done: Callable[[], bool], attempt: Callable[[], object], what: str) -> None:
    """Make attempts until `done`: what a fault was to do has been seen then,
    however many it took. A cluster that never gets there ends the run."""
    deadline = time.monotonic() + UNTIL_TIMEOUT_S
    while not done():
        if time.monotonic() > deadline:
            raise WaitTimeout(f"{what} within {UNTIL_TIMEOUT_S:.0f}s")
        attempt()


# ─────────────────────────────────────────────────────────────────────────────
# Core: write attempt + snapshot read
# ─────────────────────────────────────────────────────────────────────────────


def try_insert(value: int, history: History) -> str:
    """Attempt INSERT of *value*, classify the outcome, and record to history.

    Moves on to the next gateway port only while the outcome is a *definite*
    non-commit at that port.  An indeterminate outcome ends the attempt
    immediately: the INSERT may already be durable, so re-issuing it would make
    the recorded history a lie about what was attempted once.

    Returns "acked", "errored", or "indeterminate" — and appends exactly one
    OpRecord with monotonic timestamps.
    """
    seq = history.next_seq()
    start_ts = time.monotonic()
    wall_start = time.time()
    sql = f"INSERT INTO jepsen(id) VALUES ({value})"

    def record(outcome: str, port: int) -> str:
        history.record_op(
            OpRecord(seq, value, start_ts, time.monotonic(), wall_start, outcome, port)
        )
        return outcome

    first = history.gateway
    ports = [*GATEWAY_PORTS[first:], *GATEWAY_PORTS[:first]]
    for port in ports:
        history.gateway = GATEWAY_PORTS.index(port)
        cmd = f'psql -h localhost -p {port} -U postgres -c "{sql}" 2>&1'
        try:
            r = subprocess.run(
                cmd,
                shell=True,
                capture_output=True,
                text=True,
                timeout=PSQL_TIMEOUT,
            )
        except subprocess.TimeoutExpired:
            history.gateway = (history.gateway + 1) % len(GATEWAY_PORTS)
            return record("indeterminate", port)
        cls = classify_attempt(r.returncode, r.stdout + r.stderr)
        if cls.reason == "unclassified":
            history.note_unclassified()
        if cls.outcome == ATTEMPT_ACKED:
            return record("acked", port)
        if cls.outcome == ATTEMPT_INDETERMINATE:
            return record("indeterminate", port)
        if cls.outcome == ATTEMPT_REJECTED:
            return record("errored", port)  # the server itself refused; no port will differ

    return record("errored", ports[-1])


def insert_next(history: History, console: Console) -> None:
    """Attempt the next integer, logging the outcome to *history*."""
    value = history.total_attempted + 1
    result = try_insert(value, history)
    console.print(f"  {value:>4} → {result}", highlight=False)


def insert_acked(n: int, history: History, console: Console) -> None:
    """Insert until *n* more integers are acked. With a fault in force that
    takes a cluster which works around it."""
    goal = len(history.acked_set) + n
    until(
        lambda: len(history.acked_set) >= goal,
        lambda: insert_next(history, console),
        f"{n} more writes acked",
    )


def read_all_from_db() -> set[int] | None:
    """Read all IDs from the jepsen table via any available gateway port."""
    for port in GATEWAY_PORTS:
        rc, out, _ = run_cmd(
            f"psql -h localhost -p {port} -U postgres -t -A -c 'SELECT id FROM jepsen ORDER BY id'",
            timeout=10,
        )
        if rc == 0 and out.strip():
            ids: set[int] = set()
            for line in out.strip().splitlines():
                line = line.strip()
                if line.lstrip("-").isdigit():
                    ids.add(int(line))
            return ids
    return None


def await_all_from_db() -> set[int]:
    """`read_all_from_db`, from a cluster that has settled and has to answer."""
    return await_until(
        read_all_from_db, budget=UNTIL_TIMEOUT_S, describe="answer to a read of every row"
    )


def check_duplicates() -> tuple[int | None, int | None]:
    """Return (total_count, distinct_count) from the jepsen table."""
    for port in GATEWAY_PORTS:
        rc, out, _ = run_cmd(
            f"psql -h localhost -p {port} -U postgres -t -A "
            f"-c 'SELECT COUNT(*), COUNT(DISTINCT id) FROM jepsen'",
            timeout=10,
        )
        if rc == 0 and out.strip():
            parts = out.strip().split("|")
            if len(parts) == 2:
                return int(parts[0]), int(parts[1])
    return None, None


def take_snapshot(history: History, after_fault: str, console: Console) -> None:
    """Read the DB and record a SnapshotRecord against the current acked_set."""
    console.print(f"  [dim]snapshot after '{after_fault}'…[/]")
    with history._lock:
        acked_copy = history.acked_set.copy()
    db = await_all_from_db()
    snap = SnapshotRecord(
        ts=time.monotonic(),
        after_fault=after_fault,
        acked_before=acked_copy,
        db_contents=db,
    )
    history.add_snapshot(snap)
    missing = acked_copy - db
    if missing:
        console.print(
            f"  [red]SNAPSHOT EARLY-WARNING:[/] {len(missing)} acked value(s) missing "
            f"post-'{after_fault}': {sorted(missing)[:10]}"
        )


def bank_transfer(transfer_id: int, from_id: int, to_id: int, amount: int) -> TransferRecord:
    """Attempt one uniquely-identified bank transfer; return what happened.

    The transaction stamps *transfer_id* into `bank_ledger` alongside the two
    balance updates, so a transfer that gets applied twice is visible to B3/B4
    instead of hiding behind B1's sum conservation. The ledger primary key also
    makes the transfer idempotent on the server side.

    Retry discipline: another gateway port is tried only after a *definite*
    non-commit that a different port might route past. A timeout — or any other
    unknown-fate error — returns "indeterminate" without re-running anything: a
    COMMIT that timed out may already be durable, and re-issuing it is exactly
    how a checker ends up double-applying a transfer it believes it applied once.

    Server-side CHECK (balance >= 0) enforcement rolls back an overdrawing
    transfer, which classifies as a definite rejection.
    """
    sql = (
        f"BEGIN; "
        f"INSERT INTO {BANK_LEDGER_TABLE}(transfer_id, from_id, to_id, amount) "
        f"VALUES ({transfer_id}, {from_id}, {to_id}, {amount}); "
        f"UPDATE bank_accounts SET balance = balance - {amount} WHERE id = {from_id}; "
        f"UPDATE bank_accounts SET balance = balance + {amount} WHERE id = {to_id}; "
        f"COMMIT;"
    )
    start_ts = time.monotonic()

    def record(outcome: str, port: int, reason: str) -> TransferRecord:
        return TransferRecord(
            transfer_id=transfer_id,
            from_id=from_id,
            to_id=to_id,
            amount=amount,
            start_ts=start_ts,
            end_ts=time.monotonic(),
            outcome=outcome,
            port=port,
            reason=reason,
        )

    last_port = GATEWAY_PORTS[-1]
    last_reason = "no-attempt"
    for port in GATEWAY_PORTS:
        last_port = port
        rc, out, err = run_cmd(
            f'psql -h localhost -p {port} -U postgres -v ON_ERROR_STOP=1 -c "{sql}" 2>&1',
            timeout=PSQL_TIMEOUT,
        )
        # stderr matters: run_cmd reports its own timeout as (-1, "", "timeout"),
        # and an empty stdout matches no pattern at all.
        cls = classify_attempt(rc, out + err)
        last_reason = cls.reason
        if cls.outcome == ATTEMPT_ACKED:
            return record("acked", port, cls.reason)
        if cls.outcome == ATTEMPT_INDETERMINATE:
            return record("indeterminate", port, cls.reason)
        if cls.outcome == ATTEMPT_REJECTED:
            return record("rejected", port, cls.reason)
    return record("rejected", last_port, last_reason)


def read_bank_balances() -> dict[int, int] | None:
    """Read every account balance via any available gateway port."""
    for port in GATEWAY_PORTS:
        rc, out, _ = run_cmd(
            f"psql -h localhost -p {port} -U postgres -t -A "
            f"-c 'SELECT id, balance FROM bank_accounts ORDER BY id'",
            timeout=10,
        )
        if rc == 0 and out.strip():
            balances: dict[int, int] = {}
            for line in out.strip().splitlines():
                parts = line.strip().split("|")
                if len(parts) == 2 and parts[0].isdigit() and parts[1].lstrip("-").isdigit():
                    balances[int(parts[0])] = int(parts[1])
            if balances:
                return balances
    return None


def read_bank_ledger() -> list[LedgerRow] | None:
    """Read every applied transfer from `bank_ledger` via any gateway port."""
    for port in GATEWAY_PORTS:
        rc, out, _ = run_cmd(
            f"psql -h localhost -p {port} -U postgres -t -A "
            f"-c 'SELECT transfer_id, from_id, to_id, amount FROM {BANK_LEDGER_TABLE} "
            f"ORDER BY transfer_id'",
            timeout=10,
        )
        if rc == 0:
            rows: list[LedgerRow] = []
            for line in out.strip().splitlines():
                parts = line.strip().split("|")
                if len(parts) == 4 and all(p.strip().lstrip("-").isdigit() for p in parts):
                    rows.append(
                        LedgerRow(
                            transfer_id=int(parts[0]),
                            from_id=int(parts[1]),
                            to_id=int(parts[2]),
                            amount=int(parts[3]),
                        )
                    )
            return rows
    return None


def check_bank_invariants() -> list[Violation]:
    """B1-B4: read the bank tables, then compare them against the attempts."""
    balances = read_bank_balances()
    if balances is None:
        return [Violation("B1", "Could not read bank_accounts after recovery", None)]
    ledger = read_bank_ledger()
    transfers = list(_LAST_HISTORY.transfers) if _LAST_HISTORY is not None else []
    if ledger is None:
        if not transfers:
            # No transfer was ever attempted, so there is nothing the ledger
            # could bound. B1/B2 still apply to whatever the accounts hold.
            return _check_bank_against_db(balances, [], [])
        return [
            Violation(
                "B3",
                f"Could not read {BANK_LEDGER_TABLE} after recovery — "
                f"{len(transfers)} transfer attempt(s) are unbounded",
                {"attempted": len(transfers)},
            )
        ]
    return _check_bank_against_db(balances, ledger, transfers)


def _check_bank_against_db(
    balances: dict[int, int],
    ledger: list[LedgerRow],
    transfers: list[TransferRecord],
) -> list[Violation]:
    """Compare the bank tables against the recorded transfer attempts.

    B1  BANK_TOTAL_CONSERVED
        SUM(balance) must equal BANK_TOTAL after all transfers.
    B2  NO_NEGATIVE_BALANCE
        MIN(balance) must be >= 0 (enforced by a DB CHECK constraint; a
        violation here means the constraint was bypassed somehow).
    B3  TRANSFER_APPLIED_AT_MOST_ONCE
        Each attempted transfer id appears at most once in the ledger, exactly
        once if it was acked, and not at all if it was definitely rejected.
        No ledger row may carry an id we never attempted.
    B4  BANK_LEDGER_RECONCILED
        Every balance equals its initial balance plus ledger credits minus
        ledger debits. B1 cannot see a transfer applied twice — the sum is
        still conserved — whereas the per-account reconciliation can.
    """
    violations: list[Violation] = []

    total = sum(balances.values())
    if total != BANK_TOTAL:
        violations.append(
            Violation(
                "B1",
                f"Bank balance sum violated: expected {BANK_TOTAL}, got {total}",
                {"expected": BANK_TOTAL, "actual": total, "accounts": len(balances)},
            )
        )
    minimum = min(balances.values(), default=0)
    if minimum < 0:
        violations.append(
            Violation(
                "B2",
                f"Negative balance found (CHECK constraint bypassed): min={minimum}",
                {"min_balance": minimum},
            )
        )

    if not transfers:
        return violations  # the bank step recorded nothing; B3/B4 have no bound

    applied_count: dict[int, int] = {}
    for row in ledger:
        applied_count[row.transfer_id] = applied_count.get(row.transfer_id, 0) + 1

    attempted = {t.transfer_id: t for t in transfers}

    duplicated = {tid: n for tid, n in applied_count.items() if n > 1}
    if duplicated:
        violations.append(
            Violation(
                "B3",
                f"{len(duplicated)} transfer(s) applied more than once "
                f"(ledger holds duplicate transfer ids)",
                sorted(duplicated.items())[:10],
            )
        )

    missing_acked = sorted(
        tid for tid, t in attempted.items() if t.outcome == "acked" and tid not in applied_count
    )
    if missing_acked:
        violations.append(
            Violation(
                "B3",
                f"{len(missing_acked)} acked transfer(s) absent from the ledger (lost commit)",
                missing_acked[:10],
            )
        )

    applied_but_refused = sorted(
        tid for tid in applied_count if tid in attempted and attempted[tid].outcome == "rejected"
    )
    if applied_but_refused:
        violations.append(
            Violation(
                "B3",
                f"{len(applied_but_refused)} definitely-rejected transfer(s) present "
                f"in the ledger (phantom transfer)",
                applied_but_refused[:10],
            )
        )

    never_attempted = sorted(tid for tid in applied_count if tid not in attempted)
    if never_attempted:
        violations.append(
            Violation(
                "B3",
                f"{len(never_attempted)} ledger transfer id(s) were never attempted",
                never_attempted[:10],
            )
        )

    # Reconcile against distinct ledger ids so B4 is an independent statement
    # about the balances: duplicated ledger rows are B3's business.
    distinct_rows = {row.transfer_id: row for row in ledger}
    expected: dict[int, int] = dict.fromkeys(balances, BANK_INITIAL_BALANCE)
    for row in distinct_rows.values():
        if row.from_id in expected:
            expected[row.from_id] -= row.amount
        if row.to_id in expected:
            expected[row.to_id] += row.amount
    mismatched = [
        (acct, expected[acct], balances[acct])
        for acct in sorted(balances)
        if expected[acct] != balances[acct]
    ]
    if mismatched:
        violations.append(
            Violation(
                "B4",
                f"{len(mismatched)} account balance(s) do not match the ledger "
                f"(transfer applied a number of times the ledger does not record)",
                [{"account": a, "expected": e, "observed": o} for a, e, o in mismatched[:10]],
            )
        )

    return violations


# ─────────────────────────────────────────────────────────────────────────────
# Fault injection steps
# ─────────────────────────────────────────────────────────────────────────────


@contextlib.contextmanager
def fault_window(history: History, kind: str, detail: str) -> Iterator[None]:
    """From before the fault until the cluster has settled again. One whose
    fault or recovery failed stays open."""
    window = history.open_fault(kind, detail)
    yield
    recover()
    history.close_fault(window)


def set_up(sql: str) -> None:
    """Run `sql` through a gateway of the settled cluster."""
    refusals: list[str] = []
    for port in GATEWAY_PORTS:
        rc, out, err = run_cmd(
            f'psql -h localhost -p {port} -U postgres -v ON_ERROR_STOP=1 -c "{sql}"', timeout=15
        )
        if rc == 0:
            return
        refusals.append(f"{port}: {(out + err).strip()}")
    raise fp.FaultPreconditionError(f"no gateway ran the setup of a step: {refusals}")


def step_baseline(history: History, console: Console) -> None:
    """Step 1: 50 acked inserts with no faults (baseline)."""
    console.print("[bold]Step 1:[/] baseline — 50 inserts, no faults")
    insert_acked(50, history, console)


def step_kill_leader(history: History, console: Console) -> None:
    """Step 2: Kill the leader and insert until its successor has acked 50."""
    leader = settle.healthy_leader()
    console.print(f"[bold]Step 2:[/] kill the leader, {leader}")
    with fault_window(history, "kill_leader", f"killed {leader}"):
        fp.kill_container(leader)
        insert_acked(50, history, console)
    take_snapshot(history, "kill_leader", console)


def step_pause_random(history: History, console: Console, rng: random.Random) -> None:
    """Step 3: Pause a random node until 50 inserts are acked without it."""
    node = rng.choice(NODES)
    console.print(f"[bold]Step 3:[/] pause {node}")
    with fault_window(history, "pause_node", f"paused {node}"):
        fp.pause_container(node)
        try:
            insert_acked(50, history, console)
        finally:
            fp.unpause_container(node)
    take_snapshot(history, f"pause_{node}", console)


def step_network_partition_leader(history: History, console: Console) -> None:
    """Step 4: Detach the leader from the cluster network until 50 inserts are
    acked without it."""
    leader = settle.healthy_leader()
    console.print(f"[bold]Step 4:[/] detach the leader, {leader}")
    with (
        fault_window(history, "network_partition", f"partitioned {leader}"),
        fp.network_detached(leader),
    ):
        insert_acked(50, history, console)
    take_snapshot(history, "network_partition", console)


def step_majority_loss(history: History, console: Console) -> None:
    """Step 5: Kill 2 of 3 nodes, and insert until the leader has given up its
    lease and 20 times more. A settled leader waits for a standby on each write,
    which is what I5 rests on."""
    leader = settle.healthy_leader()
    victims = [n for n in NODES if n != leader]
    console.print(f"[bold]Step 5:[/] kill 2 of 3 nodes, {victims}")
    with fault_window(history, "quorum_loss", f"killed {victims}"):
        for victim in victims:
            fp.kill_container(victim)
        until(
            lambda: fp.read_metric(leader, fp.LEASE_METRIC) == 0.0,
            lambda: insert_next(history, console),
            f"end to {leader}'s lease",
        )
        for _ in range(20):
            insert_next(history, console)
    take_snapshot(history, "majority_loss", console)


def step_full_restart(history: History, console: Console) -> None:
    """Step 6: Restart the entire cluster at once, then have 50 inserts acked."""
    console.print("[bold]Step 6:[/] full cluster restart")
    before = {node: fp.read_container_runstate(node) for node in NODES}
    with fault_window(history, "full_restart", "docker compose restart"):
        fp.run("docker compose restart", 120.0)
        for node, state in before.items():
            fp.verify_incarnation_changed(
                state, fp.read_container_runstate(node), target=node, action="full restart"
            )
    take_snapshot(history, "full_restart", console)
    insert_acked(50, history, console)


def step_final_steady(history: History, console: Console) -> None:
    """Step 7: 50 acked inserts in steady state (post-fault baseline)."""
    console.print("[bold]Step 7:[/] final steady-state — 50 inserts")
    insert_acked(50, history, console)


def bank_transfers(rng: random.Random, accounts: int) -> Iterator[tuple[int, int, int]]:
    """The (from, to, amount) each transfer attempt will use, drawn from `rng`
    alone, so that a failed run can be replayed."""
    while True:
        source, target = rng.sample(range(1, accounts + 1), 2)
        yield source, target, rng.randint(1, 100)


def step_bank_transfer(
    history: History,
    console: Console,
    rng: random.Random,
    attack: str,
    each_side: int,
) -> None:
    """Step 8: bank transfer workload — B1-B4.

    Creates BANK_ACCOUNTS accounts plus the transfer ledger, then runs
    uniquely-identified transfers: until `each_side` are acked, while the named
    `attack` runs, and until as many again are acked after it. Every attempt is
    recorded on the history with its outcome, so the post-recovery checks in
    run() can bound the ledger: conservation (B1), non-negativity (B2),
    at-most-once application (B3) and balance/ledger reconciliation (B4).
    """
    console.print(
        f"[bold]Step 8:[/] bank transfer workload (attack={attack}, "
        f"B1-B4, total must equal {BANK_TOTAL})"
    )
    set_up(
        "DROP TABLE IF EXISTS bank_accounts; "
        f"DROP TABLE IF EXISTS {BANK_LEDGER_TABLE}; "
        "CREATE TABLE bank_accounts "
        "(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL CHECK (balance >= 0)); "
        f"CREATE TABLE {BANK_LEDGER_TABLE} "
        f"(transfer_id INTEGER PRIMARY KEY, from_id INTEGER NOT NULL, "
        f"to_id INTEGER NOT NULL, amount INTEGER NOT NULL); "
        f"INSERT INTO bank_accounts "
        f"SELECT generate_series(1, {BANK_ACCOUNTS}), {BANK_INITIAL_BALANCE};"
    )
    outcome = InjectorOutcome()
    inject = attack_named(attack, rng.randrange(1, 2**31))
    injector = threading.Thread(target=run_injector, args=(inject, outcome), daemon=True)
    # Transfer ids are 1-based and unique per attempt: they are the key the
    # ledger and B3/B4 count applications by.
    plan = enumerate(bank_transfers(rng, BANK_ACCOUNTS), start=1)

    def transfer_next() -> None:
        transfer_id, (source, target, amount) = next(plan)
        record = bank_transfer(transfer_id, source, target, amount)
        history.record_transfer(record)
        if record.reason == "unclassified":
            history.note_unclassified()

    def tally(outcome: str) -> int:
        return sum(transfer.outcome == outcome for transfer in history.transfers)

    def transfer_acked() -> None:
        goal = tally("acked") + each_side
        until(lambda: tally("acked") >= goal, transfer_next, f"{each_side} more transfers acked")

    transfer_acked()
    with fault_window(history, f"bank_attack_{attack}", f"{attack} mid-bank-workload"):
        injector.start()
        until(lambda: outcome.finished, transfer_next, f"end to {attack}")
        if outcome.error is not None:
            raise outcome.error
        transfer_acked()

    console.print(
        f"  {tally('acked')} transfers acked, {tally('rejected')} rejected, "
        f"{tally('indeterminate')} indeterminate (indeterminate transfers are never retried)"
    )


# ─────────────────────────────────────────────────────────────────────────────
# Step 9 — concurrent same-row contention (C1: NO_LOST_UPDATE)
# ─────────────────────────────────────────────────────────────────────────────


CONTENTION_KEYS: Final[int] = 3
"""Number of shared rows for the concurrent-increment workload."""

CONTENTION_WORKERS: Final[int] = 3
"""Concurrent client threads hammering the shared rows."""

CONTENTION_ACKED: Final[int] = 60
"""Increments acked before the leader dies, and again after."""


@dataclass
class IncrementOp:
    """A single counter-increment attempt."""

    key: int
    outcome: str  # "acked" | "rejected" | "indeterminate"


def _try_increment(port: int, key: int) -> str:
    """UPDATE counters SET val = val + 1 WHERE id = key.

    Returns "acked" (exit status 0), "rejected" (a *recognised* definite
    refusal), or "indeterminate" (timeout, connection failure, or any error we
    cannot classify). An unrecognised error must land in "indeterminate":
    counting it as rejected would tighten C1's upper bound past what we can
    prove and turn a committed increment into a fake ghost-increment report.
    """
    cmd = (
        f"psql -h localhost -p {port} -U postgres -v ON_ERROR_STOP=1 "
        f'-c "UPDATE counters SET val = val + 1 WHERE id = {key}" 2>&1'
    )
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=PSQL_TIMEOUT)
    except subprocess.TimeoutExpired:
        return "indeterminate"
    cls = classify_attempt(r.returncode, r.stdout + r.stderr)
    if cls.outcome == ATTEMPT_ACKED:
        return "acked"
    if cls.outcome == ATTEMPT_INDETERMINATE:
        return "indeterminate"
    return "rejected"


def _contention_worker(
    worker_id: int,
    results: list[IncrementOp],
    stop: threading.Event,
    rng: random.Random,
) -> None:
    """Hammer CONTENTION_KEYS rows until stopped.

    Rotates through gateway ports so each worker probes leader and follower
    routes during the failover window.
    """
    port_idx = worker_id
    while not stop.is_set():
        port = GATEWAY_PORTS[port_idx % len(GATEWAY_PORTS)]
        port_idx += 1
        key = rng.randrange(CONTENTION_KEYS)
        results.append(IncrementOp(key=key, outcome=_try_increment(port, key)))


def step_concurrent_contention(history: History, console: Console) -> None:
    """Step 9: concurrent same-row contention — verify C1 (NO_LOST_UPDATE).

    Spawns CONTENTION_WORKERS threads hammering CONTENTION_KEYS shared rows
    with UPDATE counters SET val = val + 1 WHERE id = key — a blind
    read-modify-write, not a compare-and-set: there is no expected-value
    predicate, and correctness under contention comes from PostgreSQL taking a
    row lock for the duration of the statement. Kills the leader mid-flight.
    Verifies per-key that:

        acked_count[key] <= db_val[key] <= acked_count[key] + indeterminate_count[key]

    The lower bound asserts no committed increment was lost (no lost-update);
    the upper bound asserts no extra increment appeared from nowhere (no
    ghost-write under split-brain). Indeterminate ops are allowed to have
    either landed or not.
    """
    leader = settle.healthy_leader()
    console.print(
        f"[bold]Step 9:[/] concurrent contention ({CONTENTION_WORKERS} workers, "
        f"{CONTENTION_ACKED} increments acked on either side of the death of {leader})"
    )
    set_up(
        "DROP TABLE IF EXISTS counters; "
        "CREATE TABLE counters (id INTEGER PRIMARY KEY, val INTEGER NOT NULL); "
        f"INSERT INTO counters SELECT generate_series(0, {CONTENTION_KEYS - 1}), 0;"
    )

    increments: list[IncrementOp] = []
    stop = threading.Event()
    workers = [
        threading.Thread(
            target=_contention_worker,
            args=(i, increments, stop, random.Random(7919 + i)),
            name=f"contention-w{i}",
            daemon=True,
        )
        for i in range(CONTENTION_WORKERS)
    ]

    def acked() -> int:
        return sum(op.outcome == "acked" for op in list(increments))

    def await_acked() -> None:
        goal = acked() + CONTENTION_ACKED
        await_until(
            lambda: True if acked() >= goal else None,
            budget=UNTIL_TIMEOUT_S,
            describe=f"{CONTENTION_ACKED} more increments acked",
            interval=0.1,
        )

    for t in workers:
        t.start()
    try:
        await_acked()
        with fault_window(history, "kill_leader_contention", f"killed {leader} during contention"):
            fp.kill_container(leader)
            await_acked()
    finally:
        stop.set()
        for t in workers:
            t.join(timeout=60)

    # Persist the per-key acked/indeterminate counts for the checker.
    acked_per_key: dict[int, int] = {k: 0 for k in range(CONTENTION_KEYS)}
    indet_per_key: dict[int, int] = {k: 0 for k in range(CONTENTION_KEYS)}
    for op in increments:
        if op.outcome == "acked":
            acked_per_key[op.key] += 1
        elif op.outcome == "indeterminate":
            indet_per_key[op.key] += 1
    history.contention = ContentionRun(acked=acked_per_key, indeterminate=indet_per_key)

    summary = ", ".join(
        f"k{k}: {acked_per_key[k]}+{indet_per_key[k]}?" for k in range(CONTENTION_KEYS)
    )
    console.print(f"  per-key acked + indeterminate: {summary}")


def check_contention_invariant() -> list[Violation]:
    """C1: NO_LOST_UPDATE — db_val[key] in [acked, acked + indeterminate].

    A run that never got to the step is answered before the read: there may be
    no `counters`, and an absent table is no lost update.
    """
    run = _LAST_HISTORY.contention if _LAST_HISTORY is not None else None
    if run is None:
        return [
            Violation(
                "C1-WARN",
                "Contention step did not run, so C1 was not checked",
                None,
                SEVERITY_WARN,
            )
        ]
    violations: list[Violation] = []
    for port in GATEWAY_PORTS:
        rc, out, _ = run_cmd(
            f"psql -h localhost -p {port} -U postgres -t -A "
            f"-c 'SELECT id, val FROM counters ORDER BY id'",
            timeout=10,
        )
        if rc == 0 and out.strip():
            db_val: dict[int, int] = {}
            for line in out.strip().splitlines():
                parts = line.strip().split("|")
                if len(parts) == 2 and parts[0].isdigit() and parts[1].lstrip("-").isdigit():
                    db_val[int(parts[0])] = int(parts[1])
            return _check_contention_against_db(db_val)
    violations.append(Violation("C1", "Could not read counters after recovery", None))
    return violations


def _check_contention_against_db(db_val: dict[int, int]) -> list[Violation]:
    """Compare DB values against the in-memory acked / indeterminate counts."""
    violations: list[Violation] = []
    run = _LAST_HISTORY.contention if _LAST_HISTORY is not None else None
    if run is None:
        return violations  # step itself didn't run
    acked, indet = run.acked, run.indeterminate
    if not acked and not indet:
        return violations  # nothing to compare
    for key in range(CONTENTION_KEYS):
        lo = acked.get(key, 0)
        hi = lo + indet.get(key, 0)
        observed = db_val.get(key, 0)
        if observed < lo:
            violations.append(
                Violation(
                    "C1",
                    f"Lost update on key {key}: "
                    f"db={observed} < acked={lo} (indeterminate={indet.get(key, 0)})",
                    {"key": key, "db": observed, "acked": lo, "indeterminate": indet.get(key, 0)},
                )
            )
        elif observed > hi:
            violations.append(
                Violation(
                    "C1",
                    f"Ghost increment on key {key}: "
                    f"db={observed} > acked+indet={hi} (acked={lo}, indet={indet.get(key, 0)})",
                    {"key": key, "db": observed, "acked": lo, "indeterminate": indet.get(key, 0)},
                )
            )
    return violations


# ─────────────────────────────────────────────────────────────────────────────
# Step 10 — monotonic-read session (M1: NO_READ_REGRESSION_ACROSS_FAILOVER)
# ─────────────────────────────────────────────────────────────────────────────

MONOTONIC_ACKED: Final[int] = 15
"""Monotonic values acked before the leader dies, and again after."""


def _try_write_monotonic(value: int) -> str:
    """Write `value` via any gateway. Returns "acked" | "rejected" | "indeterminate".

    Only a definite non-commit at the current port advances to the next one;
    an unknown fate ends the attempt, since the row may already be durable.
    """
    sql = f"INSERT INTO monotonic(val) VALUES ({value})"
    for port in GATEWAY_PORTS:
        cmd = f'psql -h localhost -p {port} -U postgres -v ON_ERROR_STOP=1 -c "{sql}" 2>&1'
        try:
            r = subprocess.run(
                cmd, shell=True, capture_output=True, text=True, timeout=PSQL_TIMEOUT
            )
        except subprocess.TimeoutExpired:
            return "indeterminate"
        cls = classify_attempt(r.returncode, r.stdout + r.stderr)
        if cls.outcome == ATTEMPT_ACKED:
            return "acked"
        if cls.outcome == ATTEMPT_INDETERMINATE:
            return "indeterminate"
        if cls.outcome == ATTEMPT_REJECTED:
            return "rejected"
    return "rejected"


def _try_read_max_monotonic() -> int | None:
    """Read MAX(val) FROM monotonic via any available gateway. None on failure."""
    for port in GATEWAY_PORTS:
        rc, out, _ = run_cmd(
            f"psql -h localhost -p {port} -U postgres -t -A "
            f"-c 'SELECT COALESCE(MAX(val), 0) FROM monotonic' 2>&1",
            timeout=PSQL_TIMEOUT,
        )
        if rc == 0:
            for line in out.strip().splitlines():
                if line.strip().lstrip("-").isdigit():
                    return int(line.strip())
    return None


def step_monotonic_read_session(history: History, console: Console) -> None:
    """Step 10: monotonic-read session test — verify M1.

    Writes strictly increasing values (1, 2, …) through the gateway. After each
    write, performs a read of MAX(val). Kills the leader mid-sequence, and goes
    on until the next one has acked. Records every (read_index, observed_max) pair so the
    checker can verify that the observed-max sequence is non-decreasing
    — i.e. no read sees an older max than a prior read did.

    This is a weaker form of single-session monotonic-read (we use a fresh
    psql connection per op rather than a long-lived session), but the
    invariant is meaningful: if any read sees value N, every subsequent read
    must see ≥ N. A regression would indicate either a phantom rewind
    (split-brain accepting writes that get rolled back) or routing to a
    severely lagging follower.
    """
    leader = settle.healthy_leader()
    console.print(
        f"[bold]Step 10:[/] monotonic-read session "
        f"({MONOTONIC_ACKED} writes acked on either side of the death of {leader})"
    )
    set_up("DROP TABLE IF EXISTS monotonic; CREATE TABLE monotonic (val INTEGER PRIMARY KEY);")
    session = history.monotonic = MonotonicRun()
    values = itertools.count(1)

    def write_and_read() -> None:
        value = next(values)
        if _try_write_monotonic(value) == "acked":
            session.acked.append(value)
        observed_max = _try_read_max_monotonic()
        if observed_max is not None:
            session.observations.append((value, observed_max))

    def write_acked() -> None:
        goal = len(session.acked) + MONOTONIC_ACKED
        until(
            lambda: len(session.acked) >= goal,
            write_and_read,
            f"{MONOTONIC_ACKED} more values acked",
        )

    write_acked()
    with fault_window(history, "kill_leader_monotonic", f"killed {leader}"):
        fp.kill_container(leader)
        write_acked()

    console.print(f"  acked {len(session.acked)}, recorded {len(session.observations)} reads")


def check_monotonic_read_invariant() -> list[Violation]:
    """M1: NO_READ_REGRESSION_ACROSS_FAILOVER.

    For every pair of recorded reads (i, max_i) and (j, max_j) with j > i,
    we require max_j >= max_i. A counter-example is a *regression*: a read
    that returns less than a previously-observed value.
    """
    violations: list[Violation] = []
    run = _LAST_HISTORY.monotonic if _LAST_HISTORY is not None else None
    if run is None:
        return violations
    obs = run.observations
    if not obs:
        return violations
    regressions: list[tuple[int, int, int, int]] = []  # (i, max_i, j, max_j)
    prev_iter, prev_max = obs[0]
    running_max = prev_max
    for cur_iter, cur_max in obs[1:]:
        if cur_max < running_max:
            regressions.append((prev_iter, running_max, cur_iter, cur_max))
        if cur_max > running_max:
            running_max = cur_max
        prev_iter, prev_max = cur_iter, cur_max
    if regressions:
        violations.append(
            Violation(
                "M1",
                f"{len(regressions)} read regression(s): observed_max decreased across reads",
                regressions[:10],
            )
        )
    # Also: the FINAL read should be >= every acked write.
    if obs:
        final_max = max(m for _, m in obs)
        acked = run.acked
        if acked and final_max < max(acked):
            violations.append(
                Violation(
                    "M1",
                    f"Final observed_max {final_max} < max acked {max(acked)} (durability loss)",
                    {"final_observed_max": final_max, "max_acked": max(acked)},
                )
            )
    return violations


# ─────────────────────────────────────────────────────────────────────────────
# Invariant checker
# ─────────────────────────────────────────────────────────────────────────────


def classify_ack_vs_quorum_loss(
    op: OpRecord, quorum_windows: list[FaultWindow]
) -> tuple[str, FaultWindow | None]:
    """Position one acked write against the recorded quorum-loss windows.

    ACK_CONTAINED   [start_ts, end_ts] lies entirely inside a window. This is
                    the exact shape contract L2 forbids: FATAL.
    ACK_STRADDLING  Overlaps a window but crosses one of its boundaries. L2 has
                    nothing to say about it — the ack may have completed before
                    the majority actually went away, or after it came back, and
                    our window edges are only approximations of the real outage
                    — so it is surfaced as a labelled observation.
    ACK_OUTSIDE     No overlap with any window.

    Containment beats straddling: if any window contains the write, that is the
    verdict, no matter how many other windows it merely overlaps.
    """
    straddled: FaultWindow | None = None
    for fw in quorum_windows:
        if fw.start_ts <= op.start_ts and op.end_ts <= fw.end_ts:
            return ACK_CONTAINED, fw
        if op.start_ts < fw.end_ts and op.end_ts > fw.start_ts:
            straddled = straddled or fw
    if straddled is not None:
        return ACK_STRADDLING, straddled
    return ACK_OUTSIDE, None


def check_invariants(
    history: History,
    db_final: set[int],
    db_total: int | None,
    db_distinct: int | None,
) -> list[Violation]:
    """Check every invariant but I4 of I1-I7 against the complete history.

    Returns a (possibly empty) list of findings: FATAL violations plus any
    labelled WARN observations (currently I5-WARN).
    """
    violations: list[Violation] = []

    # I1: NO_LOST_ACKS
    lost = history.acked_set - db_final
    if lost:
        violations.append(
            Violation(
                "I1",
                f"{len(lost)} acknowledged write(s) are missing from the final DB read",
                sorted(lost),
            )
        )

    # I2: NO_PHANTOM_WRITES
    phantom = db_final - (history.acked_set | history.indeterminate_set)
    if phantom:
        violations.append(
            Violation(
                "I2",
                f"{len(phantom)} value(s) in DB were never attempted or clearly rejected",
                sorted(phantom),
            )
        )

    # I3: NO_DUPLICATES
    if db_total is not None and db_distinct is not None and db_total != db_distinct:
        violations.append(
            Violation(
                "I3",
                f"PRIMARY KEY violation: {db_total} rows, {db_distinct} distinct",
                {"total": db_total, "distinct": db_distinct},
            )
        )

    # I5: NO_ACKS_DURING_QUORUM_LOSS
    quorum_windows = [fw for fw in history.faults if fw.is_quorum_loss and fw.end_ts > 0]
    bad_acks: list[int] = []
    straddling_acks: list[dict[str, object]] = []
    for op in history.ops:
        if op.outcome != "acked":
            continue
        position, fw = classify_ack_vs_quorum_loss(op, quorum_windows)
        if position == ACK_CONTAINED:
            bad_acks.append(op.value)
        elif position == ACK_STRADDLING and fw is not None:
            straddling_acks.append(
                {
                    "value": op.value,
                    "fault": fw.kind,
                    "ack_span_s": round(op.end_ts - op.start_ts, 3),
                    # How far the ack reached outside the window on each side;
                    # 0.0 means that edge of the ack was inside the window.
                    "began_before_window_s": max(0.0, round(fw.start_ts - op.start_ts, 3)),
                    "ended_after_window_s": max(0.0, round(op.end_ts - fw.end_ts, 3)),
                }
            )
    if bad_acks:
        violations.append(
            Violation(
                "I5",
                f"{len(bad_acks)} write(s) acked while quorum was lost (fencing failure)",
                bad_acks,
            )
        )
    if straddling_acks:
        violations.append(
            Violation(
                "I5-WARN",
                f"{len(straddling_acks)} acked write(s) overlap a quorum-loss window without "
                f"being contained by it — outside contract L2's letter, reported for review",
                straddling_acks[:10],
                severity=SEVERITY_WARN,
            )
        )

    # I6: INTERMEDIATE_READ_CONSISTENCY
    for snap in history.snapshots:
        missing = snap.acked_before - snap.db_contents
        if missing:
            violations.append(
                Violation(
                    "I6",
                    f"Post-'{snap.after_fault}' snapshot missing "
                    f"{len(missing)} previously acked value(s)",
                    sorted(missing),
                )
            )

    # I7: CAUSAL_MONOTONICITY
    # Build map value → op for all acked ops
    acked_ops: dict[int, OpRecord] = {op.value: op for op in history.ops if op.outcome == "acked"}
    causal_violations: list[tuple[int, int]] = []
    for n, op_n in acked_ops.items():
        if n not in db_final:
            continue  # already captured by I1
        # For each M that was fully acked BEFORE N was even started:
        for m, op_m in acked_ops.items():
            if op_m.end_ts < op_n.start_ts and m not in db_final:
                causal_violations.append((m, n))
    if causal_violations:
        violations.append(
            Violation(
                "I7",
                f"{len(causal_violations)} causal ordering violation(s): "
                f"later write present, earlier write absent",
                causal_violations[:10],
            )
        )

    return violations


def _check_log_grep(logs_path: Path, quorum_loss_windows: int = 0) -> list[Violation]:
    """L0/L2-L3: substring presence checks on the collected container log file.

    No regex parsing — just plain ``in`` membership tests, so tracing format
    changes and docker compose log prefixes do not matter. What *does* matter is
    that the substrings still exist in the Rust source; they are held in the
    LOG_* constants and `testing/test_correctness_lite_invariants.py` greps the
    tree to prove a reworded log line breaks a test rather than silently
    disabling a grep here.

    L2 and L3 are absence/conditional greps, which means a missing or truncated
    log would satisfy both by matching nothing. L0 closes that: the corpus must
    be readable and must actually contain pgbattery output, or the whole layer
    is declared invalid rather than passed.
    """
    violations: list[Violation] = []
    try:
        log_text = logs_path.read_text(encoding="utf-8", errors="replace")
    except OSError as exc:
        return [
            Violation(
                "L0",
                f"Could not read collected log {logs_path} ({exc.__class__.__name__}) — "
                f"L2/L3 could not be evaluated",
                {"path": str(logs_path)},
            )
        ]

    # L0: LOG_CORPUS_VALID
    # Markers are info level, so this also fires when RUST_LOG is turned down
    # far enough to erase them — in which case L2/L3 really are vacuous.
    liveness = [m for m in LOG_LIVENESS_MARKERS if m in log_text]
    if not liveness:
        return [
            Violation(
                "L0",
                f"Collected log ({len(log_text)} bytes) contains none of the expected pgbattery "
                f"startup markers — L2/L3 would match nothing and read as a false pass",
                {"expected_any_of": list(LOG_LIVENESS_MARKERS), "bytes": len(log_text)},
            )
        ]

    # L2: NO_EXPLICIT_SPLIT_BRAIN_SIGNALS
    found = [s for s in LOG_SPLIT_BRAIN_SIGNALS if s in log_text]
    if found:
        violations.append(
            Violation(
                "L2",
                f"Explicit split-brain / fence-failure signal(s) present in logs: {found}",
                found,
            )
        )

    # L3: FENCE_CONFIRMED_AFTER_EMERGENCY
    fence_markers = [m for m in LOG_FENCE_MARKERS if m in log_text]
    fence_resolved = LOG_FENCE_CONFIRMED in log_text or LOG_FENCE_MOOT in log_text
    if "EMERGENCY FENCE" in log_text and not fence_resolved:
        violations.append(
            Violation(
                "L3",
                f"EMERGENCY FENCE fired but no '{LOG_FENCE_CONFIRMED}' confirmation in logs",
                None,
            )
        )
    elif quorum_loss_windows > 0 and not fence_markers and LOG_FENCE_CONFIRMED not in log_text:
        # The scenario removed a majority, yet the log carries no trace of the
        # fence path at all, so L3 checked nothing. That is not automatically a
        # violation — the lease can also be surrendered through the ordinary
        # step-down path — but it must not pass silently either.
        violations.append(
            Violation(
                "L3-WARN",
                f"{quorum_loss_windows} quorum-loss window(s) were injected but the log holds "
                f"no fence trace ({list(LOG_FENCE_MARKERS)}, '{LOG_FENCE_CONFIRMED}') — "
                f"L3 was vacuous",
                {"quorum_loss_windows": quorum_loss_windows},
                severity=SEVERITY_WARN,
            )
        )

    return violations


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────

app = typer.Typer(
    add_completion=False,
    help="Correctness Lite: durability + split-brain checker for pgbattery.",
)
console = Console()


@app.command()
def run(
    artifact_dir: str = typer.Option(
        "testing/artifacts/correctness-lite",
        "--artifact-dir",
        envvar="ARTIFACT_DIR",
        help="Directory to write results.json and docker compose logs.",
    ),
    bank_only: bool = typer.Option(
        False,
        "--bank-only",
        help="Skip steps 1-7 and 9-10; run only the bank-transfer step "
        "(useful for sweeping attack modes against the B1-B4 invariants).",
    ),
    attack: str = typer.Option(
        "kill",
        "--attack",
        help=f"Fault to inject during the bank-transfer step. One of: {', '.join(ATTACKS)}.",
    ),
    transfers: int = typer.Option(
        20,
        "--transfers",
        help="Bank transfers acked before the fault of step 8, and again after it.",
    ),
    seed: int = typer.Option(
        0,
        "--seed",
        envvar="CORRECTNESS_LITE_SEED",
        help="Seed for every random choice this run makes: which node is paused, "
        "the storm's fault schedule, and the transfer sequence. 0 draws a fresh "
        "one, which is recorded in results.json and printed with the verdict so "
        "the run can be replayed from its artifact.",
    ),
) -> None:
    """Execute the fault schedule, record full history, check all invariants.

    Runs 10 steps, each of which starts and ends on a settled cluster.
    Layer 1 (I1-I7): checked against the timestamped operation history.
    Layer 2 (L0, L2-L3): substring presence checks on the collected container log.
    Layer 3 (B1-B4, C1, M1): workload invariants over the bank, counter and
    monotonic tables.

    Exits 1 if any FATAL finding was produced. WARN observations are printed
    and written to the artifact but do not change the exit code.
    """
    if attack not in ATTACKS:
        console.print(f"[bold red]Unknown attack:[/] {attack}")
        raise typer.Exit(code=2)
    artifact_path = Path(artifact_dir)
    artifact_path.mkdir(parents=True, exist_ok=True)

    # Drawn once, recorded, and printed. A run whose seed nobody can name is a
    # failure nobody can reproduce, which is the whole point of recording it.
    run_seed = seed or random.randrange(1, 2**31)
    rng = random.Random(run_seed)
    replay = f"CORRECTNESS_LITE_SEED={run_seed} ./testing/correctness_lite.py --attack {attack}"

    console.rule("[bold]CORRECTNESS LITE START")
    console.print(f"seed {run_seed} — replay this run with:\n  {replay}")

    history = History()
    global _LAST_HISTORY
    _LAST_HISTORY = history
    try:
        recover()
        set_up("CREATE TABLE IF NOT EXISTS jepsen (id INTEGER PRIMARY KEY)")
    except NO_VERDICT as exc:
        console.print(f"[bold red]FATAL:[/] no healthy cluster to attack: {exc}")
        raise typer.Exit(code=2) from exc

    findings: list[Violation] = []
    failure: Exception | None = None
    t0 = time.time()
    try:
        if bank_only:
            console.print(f"[bold yellow]--bank-only:[/] running step 8 with attack={attack} only")
            step_bank_transfer(history, console, rng, attack, transfers)
        else:
            step_baseline(history, console)
            step_kill_leader(history, console)
            step_pause_random(history, console, rng)
            step_network_partition_leader(history, console)
            step_majority_loss(history, console)
            step_full_restart(history, console)
            step_final_steady(history, console)
            step_bank_transfer(history, console, rng, attack, transfers)
            step_concurrent_contention(history, console)
            step_monotonic_read_session(history, console)
    except settle.ClusterNotSettled as exc:
        findings.append(Violation("I4", f"The nodes never came to agree again: {exc}"))
    except NO_VERDICT as exc:
        failure = exc
        with contextlib.suppress(*NO_VERDICT):
            recover()

    elapsed = time.time() - t0
    console.print(f"\nFault schedule ended after {elapsed:.0f}s.")

    if bank_only:
        # In bank-only mode the `jepsen` table is empty, so the regular
        # post-recovery read would falsely return None. We only care about
        # B1-B4, which query `bank_accounts` and the ledger directly. Provide
        # empty stubs for the jepsen-derived layers so the summary table still
        # renders cleanly and we skip irrelevant invariant checks.
        db_final: set[int] = set()
        db_total: int | None = 0
        db_distinct: int | None = 0
        findings.extend(check_bank_invariants())
        logs_path = artifact_path / "docker-compose.log"
        run_cmd(f"docker compose logs --no-color > {logs_path} 2>&1", timeout=30)
        console.print(f"Logs written to {logs_path}")
    else:
        console.print("Reading final DB state…")
        try:
            db_final = await_all_from_db()
        except WaitTimeout as exc:
            console.print(f"[bold red]FATAL:[/] {failure or findings or exc}")
            log_path = artifact_path / "docker-compose.log"
            run_cmd(f"docker compose logs --no-color > {log_path} 2>&1", timeout=30)
            raise typer.Exit(code=2) from exc

        db_total, db_distinct = check_duplicates()

        findings.extend(check_invariants(history, db_final, db_total, db_distinct))

        # ── Layer 2: log grep checks (L0, L2-L3) ────────────────────────────
        logs_path = artifact_path / "docker-compose.log"
        run_cmd(f"docker compose logs --no-color > {logs_path} 2>&1", timeout=30)
        console.print(f"Logs written to {logs_path}")
        findings.extend(
            _check_log_grep(
                logs_path,
                quorum_loss_windows=sum(1 for fw in history.faults if fw.is_quorum_loss),
            )
        )

        # ── Layer 3: bank transfer invariants (B1-B4) ───────────────────────
        findings.extend(check_bank_invariants())

        # ── Layer 4: concurrent same-row contention invariant (C1) ──────────
        findings.extend(check_contention_invariant())

        # ── Layer 5: monotonic-read session invariant (M1) ──────────────────
        findings.extend(check_monotonic_read_invariant())

    violations = [f for f in findings if f.severity == SEVERITY_FATAL]
    observations = [f for f in findings if f.severity == SEVERITY_WARN]

    # ── Summary table ────────────────────────────────────────────────────────
    console.print()
    t = Table(title="Correctness Lite Results", show_lines=False)
    t.add_column("Metric", style="bold")
    t.add_column("Value", justify="right")

    t.add_row("Attempted", str(history.total_attempted))
    t.add_row("Acked", str(len(history.acked_set)))
    t.add_row("Errored", str(len(history.errored_set)))
    t.add_row("Indeterminate", str(len(history.indeterminate_set)))
    t.add_row("In DB (final)", str(len(db_final)))
    t.add_row("Indeterminate→committed", str(len(db_final & history.indeterminate_set)))
    t.add_row("Unclassified errors (insert/transfer)", str(history.unclassified_attempts))
    t.add_row("Transfers attempted", str(len(history.transfers)))
    t.add_row(
        "Transfers acked / indeterminate",
        f"{sum(1 for tr in history.transfers if tr.outcome == 'acked')} / "
        f"{sum(1 for tr in history.transfers if tr.outcome == 'indeterminate')}",
    )
    t.add_row("Fault windows", str(len(history.faults)))
    t.add_row("Intermediate snapshots", str(len(history.snapshots)))
    t.add_row("Wall clock", f"{elapsed:.0f}s")

    inv_ids: tuple[str, ...]
    warn_ids: tuple[str, ...]
    if bank_only:
        # Only these were actually evaluated; anything else
        # would be a misleading green check.
        inv_ids = ("I4", "B1", "B2", "B3", "B4")
        warn_ids = ()
    else:
        inv_ids = (
            "I1",
            "I2",
            "I3",
            "I4",
            "I5",
            "I6",
            "I7",
            "L0",
            "L2",
            "L3",
            "B1",
            "B2",
            "B3",
            "B4",
            "C1",
            "M1",
        )
        warn_ids = ("I5-WARN", "L3-WARN")
    for inv_id in inv_ids:
        v = next((vv for vv in violations if vv.invariant == inv_id), None)
        if v is None:
            t.add_row(inv_id, "[green]PASS ✓[/]")
        else:
            t.add_row(inv_id, f"[red]FAIL ✗  {v.message}[/]")
    for warn_id in warn_ids:
        o = next((oo for oo in observations if oo.invariant == warn_id), None)
        if o is None:
            t.add_row(warn_id, "[green]none[/]")
        else:
            t.add_row(warn_id, f"[yellow]WARN  {o.message}[/]")

    verdict = "PASS" if not violations else "FAIL"
    verdict_style = "[bold green]PASS[/]" if not violations else "[bold red]FAIL[/]"
    t.add_row("Verdict", verdict_style)
    console.print(t)
    console.print()

    if violations:
        console.print("[bold red]INVARIANT VIOLATIONS DETAIL (FATAL):[/]")
        for v in violations:
            console.print(f"  [{v.invariant}] {v.message}")
            if v.evidence is not None:
                console.print(f"       evidence: {v.evidence}")

    if observations:
        console.print(
            "[bold yellow]OBSERVATIONS (WARN — reported, does not affect the verdict):[/]"
        )
        for o in observations:
            console.print(f"  [{o.invariant}] {o.message}")
            if o.evidence is not None:
                console.print(f"       evidence: {o.evidence}")

    # ── Artifact dump ────────────────────────────────────────────────────────
    results = {
        "verdict": verdict,
        "seed": run_seed,
        "attack": attack,
        "replay": replay,
        "attempted": history.total_attempted,
        "acked": len(history.acked_set),
        "errored": len(history.errored_set),
        "indeterminate": len(history.indeterminate_set),
        "in_db_final": len(db_final),
        "unclassified_errors": history.unclassified_attempts,
        "elapsed_seconds": round(elapsed, 1),
        "violations": [
            {"invariant": v.invariant, "message": v.message, "evidence": str(v.evidence)}
            for v in violations
        ],
        "observations": [
            {"invariant": o.invariant, "message": o.message, "evidence": str(o.evidence)}
            for o in observations
        ],
        "transfers": [
            {
                "transfer_id": tr.transfer_id,
                "from_id": tr.from_id,
                "to_id": tr.to_id,
                "amount": tr.amount,
                "outcome": tr.outcome,
                "reason": tr.reason,
                "port": tr.port,
            }
            for tr in history.transfers
        ],
        "fault_windows": [
            {
                "kind": fw.kind,
                "detail": fw.detail,
                "duration_s": round(fw.end_ts - fw.start_ts, 3) if fw.end_ts else None,
            }
            for fw in history.faults
        ],
        "intermediate_snapshots": [
            {
                "after": s.after_fault,
                "acked_before": len(s.acked_before),
                "in_db": len(s.db_contents),
                "missing": sorted(s.acked_before - s.db_contents),
            }
            for s in history.snapshots
        ],
        "acked_set": sorted(history.acked_set),
        "errored_set": sorted(history.errored_set),
        "indeterminate_set": sorted(history.indeterminate_set),
        "db_final": sorted(db_final),
    }
    results_path = artifact_path / "results.json"
    results_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    console.print(f"Results written to {results_path}")

    # A fault that failed to inject makes this run prove nothing: the invariants
    # would be checked against a window where nothing happened. Exit 2 (infra),
    # distinct from 1 (a real violation), and only after the artifacts are on
    # disk so the failure is debuggable.
    if failure is not None:
        console.print(
            "\n[bold red]FATAL:[/] the schedule was not carried out, so the invariants "
            f"above were checked against part of it: {type(failure).__name__}: {failure}"
        )
        console.print(f"Replay: {replay}", soft_wrap=True)
        raise typer.Exit(code=2)

    if violations:
        console.print(f"\nReplay: {replay}", soft_wrap=True)
    raise typer.Exit(code=0 if not violations else 1)


if __name__ == "__main__":
    app()
