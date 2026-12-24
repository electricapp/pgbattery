"""Durations as multiples of the timers the binary runs on.

A fault held for a literal number of seconds stops straddling the boundary it
was tuned for the day the constant behind that boundary moves, and nothing
says so. A `Span` is one or more timers, each with its multiple, resolved
against the constants read from the Rust source. The matrix writes one as
text: `"2 x election_max"`, or several joined by ` + `.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from functools import cache
from typing import Final

import fault_primitives as fp


class Timer(StrEnum):
    """A timer of the running system that a duration can be stated against."""

    HEARTBEAT = "heartbeat"
    QUORUM_TIMEOUT = "quorum_timeout"
    """A leader unheard this long gives its lease up."""
    LEASE = "lease"
    """The most write authority a leader can have left, and how long a
    follower goes on naming a leader it no longer hears."""
    ELECTION_MAX = "election_max"
    """Latest a voter first campaigns after it last heard its leader."""
    REPLICA_CHECK = "replica_check"
    """The reconciler's pass, and its probe of WAL positions and sync state."""
    PEER_LIVENESS = "peer_liveness"
    """PostgreSQL drops a peer that has been silent this long."""
    POSITION_FRESHNESS = "position_freshness"
    """A reported WAL position older than this no longer counts."""
    SLOT_ENSURE = "slot_ensure"
    """The reconciler's pass over replication slots."""


_TIMER_MS: Final[Mapping[Timer, Callable[[fp.SystemTimings], int]]] = {
    Timer.HEARTBEAT: lambda t: t.heartbeat_interval_ms,
    Timer.QUORUM_TIMEOUT: lambda t: t.quorum_timeout_ms,
    Timer.LEASE: lambda t: t.lease_duration_ms,
    Timer.ELECTION_MAX: lambda t: t.latest_campaign_ms,
    Timer.REPLICA_CHECK: lambda t: t.replica_check_interval_ms,
    Timer.PEER_LIVENESS: lambda t: t.peer_liveness_ms,
    Timer.POSITION_FRESHNESS: lambda t: t.position_freshness_ms,
    Timer.SLOT_ENSURE: lambda t: t.slot_ensure_interval_ms,
}

_TERM: Final[re.Pattern[str]] = re.compile(r"(\d+(?:\.\d+)?) x ([a-z_]+)")


class SpanError(ValueError):
    """The text names no duration the running system has."""


@cache
def shipped_timings() -> fp.SystemTimings:
    """The repository's timings, read once per process."""
    return fp.read_system_timings()


@dataclass(frozen=True)
class Span:
    """A duration stated against the system's own timers."""

    terms: tuple[tuple[float, Timer], ...]

    @classmethod
    def parse(cls, text: str) -> Span:
        terms: list[tuple[float, Timer]] = []
        for part in text.split("+"):
            match = _TERM.fullmatch(part.strip())
            if match is None:
                raise SpanError(f"{text!r} is not a span: write '2 x lease'")
            times, name = match.groups()
            try:
                terms.append((float(times), Timer(name)))
            except ValueError:
                known = ", ".join(Timer)
                raise SpanError(f"{text!r} names no timer {name!r}; there are {known}") from None
        return cls(tuple(terms))

    def ms(self, timings: fp.SystemTimings | None = None) -> int:
        resolved = timings or shipped_timings()
        return round(sum(times * _TIMER_MS[timer](resolved) for times, timer in self.terms))

    def seconds(self) -> float:
        return self.ms() / 1_000

    def __str__(self) -> str:
        return " + ".join(f"{times:g} x {timer}" for times, timer in self.terms)


def hold(span: str) -> None:
    """Keep the fault in force around this call for `span`: how long it lasts is
    the input. What it was held for is still to be shown, by what comes after."""
    time.sleep(Span.parse(span).seconds())  # input: the span
