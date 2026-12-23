"""Per-key consistency checkers: strict WGL linearizability and the weak
no-phantom-read check."""

from __future__ import annotations

import math
from typing import Final

from linreg.records import Op

WGL_MAX_EXPLORED_STATES: Final[int] = 250_000
"""Search states WGL may explore per key before giving up and saying so.

Counted states rather than wall-clock so a verdict is a function of the
history alone: the same `--seed` replays to the same answer on a loaded
laptop and on CI. A wall-clock deadline would make coverage depend on
machine speed, which is how an unchecked key starts reading as a pass.
"""


def _is_weakly_consistent(ops: list[Op]) -> tuple[bool, str]:
    """Fast structural check that runs in O(n) on histories of any size.

    A value is *installable* if it is the initial 0 or the target of a write
    or CAS that could have reached the register: acked (`result is True`) or
    pending (`result is None` — timed out or the connection died, so it may
    have landed). A definitely-rejected op (`result is False`) is excluded:
    PG refused the statement, or the CAS witness did not match, so that value
    never entered the register through any legitimate path.

    Excluding rejected values cannot produce a false positive from value
    collisions: the installable set is a union, so a value written by both a
    rejected and an acked/pending op stays in it. It only drops out when NO
    op that could have taken effect ever wrote it.

    Verifies two properties:

      W-1 (no phantom reads): every value returned by a successful read is
          installable. A read returning a value no client could have written
          indicates split-brain, a fenced node still serving writes, or
          memory corruption.

      W-2 (no impossible CAS commit): every committed CAS observed an
          installable witness. If a CAS commits on a witness nothing could
          have installed, the cluster fabricated the witness.

    Weaker than WGL (doesn't check real-time ordering), but tractable at
    any scale and catches the loudest split-brain symptoms.
    """
    legit_values = {0}
    for op in ops:
        if op.write_val is not None and op.result is not False:
            legit_values.add(op.write_val)

    for op in ops:
        if op.kind == "read" and op.result is not None and op.result not in legit_values:
            return False, (
                f"phantom read: value {op.result!r} is not installable "
                "(no acked or pending write ever wrote it)"
            )
        if (
            op.kind == "cas"
            and op.result is True
            and op.cas_old is not None
            and op.cas_old not in legit_values
        ):
            return False, f"impossible CAS commit on witness {op.cas_old!r} (not installable)"

    return True, f"weakly-consistent ({len(legit_values)} installable values)"


def _matters(op: Op, observed: set[int]) -> bool:
    """Whether `op` can decide a verdict.

    `False` never touched the register, and a mismatch and a refusal look the
    same, so it constrains nothing. An op that never answered may have landed,
    but if nobody saw its value it fits at the end of any order.
    """
    if op.result is None:
        return op.write_val in observed
    return op.result is not False


def _value_after(op: Op, current: int) -> int | None:
    """The register after `op`, or `None` if `op` cannot come next.

    An unanswered CAS on another witness is one that found a mismatch.
    """
    if op.kind == "read":
        return current if op.result == current else None
    if op.kind == "cas" and op.cas_old != current:
        return None if op.result is True else current
    return op.write_val


def _is_linearizable(
    ops: list[Op], *, max_states: int = WGL_MAX_EXPLORED_STATES
) -> tuple[bool | None, str]:
    """WGL search over a single-register history. Returns (ok, reason).

    `ok` is True, False (no valid total order exists), or None: the search hit
    `max_states` and the key is unchecked. None is not a pass, and callers must
    surface it. The whole history is searched: a window would have to guess the
    value it starts from, and would vouch for operations it never looked at.
    """
    observed = {op.result for op in ops if op.kind == "read" and op.result is not None}
    observed |= {op.cas_old for op in ops if op.cas_old is not None and op.result is not False}
    history = sorted((op for op in ops if _matters(op, observed)), key=lambda op: op.invoke_ts)
    ends = [math.inf if op.return_ts is None else op.return_ts for op in history]

    # A state is the ops not yet placed, as a bit mask, and the register value.
    start = ((1 << len(history)) - 1, 0)
    stack, seen = [start], {start}
    explored = 0
    while stack:
        remaining, value = stack.pop()
        if not remaining:
            return True, "linearizable"
        explored += 1
        if explored > max_states:
            return None, (
                f"UNCHECKED: search exceeded {max_states:,} states on {len(history)} ops "
                f"({ends.count(math.inf)} pending). "
                "Shorten --duration, lower --workers, or use --check weak."
            )
        # Next can be any op invoked before every remaining one has returned.
        first_return = math.inf
        for i in range((remaining & -remaining).bit_length() - 1, len(history)):
            if history[i].invoke_ts > first_return:
                break
            if not remaining >> i & 1:
                continue
            first_return = min(first_return, ends[i])
            after = _value_after(history[i], value)
            if after is None:
                continue
            state = (remaining & ~(1 << i), after)
            if state not in seen:
                seen.add(state)
                stack.append(state)
    return False, "no total order satisfies real-time + sequential register semantics"
