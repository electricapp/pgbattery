"""What every attack waits for: the state its fault was to bring about."""

from __future__ import annotations

from collections.abc import Callable
from typing import Final

import fault_primitives as fp
from linreg.cluster import NODES
from waiting import T, WaitTimeout, await_until

EFFECT_TIMEOUT_S: Final[float] = 120.0
"""Ends a hang. The longest failover takes a small part of it."""


def await_effect(probe: Callable[[], T | None], what: str) -> T:
    try:
        return await_until(probe, budget=EFFECT_TIMEOUT_S, describe=what, interval=0.2)
    except WaitTimeout as exc:
        raise fp.FaultEffectNotObserved(f"no {exc}") from exc


def current_leader(*instead_of: str) -> str:
    """Whoever may write, once that is none of `instead_of`. Each node is asked
    of its own lease: the management API names a dead leader until there is a
    new one, and a fault aimed at that one hits nothing."""
    others = [node for node in NODES if node not in instead_of]
    return await_effect(lambda: fp.find_lease_holder(others), f"lease held by one of {others}")
