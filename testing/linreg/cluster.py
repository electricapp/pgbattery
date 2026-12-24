"""Shell execution against the running compose cluster."""

from __future__ import annotations

import subprocess
from typing import Final

import topology

# Derived from the compose file, not restated here: the ports and service names
# used to be declared independently in this module, `fault_primitives.py`,
# `correctness_lite.py`, and `dual_writability_prober.py`, so a port change in
# compose left four harnesses quietly talking to nothing.
NODES: Final[list[str]] = list(topology.NODES)
GATEWAY_PORTS: Final[list[int]] = list(topology.GATEWAY_PORTS)


def run_cmd(cmd: str, timeout: int = 30) -> tuple[int, str, str]:
    """Run a shell command, return (rc, stdout, stderr). -1 rc on timeout."""
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return -1, "", "timeout"
    return r.returncode, r.stdout, r.stderr
