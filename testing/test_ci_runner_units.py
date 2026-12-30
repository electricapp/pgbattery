#!/usr/bin/env -S uv run --project testing python
"""Unit tests for the pgbattery CI runner and matrix linter.

Covers the parts of ``ci_runner.py`` and ``lint_matrix.py`` that must hold
without a cluster: shell-timeout resolution and reporting, cleanup-failure
aggregation, fault-effect verification predicates and command classification,
and the contract-reference policy.

Every test is a module-level ``test_*`` function using plain ``assert``, so this
file runs standalone (``./testing/test_ci_runner_units.py``) and under pytest if
it is available.  No docker, no cluster, no network.

Exit codes:
    0: All tests passed.
    1: One or more tests failed.
"""

from __future__ import annotations

import json
import os
import shlex
import signal
import subprocess
import sys
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any
from unittest import mock

from pydantic import ValidationError
from rich.console import Console
from rich.table import Table

sys.path.insert(0, str(Path(__file__).resolve().parent))

import ci_runner
import fault_primitives as fp
import lint_matrix
import topology
from waiting import await_until

PROJECT_ROOT = Path(__file__).resolve().parent.parent
MATRIX_PATH = PROJECT_ROOT / "testing" / "ci_matrix.yaml"
CONTRACTS_PATH = PROJECT_ROOT / "docs" / "CONTRACTS.md"


# ---------------------------------------------------------------------------
# Test doubles
# ---------------------------------------------------------------------------


class StubRunner(ci_runner.CIRunner):
    """A ``CIRunner`` whose docker-touching operations are recorded, not run.

    Attributes:
        executed: ``(phase, index, step_type)`` for every dispatched step.
        fail_steps: ``(phase, index)`` pairs that should raise when dispatched.
        snapshots: Labels passed to :meth:`_collect_snapshot`.
        failure_logs: Case ids passed to :meth:`_collect_failure_logs`.
        probe_handler: Optional canned-probe function keyed on the probe
            command; when unset, probing raises to catch unexpected probes.
    """

    # Canned probe output never changes, so retrying it only burns wall clock.
    verify_retry_scale = 0.0
    verify_poll_interval_sec = 0.0

    def __init__(self, artifact_dir: Path) -> None:
        super().__init__(
            project_root=PROJECT_ROOT,
            matrix_path=MATRIX_PATH,
            suite="ha-parallel",
            case_filter=None,
            artifact_dir=artifact_dir,
            build_images=False,
            keep_cluster_on_failure=False,
            console=Console(quiet=True),
        )
        self.executed: list[tuple[str, int, str]] = []
        self.fail_steps: set[tuple[str, int]] = set()
        self.snapshots: list[str] = []
        self.failure_logs: list[str] = []
        self.probe_handler: Callable[[str], ci_runner.ProbeResult] | None = None

    def _execute_step(self, step: dict[str, Any], case_id: str, phase: str, index: int) -> None:
        self.executed.append((phase, index, str(step.get("type", "?"))))
        if (phase, index) in self.fail_steps:
            raise ci_runner.RunnerError(f"stub failure in {phase} step {index}")

    def _collect_snapshot(self, label: str) -> None:
        self.snapshots.append(label)

    def _collect_failure_logs(self, case_id: str) -> None:
        self.failure_logs.append(case_id)

    def _probe(self, command: str, log_path: Path) -> ci_runner.ProbeResult:
        if self.probe_handler is None:
            raise AssertionError(f"unexpected probe: {command}")
        return self.probe_handler(command)


class DispatchRunner(StubRunner):
    """Stub that dispatches steps for real while spawning no shell at all.

    Attributes:
        shell_commands: ``(command, timeout_sec)`` for every shell invocation.
        verified: ``(intent, prestate)`` for every fault verification triggered.
    """

    def __init__(self, artifact_dir: Path) -> None:
        super().__init__(artifact_dir)
        self.shell_commands: list[tuple[str, int]] = []
        self.verified: list[tuple[ci_runner.FaultIntent, dict[str, Any]]] = []

    def _execute_step(self, step: dict[str, Any], case_id: str, phase: str, index: int) -> None:
        ci_runner.CIRunner._execute_step(self, step, case_id, phase, index)

    def _run_shell(
        self,
        command: str,
        log_path: Path,
        expect_exit: int | list[int] | None = 0,
        timeout_sec: int = ci_runner.DEFAULT_SHELL_TIMEOUT_SEC,
        render: bool = True,
        stdin_text: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        self.shell_commands.append((command, timeout_sec))
        self._write_text(log_path, command)
        return subprocess.CompletedProcess(args=command, returncode=0, stdout="", stderr="")

    def _verify_fault_intent(
        self,
        intent: ci_runner.FaultIntent,
        prestate: dict[str, ci_runner.ContainerRunState | None],
        step_log: Path,
    ) -> None:
        self.verified.append((intent, dict(prestate)))


class ClusterStartRunner(StubRunner):
    """Records what `_start_cluster` asks of the cluster before a case runs."""

    def __init__(self, artifact_dir: Path) -> None:
        super().__init__(artifact_dir)
        self.waits: list[dict[str, Any]] = []

    def _wait_for_cluster(
        self,
        expected_nodes: int,
        expected_leaders: int,
        timeout_sec: int,
        leader_not: int | None = None,
        leader_equals: int | None = None,
        require_replication_health: bool = False,
        min_healthy_replicas: int = 1,
        live_nodes: int | None = None,
    ) -> None:
        self.waits.append(
            {
                "expected_nodes": expected_nodes,
                "expected_leaders": expected_leaders,
                "require_replication_health": require_replication_health,
            }
        )
        if self.never_forms:
            raise ci_runner.RunnerError("Timed out waiting: observed nodes=3, leaders=0")

    never_forms = False
    restart_counts = "/pgbattery-node1-1 0\n/pgbattery-node2-1 0\n"

    def _run_shell(self, *_args: Any, **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(
            args="", returncode=0, stdout=self.restart_counts, stderr=""
        )


class AbortingSuiteRunner(ClusterStartRunner):
    """Runs a reuse-cluster suite whose second case fails, without docker.

    Attributes:
        ran: Case ids `run` actually dispatched.
    """

    def __init__(self, artifact_dir: Path) -> None:
        super().__init__(artifact_dir)
        self.suite_name = "ha-controlplane-pr"
        self.suite_config = self.matrix.suites[self.suite_name]
        self.selected_case_ids = ["first", "second", "third", "fourth"]
        self.ran: list[str] = []
        self.started: list[str] = []

    def _run_case(self, case_id: str) -> bool:
        self.ran.append(case_id)
        if case_id == "second":
            self.failed = True
            self.summary.append(
                ci_runner.CaseSummary(case_id=case_id, passed=False, detail="stub failure")
            )
            return False
        self.summary.append(ci_runner.CaseSummary(case_id=case_id, passed=True, detail="0.0s"))
        return True

    def _start_cluster(self, label: str) -> None:
        self.started.append(label)

    def _stop_cluster(self, label: str) -> None:
        return None

    def _check_log_budget(self, label: str) -> None:
        return None

    def _save_run_summary(self) -> None:
        return None


class WritableProbeRunner(StubRunner):
    """Answers the writable probe from a queue of thunks.

    A thunk that raises models the attempt being killed at its per-attempt
    budget, which is what a commit blocked on a severed synchronous standby
    does to it.

    Attributes:
        attempts: How many probe attempts were made.
    """

    def __init__(
        self,
        artifact_dir: Path,
        replies: Sequence[Callable[[], subprocess.CompletedProcess[str]]],
    ) -> None:
        super().__init__(artifact_dir)
        self.replies = list(replies)
        self.attempts = 0

    def _run_shell(
        self,
        command: str,
        log_path: Path,
        expect_exit: int | list[int] | None = 0,
        timeout_sec: int = ci_runner.DEFAULT_SHELL_TIMEOUT_SEC,
        render: bool = True,
        stdin_text: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        self.attempts += 1
        reply: subprocess.CompletedProcess[str] = self.replies[
            min(self.attempts - 1, len(self.replies) - 1)
        ]()
        return reply


def probe_accepted() -> subprocess.CompletedProcess[str]:
    """A probe attempt the node answered by taking the write."""
    return subprocess.CompletedProcess(args="", returncode=0, stdout="", stderr="")


def probe_killed_at_its_budget() -> subprocess.CompletedProcess[str]:
    """A probe attempt that hung and was killed."""
    raise ci_runner.RunnerError("STEP TIMEOUT: command exceeded 15s and was killed")


def make_runner() -> StubRunner:
    """Build a stub runner writing artifacts to a throwaway directory."""
    return StubRunner(Path(tempfile.mkdtemp(prefix="ci-runner-units-")))


def make_dispatch_runner() -> DispatchRunner:
    """Build a step-dispatching stub runner writing to a throwaway directory."""
    return DispatchRunner(Path(tempfile.mkdtemp(prefix="ci-runner-dispatch-")))


def probe(stdout: str = "", exit_code: int = 0, stderr: str = "") -> ci_runner.ProbeResult:
    """Build a canned probe result."""
    return ci_runner.ProbeResult(exit_code=exit_code, stdout=stdout, stderr=stderr)


def assert_raises(
    exc_type: type[BaseException], fn: Callable[[], object], needle: str = ""
) -> BaseException:
    """Assert ``fn`` raises ``exc_type`` whose message contains ``needle``."""
    try:
        fn()
    except exc_type as exc:
        assert needle in str(exc), f"expected {needle!r} in {str(exc)!r}"
        return exc
    raise AssertionError(f"expected {exc_type.__name__} (needle={needle!r}) but nothing was raised")


# ---------------------------------------------------------------------------
# Defect 1 — shell timeouts
# ---------------------------------------------------------------------------


def test_default_shell_timeout_is_finite_and_generous() -> None:
    assert 60 <= ci_runner.DEFAULT_SHELL_TIMEOUT_SEC <= 1800
    assert ci_runner.CLUSTER_LIFECYCLE_TIMEOUT_SEC >= ci_runner.DEFAULT_SHELL_TIMEOUT_SEC


def test_resolve_shell_timeout_uses_default_when_unset() -> None:
    assert ci_runner.resolve_shell_timeout({"type": "cmd"}) == ci_runner.DEFAULT_SHELL_TIMEOUT_SEC
    assert ci_runner.resolve_shell_timeout({"type": "cmd"}, default=42) == 42


def test_resolve_shell_timeout_honours_per_step_override() -> None:
    assert ci_runner.resolve_shell_timeout({"shell_timeout_sec": 30}) == 30
    # `timeout_sec` is the accepted alias for steps that do not use it for polling.
    assert ci_runner.resolve_shell_timeout({"timeout_sec": 45}) == 45
    # The canonical key wins when both are present.
    assert ci_runner.resolve_shell_timeout({"shell_timeout_sec": 5, "timeout_sec": 900}) == 5
    # JSON numbers arrive as floats.
    assert ci_runner.resolve_shell_timeout({"shell_timeout_sec": 90.0}) == 90


def test_resolve_shell_timeout_rejects_nonsense() -> None:
    def resolving(value: Any) -> Callable[[], int]:
        return lambda: ci_runner.resolve_shell_timeout({"shell_timeout_sec": value})

    for bad in [0, -1, True, "30", 1.5, object()]:
        assert_raises(ci_runner.RunnerError, resolving(bad), "shell_timeout_sec")


def test_case_config_rejects_bad_step_timeout_at_parse_time() -> None:
    assert_raises(
        ValidationError,
        lambda: ci_runner.CaseConfig.model_validate(
            {"id": "c", "actions": [{"type": "cmd", "cmd": "true", "shell_timeout_sec": -5}]}
        ),
        "must be > 0",
    )
    good = ci_runner.CaseConfig.model_validate(
        {"id": "c", "actions": [{"type": "cmd", "cmd": "true", "shell_timeout_sec": 30}]}
    )
    assert good.actions[0]["shell_timeout_sec"] == 30


def test_case_config_rejects_step_without_type() -> None:
    assert_raises(
        ValidationError,
        lambda: ci_runner.CaseConfig.model_validate({"id": "c", "actions": [{"cmd": "true"}]}),
        "missing a non-empty 'type'",
    )


def test_format_timeout_failure_is_loud_and_keeps_partial_output() -> None:
    message = ci_runner.format_timeout_failure(
        "docker compose exec -T node1 psql", 600, "partial-stdout", None
    )
    assert message.startswith("STEP TIMEOUT: command exceeded 600s and was killed")
    assert "docker compose exec -T node1 psql" in message
    assert "partial-stdout" in message
    assert "--- partial stderr ---" in message
    assert "<empty>" in message


def test_tail_text_truncates_but_keeps_the_end() -> None:
    assert ci_runner.tail_text(None) == "<empty>"
    assert ci_runner.tail_text("short", limit=10) == "short"
    tailed = ci_runner.tail_text("a" * 50 + "END", limit=5)
    assert tailed.endswith("aaEND")
    assert "truncated 48 chars" in tailed


HANG = "tail -f /dev/null"


def timed_out(command: str, stdin_text: str | None = None) -> str:
    """What the runner reports of a command that touches `$HUNG` and hangs. Its
    deadline is reached then, however long it took to get there."""
    runner = make_runner()
    hung = runner.artifact_dir / "hung"
    runner.env["HUNG"] = str(hung)
    communicate = subprocess.Popen.communicate

    def at_the_deadline(
        self: subprocess.Popen[str], input: str | None = None, timeout: float | None = None
    ) -> tuple[str, str]:
        if not hung.exists():
            await_until(lambda: hung.exists() or None, budget=60.0, describe="hang", interval=0.01)
            timeout = 0.0
        return communicate(self, input, timeout)

    # expect_exit=None means "any exit code is fine" — a hang must still fail.
    log_path = runner.artifact_dir / "timeout.log"
    with mock.patch.object(subprocess.Popen, "communicate", at_the_deadline):
        exc = assert_raises(
            ci_runner.RunnerError,
            lambda: runner._run_shell(command, log_path, expect_exit=None, stdin_text=stdin_text),
            "STEP TIMEOUT",
        )
    assert "STEP TIMEOUT" in log_path.read_text(encoding="utf-8")
    return str(exc)


def test_run_shell_timeout_reports_partial_output() -> None:
    # `exec` makes the hung process the one we kill, so its inherited pipe
    # closes and the already-written output can be drained.
    message = timed_out(f"printf 'wrote-this-before-hanging\\n'; touch $HUNG; exec {HANG}")
    assert HANG in message
    assert "wrote-this-before-hanging" in message.split("--- partial stdout ---", 1)[1]


def test_run_shell_failure_message_carries_the_output() -> None:
    """A non-zero exit must report what the command said, not just its code.

    The artifact file has it, but CI logs show only the raised message; without
    the output there, every failure costs an artifact download to diagnose.
    """
    runner = make_runner()
    # The needles are computed by the command, not spelled in it: the failure
    # message echoes the command, so a literal needle would match that instead
    # and pass whether or not the output was ever captured.
    exc = assert_raises(
        ci_runner.RunnerError,
        lambda: runner._run_shell(
            "printf 'out%s\\n' \"$(expr 40 + 2)\"; "
            "printf 'err%s\\n' \"$(expr 40 + 3)\" >&2; exit 3",
            runner.artifact_dir / "exit-output.log",
            expect_exit=0,
            timeout_sec=30,
        ),
        "exit code 3",
    )
    message = str(exc)
    assert "out42" in message, message
    assert "err43" in message, message


def test_run_shell_timeout_drains_output_a_grandchild_is_holding() -> None:
    """A hung grandchild must not take the partial output down with it.

    Every real step is a process tree (uv -> python -> docker).  Killing only
    the direct child leaves the pipe open in the grandchild, and the drain
    times out with the evidence still in it.
    """
    message = timed_out(f"printf 'wrote-this-before-hanging\\n'; {HANG} & touch $HUNG; {HANG}")
    assert "wrote-this-before-hanging" in message.split("--- partial stdout ---", 1)[1]


def test_a_process_that_missed_the_kill_is_killed_too() -> None:
    """One forked while the signal goes round its group does not get it. It
    would run on after the step, and hold the pipe with the partial output."""
    killpg = os.killpg
    missed: list[int] = []

    def reaches_only_the_shell(group: int, sig: int) -> None:
        if missed:
            killpg(group, sig)
        else:
            missed.append(group)
            os.kill(group, sig)

    with mock.patch.object(os, "killpg", reaches_only_the_shell):
        message = timed_out(f"printf 'wrote-this\\n'; {HANG} & touch $HUNG; wait")
    # Finds nobody, and ends whoever it does find.
    assert_raises(ProcessLookupError, lambda: killpg(missed[0], signal.SIGKILL), "")
    assert "wrote-this" in message.split("--- partial stdout ---", 1)[1]


def test_run_shell_does_not_lose_buffered_output_from_a_python_child() -> None:
    """Python block-buffers stdout to a pipe; a killed child loses the buffer.

    The harnesses are Python, so without unbuffered output a timeout reports
    nothing at all about where the harness got to.
    """
    script = (
        "print('printed-before-the-hang'); import os, signal; "
        "open(os.environ['HUNG'], 'w').close(); signal.pause()"
    )
    message = timed_out(f"exec {shlex.quote(sys.executable)} -c {shlex.quote(script)}")
    assert "printed-before-the-hang" in message.split("--- partial stdout ---", 1)[1]


def test_interrupting_a_step_kills_its_process_group() -> None:
    """Ctrl-C reaches the runner, not the step's own group.

    Steps run in a new session so a timeout can kill the whole tree; the cost
    is that an interrupt no longer propagates, and the runner has to pass it on
    or leave docker compose orphaned.
    """
    runner = make_runner()
    killed: list[object] = []

    class InterruptingPopen:
        pid = 4242
        returncode = 0

        def __init__(self, *_a: Any, **_kw: Any) -> None:
            pass

        def __enter__(self) -> InterruptingPopen:
            return self

        def __exit__(self, *_a: Any) -> None:
            return None

        def communicate(self, *_a: Any, **_kw: Any) -> tuple[str, str]:
            raise KeyboardInterrupt

        def kill(self) -> None:
            return None

    with (
        mock.patch.object(subprocess, "Popen", InterruptingPopen),
        mock.patch.object(ci_runner, "kill_process_group", killed.append),
    ):
        try:
            runner._run_shell("true", runner.artifact_dir / "interrupt.log", timeout_sec=5)
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError("the interrupt must propagate to the caller")
    assert killed, "the step's process group must be killed on interrupt"


def test_diagnostics_do_not_use_compose_when_the_case_owns_the_topology() -> None:
    """`docker compose` names the runner's project, not the case's.

    Upgrade-proof cases bring up their own compose file, so compose-scoped
    diagnostics collect an empty log for the wrong project.
    """
    runner = make_runner()
    runner.suite_config.manage_cluster = False
    commands = [cmd for cmd, _ in runner._diagnostic_commands()]
    assert not any(c.startswith("docker compose") for c in commands), commands
    assert any("docker ps" in c for c in commands), commands


def test_diagnostics_use_compose_when_the_runner_owns_the_topology() -> None:
    runner = make_runner()
    runner.suite_config.manage_cluster = True
    commands = [cmd for cmd, _ in runner._diagnostic_commands()]
    assert any(c.startswith("docker compose logs") for c in commands), commands


def test_run_shell_still_returns_normally_within_budget() -> None:
    runner = make_runner()
    result = runner._run_shell(
        "echo ok", runner.artifact_dir / "ok.log", expect_exit=0, timeout_sec=30
    )
    assert result.stdout.strip() == "ok"


def test_run_shell_skips_template_rendering_for_probes() -> None:
    runner = make_runner()
    # Go template braces must not be mistaken for {{ var }} placeholders.
    result = runner._run_shell(
        'echo "{{end}}"', runner.artifact_dir / "probe.log", timeout_sec=30, render=False
    )
    assert result.stdout.strip() == "{{end}}"
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._run_shell(
            'echo "{{end}}"', runner.artifact_dir / "probe2.log", timeout_sec=30
        ),
        "Template variable 'end' is not defined",
    )


def test_stdin_command_delivers_input_and_still_times_out() -> None:
    # The sql step pipes a .sql file through psql on stdin; that path is the
    # same _run_shell, so it inherits the timeout instead of hanging forever.
    runner = make_runner()
    result = runner._run_shell(
        "cat", runner.artifact_dir / "stdin.log", timeout_sec=30, stdin_text="SELECT 1;\n"
    )
    assert result.stdout == "SELECT 1;\n"
    timed_out(f"touch $HUNG; cat > /dev/null; exec {HANG}", stdin_text="SELECT 1;\n")


# ---------------------------------------------------------------------------
# Defect 2 — cleanup must attempt every step
# ---------------------------------------------------------------------------


def _cleanup_steps() -> list[dict[str, Any]]:
    return [
        {"type": "cmd", "cmd": "iptables -D INPUT ..."},
        {"type": "clock_heal", "node": 1},
        {"type": "network_heal", "node": 2},
        {"type": "cmd", "cmd": "docker unpause pgbattery-node1-1"},
    ]


def test_run_cleanup_attempts_every_step_after_a_failure() -> None:
    runner = make_runner()
    runner.fail_steps = {("cleanup", 0)}
    failures = runner._run_cleanup("case-x", _cleanup_steps())
    attempted = [index for phase, index, _ in runner.executed if phase == "cleanup"]
    assert attempted == [0, 1, 2, 3], f"heal steps were skipped: {attempted}"
    assert len(failures) == 1
    assert "cleanup step 00 (cmd)" in failures[0]


def test_run_cleanup_aggregates_multiple_failures() -> None:
    runner = make_runner()
    runner.fail_steps = {("cleanup", 0), ("cleanup", 2)}
    failures = runner._run_cleanup("case-x", _cleanup_steps())
    assert len(runner.executed) == 4
    assert len(failures) == 2
    assert "cleanup step 02 (network_heal)" in failures[1]


def test_run_cleanup_returns_empty_on_success() -> None:
    runner = make_runner()
    assert runner._run_cleanup("case-x", _cleanup_steps()) == []


def test_case_with_failing_cleanup_is_errored_not_passed() -> None:
    runner = make_runner()
    case = ci_runner.CaseConfig.model_validate(
        {
            "id": "cleanup-residue",
            "actions": [{"type": "cmd", "cmd": "true"}],
            "assertions": [{"type": "cmd", "cmd": "true"}],
            "cleanup": _cleanup_steps(),
        }
    )
    runner.case_map[case.id] = case
    runner.fail_steps = {("cleanup", 0)}

    passed = runner._run_case(case.id)

    assert passed is False, "a case whose cleanup failed must not report success"
    assert runner.failed is True, "a cleanup failure must make the suite exit non-zero"
    entry = runner.summary[-1]
    assert entry.status == "ERROR"
    assert entry.passed is True, "assertions did pass; the cleanup is what failed"
    assert len(entry.cleanup_failures) == 1
    cleanup_error = runner._case_dir(case.id) / "cleanup-error.txt"
    assert "cleanup step 00" in cleanup_error.read_text(encoding="utf-8")


def test_a_failed_cleanup_keeps_the_cluster_evidence() -> None:
    # The cluster that would not converge is torn down after the suite, so
    # whatever explains the failure has to be captured while it still runs.
    runner = make_runner()
    case = ci_runner.CaseConfig.model_validate(
        {
            "id": "cleanup-stuck",
            "assertions": [{"type": "cmd", "cmd": "true"}],
            "cleanup": _cleanup_steps(),
        }
    )
    runner.case_map[case.id] = case
    runner.fail_steps = {("cleanup", 1)}

    runner._run_case(case.id)

    assert runner.failure_logs == [case.id], "no logs kept for the cluster that stuck"
    assert f"{case.id}-cleanup-failed" in runner.snapshots


def test_case_with_clean_cleanup_passes() -> None:
    runner = make_runner()
    case = ci_runner.CaseConfig.model_validate(
        {
            "id": "cleanup-ok",
            "assertions": [{"type": "cmd", "cmd": "true"}],
            "cleanup": _cleanup_steps(),
        }
    )
    runner.case_map[case.id] = case
    assert runner._run_case(case.id) is True
    assert runner.summary[-1].status == "PASS"
    assert runner.failed is False


def test_failing_assertion_still_runs_all_cleanup() -> None:
    runner = make_runner()
    case = ci_runner.CaseConfig.model_validate(
        {
            "id": "assert-fails",
            "assertions": [{"type": "cmd", "cmd": "false"}],
            "cleanup": _cleanup_steps(),
        }
    )
    runner.case_map[case.id] = case
    runner.fail_steps = {("assert", 0)}
    assert runner._run_case(case.id) is False
    cleanup_indices = [index for phase, index, _ in runner.executed if phase == "cleanup"]
    assert cleanup_indices == [0, 1, 2, 3]
    assert runner.summary[-1].status == "FAIL"


# ---------------------------------------------------------------------------
# Defect 3 — fault-effect verification
# ---------------------------------------------------------------------------

IPTABLES_WITH_RULE = """-P INPUT ACCEPT
-A INPUT -s 172.28.0.12/32 -j DROP
--- counters ---
Chain INPUT (policy ACCEPT 12 packets, 900 bytes)
 pkts bytes target     prot opt in     out     source               destination
   17  1020 DROP       all  --  *      *       172.28.0.12          0.0.0.0/0
"""

IPTABLES_EMPTY = """-P INPUT ACCEPT
--- counters ---
Chain INPUT (policy ACCEPT 3 packets, 180 bytes)
 pkts bytes target     prot opt in     out     source               destination
"""


def test_iptables_drop_rule_detection() -> None:
    """Rule parsing now lives in the primitive layer; these assert the contract
    the runner depends on, against the module that actually implements it."""
    assert fp.parse_peer_drop_rule(IPTABLES_WITH_RULE, "172.28.0.12") is True
    assert fp.parse_peer_drop_rule(IPTABLES_WITH_RULE, "172.28.0.13") is False
    assert fp.parse_peer_drop_rule(IPTABLES_EMPTY, "172.28.0.12") is False
    # Bare address without /32 (as the runner writes it) must also match.
    assert fp.parse_peer_drop_rule("-A INPUT -s 172.28.0.13 -j DROP", "172.28.0.13") is True
    # An ACCEPT rule for the same source is not a partition.
    assert fp.parse_peer_drop_rule("-A INPUT -s 172.28.0.13 -j ACCEPT", "172.28.0.13") is False


def test_peer_drop_command_round_trips_through_its_own_parser() -> None:
    """The builder and the verifier must agree, or a landed fault reads as absent."""
    added = fp.iptables_peer_drop_cmd("172.28.0.12", insert=True)
    printed = added.replace("iptables -A", "-A")
    assert fp.parse_peer_drop_rule(printed, "172.28.0.12") is True
    assert fp.iptables_peer_drop_cmd("172.28.0.12", insert=False).startswith("iptables -D")


def test_verify_iptables_drop_fails_when_rule_absent() -> None:
    runner = make_runner()
    runner.probe_handler = lambda _command: probe(IPTABLES_EMPTY)
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_iptables_drop(
            "node1", "172.28.0.12", present=True, step_log=runner.artifact_dir / "s.log"
        ),
        "FAULT NOT VERIFIED",
    )
    runner.probe_handler = lambda _command: probe(IPTABLES_WITH_RULE)
    runner._verify_iptables_drop(
        "node1", "172.28.0.12", present=True, step_log=runner.artifact_dir / "s.log"
    )


def test_verify_iptables_heal_fails_when_rule_survives() -> None:
    runner = make_runner()
    runner.probe_handler = lambda _command: probe(IPTABLES_WITH_RULE)
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_iptables_drop(
            "node1", "172.28.0.12", present=False, step_log=runner.artifact_dir / "s.log"
        ),
        "HEAL NOT VERIFIED",
    )


def test_require_container_binary_names_the_missing_tool() -> None:
    runner = make_runner()
    runner.probe_handler = lambda _command: probe("", exit_code=127, stderr="not found")
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._require_container_binary(
            "node1", "iptables", runner.artifact_dir / "s.log"
        ),
        "FAULT NOT INJECTABLE: 'iptables' is not available in node1",
    )
    runner.probe_handler = lambda _command: probe("/usr/sbin/iptables\n")
    runner._require_container_binary("node1", "iptables", runner.artifact_dir / "s.log")


NETEM_SHOW = "qdisc netem 8001: root refcnt 2 limit 1000 delay 200ms  50ms\n"
NETEM_CLEAN = "qdisc noqueue 0: root refcnt 2 \n"


def test_netem_parsing() -> None:
    """Qdisc parsing moved to the primitive layer. Its contract is strictly
    richer than the local parser it replaced: a netem qdisc carrying no delay
    clause now reports `delay_ms == 0.0` instead of None, so "no qdisc" and
    "qdisc with no delay" stop looking alike to the verifier."""
    assert fp.parse_netem(NETEM_CLEAN) is None

    installed = fp.parse_netem(NETEM_SHOW)
    assert installed is not None
    assert installed.delay_ms == 200.0
    assert installed.jitter_ms == 50.0

    # Fractional and non-ms units.
    for text, expected in (
        ("qdisc netem 1: root delay 149.9ms 40ms", 149.9),
        ("qdisc netem 1: root delay 1s", 1000.0),
        ("qdisc netem 1: root delay 500us", 0.5),
    ):
        state = fp.parse_netem(text)
        assert state is not None
        assert state.delay_ms == expected

    loss_only = fp.parse_netem("qdisc netem 1: root loss 30%")
    assert loss_only is not None, "a loss-only qdisc is still an installed qdisc"
    assert loss_only.delay_ms == 0.0
    assert loss_only.loss_pct == 30.0


def test_verify_netem_requires_the_expected_delay() -> None:
    runner = make_runner()
    runner.probe_handler = lambda _command: probe(NETEM_CLEAN)
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_netem("node2", 150, runner.artifact_dir / "s.log"),
        "no netem qdisc on node2 after injection",
    )
    runner.probe_handler = lambda _command: probe(NETEM_SHOW)
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_netem("node2", 150, runner.artifact_dir / "s.log"),
        "netem delay on node2 is 200ms, expected 150ms",
    )
    runner._verify_netem("node2", 200, runner.artifact_dir / "s.log")


def test_verify_netem_heal_requires_the_qdisc_to_be_gone() -> None:
    runner = make_runner()
    runner.probe_handler = lambda _command: probe(NETEM_SHOW)
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_netem("node2", None, runner.artifact_dir / "s.log"),
        "netem qdisc still installed on node2",
    )
    runner.probe_handler = lambda _command: probe(NETEM_CLEAN)
    runner._verify_netem("node2", None, runner.artifact_dir / "s.log")


PS_OUTPUT_RUNNING = """Ss   tini
Sl   pgbattery
Ss   postgres
S    psql
"""
PS_OUTPUT_STOPPED = """Ss   tini
Tl   pgbattery
Ss   postgres
"""


def test_ps_stat_comm_parsing_and_stopped_detection() -> None:
    pairs = ci_runner.parse_ps_stat_comm(PS_OUTPUT_RUNNING)
    assert ("Sl", "pgbattery") in pairs
    assert len(pairs) == 4
    assert ci_runner.stopped_processes(pairs, "pgbattery") == []
    stopped = ci_runner.stopped_processes(
        ci_runner.parse_ps_stat_comm(PS_OUTPUT_STOPPED), "pgbattery"
    )
    assert stopped == [("Tl", "pgbattery")]
    # A pattern that no longer matches after a rename finds nothing at all.
    assert ci_runner.matching_processes(pairs, "pgbattery-server") == []
    # Invalid regex degrades to substring matching instead of blowing up.
    assert ci_runner.matching_processes(pairs, "pgbattery[") == []


def test_verify_sigstop_requires_a_stopped_process() -> None:
    runner = make_runner()
    intent = ci_runner.classify_fault_command("docker compose exec -T node1 pkill -STOP pgbattery")
    assert intent is not None
    runner.probe_handler = lambda _command: probe(PS_OUTPUT_RUNNING)
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_fault_target(intent, "node1", None, runner.artifact_dir / "s.log"),
        "no process matching 'pgbattery' in 'node1' is stopped",
    )
    runner.probe_handler = lambda _command: probe(PS_OUTPUT_STOPPED)
    runner._verify_fault_target(intent, "node1", None, runner.artifact_dir / "s.log")


def test_verify_sigcont_requires_no_stopped_process() -> None:
    runner = make_runner()
    intent = ci_runner.classify_fault_command("docker compose exec -T node1 pkill -CONT pgbattery")
    assert intent is not None
    runner.probe_handler = lambda _command: probe(PS_OUTPUT_STOPPED)
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_fault_target(intent, "node1", None, runner.artifact_dir / "s.log"),
        "is still stopped",
    )
    runner.probe_handler = lambda _command: probe(PS_OUTPUT_RUNNING)
    runner._verify_fault_target(intent, "node1", None, runner.artifact_dir / "s.log")


def test_container_runstate_parsing() -> None:
    state = ci_runner.parse_container_runstate("running 2026-07-29T22:58:46.034460092Z 0\n")
    assert state == ci_runner.ContainerRunState("running", "2026-07-29T22:58:46.034460092Z", 0)
    assert ci_runner.parse_container_runstate("") is None
    assert ci_runner.parse_container_runstate("Error: No such object: node9\n") is None


def test_verify_pause_requires_paused_status() -> None:
    runner = make_runner()
    intent = ci_runner.classify_fault_command("docker pause pgbattery-node2-1")
    assert intent is not None
    assert intent.kind == "pause"
    runner.probe_handler = lambda _command: probe("running 2026-07-29T22:58:46Z 0")
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_fault_target(
            intent, "pgbattery-node2-1", None, runner.artifact_dir / "s.log"
        ),
        "status is 'running', want 'paused'",
    )
    runner.probe_handler = lambda _command: probe("paused 2026-07-29T22:58:46Z 0")
    runner._verify_fault_target(intent, "pgbattery-node2-1", None, runner.artifact_dir / "s.log")


def test_verify_pause_fails_when_container_is_missing() -> None:
    runner = make_runner()
    intent = ci_runner.classify_fault_command("docker pause pgbattery-node2-1")
    assert intent is not None
    runner.probe_handler = lambda _command: probe("", exit_code=1, stderr="No such object")
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_fault_target(
            intent, "pgbattery-node2-1", None, runner.artifact_dir / "s.log"
        ),
        "state unreadable",
    )


def test_verify_unpause_tolerates_a_missing_container() -> None:
    runner = make_runner()
    intent = ci_runner.classify_fault_command("docker unpause pgbattery-node2-1")
    assert intent is not None
    assert intent.injects is False
    runner.probe_handler = lambda _command: probe("", exit_code=1, stderr="No such object")
    # Nothing to unpause is already healed; blocking here would skip later heals.
    runner._verify_fault_target(intent, "pgbattery-node2-1", None, runner.artifact_dir / "s.log")


def test_verify_kill_detects_a_no_op_kill() -> None:
    runner = make_runner()
    intent = ci_runner.classify_fault_command("docker compose kill node1")
    assert intent is not None
    assert intent.needs_prestate is True
    prestate = ci_runner.ContainerRunState("running", "2026-07-29T22:58:46Z", 0)
    # Same incarnation, same restart count: the container never went down.
    runner.probe_handler = lambda _command: probe("running 2026-07-29T22:58:46Z 0")
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_fault_target(
            intent, "node1", prestate, runner.artifact_dir / "s.log"
        ),
        "never went down",
    )
    # Restarted by the compose restart policy: the kill landed.
    runner.probe_handler = lambda _command: probe("running 2026-07-29T23:04:10Z 1")
    runner._verify_fault_target(intent, "node1", prestate, runner.artifact_dir / "s.log")
    # Still down: also proof the kill landed.
    runner.probe_handler = lambda _command: probe("exited 2026-07-29T22:58:46Z 0")
    runner._verify_fault_target(intent, "node1", prestate, runner.artifact_dir / "s.log")


def test_verify_compose_stop_and_start() -> None:
    runner = make_runner()
    stop = ci_runner.classify_fault_command("docker compose stop node3")
    start = ci_runner.classify_fault_command("docker compose start node3")
    assert stop is not None and start is not None
    runner.probe_handler = lambda _command: probe("node1\nnode2\nnode3\n")
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_fault_target(stop, "node3", None, runner.artifact_dir / "s.log"),
        "still running after compose_stop",
    )
    runner._verify_fault_target(start, "node3", None, runner.artifact_dir / "s.log")
    runner.probe_handler = lambda _command: probe("node1\nnode2\n")
    runner._verify_fault_target(stop, "node3", None, runner.artifact_dir / "s.log")
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_fault_target(start, "node3", None, runner.artifact_dir / "s.log"),
        "not running after compose_start",
    )


def test_compose_services_parsing_ignores_noise() -> None:
    assert ci_runner.parse_compose_services("node1\nnode2\n\n") == {"node1", "node2"}
    assert ci_runner.parse_compose_services('time=... msg="a warning"\nnode1\n') == {"node1"}
    assert ci_runner.parse_compose_services("") == set()


NETWORKS_ATTACHED = '{"pgbattery_raft_net":{"IPAddress":"172.28.0.11","Gateway":"172.28.0.1"}}'
NETWORKS_DETACHED = '{"bridge":{"IPAddress":"10.0.0.5"}}'


def test_container_subnet_addresses() -> None:
    assert ci_runner.container_subnet_addresses(NETWORKS_ATTACHED, "172.28.") == ["172.28.0.11"]
    assert ci_runner.container_subnet_addresses(NETWORKS_DETACHED, "172.28.") == []
    assert ci_runner.container_subnet_addresses("null", "172.28.") == []
    assert ci_runner.container_subnet_addresses("not json", "172.28.") == []


def test_verify_network_disconnect() -> None:
    runner = make_runner()
    intent = ci_runner.classify_fault_command(
        'docker network disconnect "pgbattery_raft_net" "pgbattery-node1-1"'
    )
    assert intent is not None
    assert intent.kind == "network_disconnect"
    assert intent.targets == ("pgbattery-node1-1",)
    runner.probe_handler = lambda _command: probe(NETWORKS_ATTACHED)
    assert_raises(
        ci_runner.RunnerError,
        lambda: runner._verify_fault_target(
            intent, "pgbattery-node1-1", None, runner.artifact_dir / "s.log"
        ),
        "still holds 172.28.x address",
    )
    runner.probe_handler = lambda _command: probe(NETWORKS_DETACHED)
    runner._verify_fault_target(intent, "pgbattery-node1-1", None, runner.artifact_dir / "s.log")


def test_faketime_probe_parsing() -> None:
    assert ci_runner.parse_faketime_probe("+300s\n1785000000\n") == ("+300s", 1785000000)
    assert ci_runner.parse_faketime_probe("+0s\n") is None
    assert ci_runner.parse_faketime_probe("") is None
    assert ci_runner.parse_faketime_offset_seconds("+300s") == 300
    assert ci_runner.parse_faketime_offset_seconds("-45s") == -45
    assert ci_runner.parse_faketime_offset_seconds("+0s") == 0
    assert ci_runner.parse_faketime_offset_seconds("+2m") == 120
    assert ci_runner.parse_faketime_offset_seconds("@2020-01-01 00:00:00") is None


def test_classify_fault_command_recognises_simple_faults() -> None:
    cases: list[tuple[str, str, tuple[str, ...], bool]] = [
        ("docker pause pgbattery-node2-1", "pause", ("pgbattery-node2-1",), True),
        (
            "docker unpause pgbattery-node1-1 pgbattery-node2-1",
            "unpause",
            ("pgbattery-node1-1", "pgbattery-node2-1"),
            False,
        ),
        ("docker compose stop node2 node3", "compose_stop", ("node2", "node3"), True),
        ("docker compose kill node1", "compose_kill", ("node1",), True),
        ("docker compose start node3", "compose_start", ("node3",), False),
        ("docker compose restart node2 node3", "compose_restart", ("node2", "node3"), False),
        (
            "docker compose exec -T node1 pkill -9 pgbattery",
            "pkill_kill",
            ("node1",),
            True,
        ),
        (
            "docker compose exec -T node1 pkill -STOP pgbattery",
            "pkill_stop",
            ("node1",),
            True,
        ),
        (
            "docker compose exec -T node1 pkill -CONT pgbattery",
            "pkill_cont",
            ("node1",),
            False,
        ),
    ]
    for command, kind, targets, injects in cases:
        intent = ci_runner.classify_fault_command(command)
        assert intent is not None, f"unclassified: {command}"
        assert intent.kind == kind, f"{command} -> {intent.kind}"
        assert intent.targets == targets, f"{command} -> {intent.targets}"
        assert intent.injects is injects, f"{command} -> injects={intent.injects}"


def test_classify_fault_command_skips_what_it_cannot_reason_about() -> None:
    unclassifiable = [
        # Dynamic target: only the shell knows which node this kills.
        "L=$(curl -s http://localhost:9081/api/v1/cluster/leader); docker compose kill node$L",
        # Compound heal with error suppression.
        "docker compose exec -T node1 iptables -D INPUT -s 172.28.0.12 -j DROP 2>/dev/null || true",
        # Detached exec: nothing to observe synchronously.
        'docker compose exec -T -d node1 sh -c "pkill -9 pgbattery"',
        # -f matches the full command line, not the comm we can read from ps.
        "docker compose exec -T node1 pkill -9 -f pgbattery",
        # Not a docker command at all.
        "psql -c 'SELECT 1'",
        # Unrelated docker subcommand.
        "docker compose ps",
    ]
    for command in unclassifiable:
        assert ci_runner.classify_fault_command(command) is None, f"classified: {command}"


def test_unclassifiable_fault_commands_are_flagged_as_faults() -> None:
    flagged = [
        "L=$(curl -s http://localhost:9081/api/v1/cluster/leader); docker compose kill node$L",
        'docker compose exec -T -d node1 sh -c "pkill -9 pgbattery"',
        "docker compose exec -T node1 pkill -9 -f '^pgbattery'",
        "docker compose exec -T node2 /usr/lib/postgresql/18/bin/pg_ctl promote -D /data",
        "docker compose run --rm node3 sh -c 'dd if=/dev/urandom of=/data/pg_control bs=1'",
    ]
    for command in flagged:
        assert ci_runner.looks_like_fault_injection(command) is True, f"not flagged: {command}"
    # Heals and reads are not fault injection, so they must not warn.
    for command in [
        "docker compose start node1 2>/dev/null || true",
        "docker compose exec -T node1 iptables -D INPUT -s 172.28.0.12 -j DROP || true",
        "docker unpause pgbattery-node1-1 2>/dev/null || true",
        "docker compose exec -T node1 tc qdisc del dev eth0 root",
    ]:
        assert ci_runner.looks_like_fault_injection(command) is False, f"false positive: {command}"


def test_cmd_step_renders_before_classifying_and_bounds_the_timeout() -> None:
    runner = make_dispatch_runner()
    runner.context["second_leader"] = 2
    runner._execute_step(
        {
            "type": "cmd",
            "cmd": "docker pause pgbattery-node{{ second_leader }}-1",
            "shell_timeout_sec": 42,
        },
        "case",
        "action",
        0,
    )
    assert runner.shell_commands == [("docker pause pgbattery-node2-1", 42)]
    intent, prestate = runner.verified[0]
    assert intent.kind == "pause"
    assert intent.targets == ("pgbattery-node2-1",)
    assert prestate == {}


def test_cmd_step_uses_the_default_timeout_when_unset() -> None:
    runner = make_dispatch_runner()
    runner._execute_step({"type": "cmd", "cmd": "echo hello"}, "case", "action", 0)
    assert runner.shell_commands == [("echo hello", ci_runner.DEFAULT_SHELL_TIMEOUT_SEC)]
    assert runner.verified == []
    assert runner.unverified_faults == []


def test_cmd_step_captures_prestate_for_kill_style_faults() -> None:
    runner = make_dispatch_runner()
    runner.probe_handler = lambda _command: probe("running 2026-07-29T22:58:46Z 0")
    runner._execute_step({"type": "cmd", "cmd": "docker compose kill node1"}, "case", "action", 0)
    intent, prestate = runner.verified[0]
    assert intent.kind == "compose_kill"
    assert prestate["node1"] == ci_runner.ContainerRunState("running", "2026-07-29T22:58:46Z", 0)


def test_cmd_step_warns_when_a_fault_cannot_be_verified() -> None:
    runner = make_dispatch_runner()
    runner._execute_step(
        {
            "type": "cmd",
            "cmd": "L=$(curl -s http://localhost:9081/leader); docker compose kill node$L",
        },
        "case",
        "action",
        0,
    )
    assert runner.verified == []
    assert len(runner.unverified_faults) == 1
    assert "not statically analysable" in runner.unverified_faults[0]


def test_note_unverified_fault_records_and_surfaces() -> None:
    runner = make_runner()
    runner._note_unverified_fault(
        "docker compose kill node$L", runner.artifact_dir / "s.log", "not statically analysable"
    )
    assert len(runner.unverified_faults) == 1
    assert "not statically analysable" in runner.unverified_faults[0]


# ---------------------------------------------------------------------------
# Defect 4 — contract-to-test policy
# ---------------------------------------------------------------------------

CONTRACTS_DOC_SAMPLE = """# Contracts

### W1 — ACKed Write Durability (FATAL)

Text.

### L2 — Lease-Fenced Write Rejection (FATAL)

Text.

## Contract-to-Test Index

| Contract                          | Severity |
| --------------------------------- | -------- |
| W1                                | FATAL    |
| Linearizability (single-register) | FATAL    |
"""


def test_extract_contract_ids_come_from_the_registry() -> None:
    ids = lint_matrix.extract_contract_ids()
    assert {"W1", "W2", "W3", "L1", "L2", "L3", "V1", "V2", "S1", "S2", "R1", "R2", "LIN"} <= ids


def test_extract_contract_ids_from_prose_reads_headings_only() -> None:
    assert lint_matrix.extract_contract_ids_from_prose(CONTRACTS_DOC_SAMPLE) == {"W1", "L2"}


def test_implicit_build_target_is_flagged() -> None:
    """The shape that broke the cluster: `build: .` with no stage named.

    Docker builds the last stage in the Dockerfile, so appending `runtime-lazyfs`
    (which stays root to mount FUSE) repointed every node at it and `initdb`
    refused to run as root.
    """
    problems = lint_matrix.implicit_build_targets(
        topology.ComposeDocument.model_validate({"services": {"node1": {"build": "."}}}),
        "docker-compose.yml",
    )
    assert len(problems) == 1
    assert "node1" in problems[0]
    assert "explicit `target`" in problems[0]


def test_build_target_dict_without_target_is_flagged() -> None:
    """A long-form build is no safer if it omits the stage."""
    problems = lint_matrix.implicit_build_targets(
        topology.ComposeDocument.model_validate(
            {"services": {"node1": {"build": {"context": "."}}}}
        ),
        "docker-compose.yml",
    )
    assert len(problems) == 1
    assert "node1" in problems[0]


def test_pinned_build_target_and_non_building_services_pass() -> None:
    """A named stage is fine, and a service with no `build` has nothing to pin."""
    assert (
        lint_matrix.implicit_build_targets(
            topology.ComposeDocument.model_validate(
                {
                    "services": {
                        "node1": {"build": {"context": ".", "target": "runtime"}},
                        "sidecar": {"image": "postgres:18"},
                    }
                }
            ),
            "docker-compose.yml",
        )
        == []
    )


def test_every_real_compose_file_pins_its_build_target() -> None:
    """The check against the files actually in the repo, not a fixture."""
    lint_matrix.check_build_targets_are_explicit()


def _transfer_replies(runner: StubRunner, replies: list[tuple[int, str]]) -> list[tuple[int, str]]:
    """Drive one transfer step against canned HTTP replies, recording each."""
    seen: list[tuple[int, str]] = []
    pending = iter(replies)

    def http(
        method: str, url: str, timeout_sec: int = 15, headers: dict[str, str] | None = None
    ) -> tuple[int, str]:
        reply = next(pending)
        seen.append(reply)
        return reply

    log = runner.artifact_dir / "transfer.log"
    with (
        mock.patch.object(runner, "_get_leader_id", return_value=1),
        mock.patch.object(runner, "_http_request", side_effect=http),
        mock.patch.object(runner, "_await_streaming") as former_leader,
        mock.patch("time.sleep"),
    ):
        runner._execute_transfer_leadership(
            {"type": "transfer_leadership", "target_node_id": 2}, log
        )
    former_leader.assert_called_once_with("node1", log)
    return seen


def test_a_transfer_ends_when_the_old_leader_follows() -> None:
    """Until then it is being rewound and cannot vote, so a fault on another
    node in the next step takes the cluster down."""
    runner = make_runner()
    log = runner.artifact_dir / "former.log"
    down = ci_runner.ProbeResult(exit_code=2, stdout="", stderr="connection refused")
    rewinding = ci_runner.ProbeResult(exit_code=0, stdout="f\n", stderr="")
    following = ci_runner.ProbeResult(exit_code=0, stdout="t\n", stderr="")
    with (
        mock.patch.object(runner, "_probe", side_effect=[down, rewinding, following]) as probe,
        mock.patch("time.sleep"),
    ):
        runner._await_streaming("node1", log)
    assert probe.call_count == 3

    with (
        mock.patch.object(runner, "_probe", return_value=rewinding),
        mock.patch.object(ci_runner, "FORMER_LEADER_TIMEOUT_SEC", 0),
    ):
        assert_raises(
            ci_runner.RunnerError,
            lambda: runner._await_streaming("node1", log),
            "did not follow the new leader",
        )


REGISTERED = [ci_runner.ClusterNodeState(node_id=n, is_leader=n == 1) for n in (1, 2, 3)]


def listed(roles: dict[int, str]) -> tuple[int, str]:
    """The answer of `/cluster/members`."""
    members = [{"node_id": n, "addr": "", "role": role} for n, role in roles.items()]
    return 200, json.dumps({"success": True, "members": members})


def test_no_wait_passes_while_a_node_is_still_a_learner() -> None:
    """Such a node cannot take over, and the next step may kill the leader."""
    runner = make_runner()
    joining = {1: "voter", 2: "voter", 3: "learner"}
    joined = {**joining, 3: "voter"}
    with (
        mock.patch.object(runner, "_get_cluster_nodes", return_value=REGISTERED),
        mock.patch.object(runner, "_get_self_claimed_leaders", return_value={1: 1, 2: 1, 3: 1}),
        mock.patch.object(
            runner, "_http_request", side_effect=[listed(joining), listed(joined)]
        ) as asked,
        mock.patch("time.sleep"),
    ):
        runner._wait_for_cluster(3, 1, timeout_sec=30)
    assert asked.call_count == 2


def test_a_wait_right_after_a_kill_does_not_pass_on_the_old_metrics() -> None:
    """The leader republishes once a second, so for up to that long its metrics
    describe the cluster as it was before the fault. PostgreSQL's view is live."""
    runner = make_runner()
    before_the_kill = {
        "pgbattery_replica_is_sync": [2.0, 1.0],
        "pgbattery_healthy_replicas": [2.0],
    }
    voters = listed(dict.fromkeys((1, 2, 3), "voter"))
    with (
        mock.patch.object(runner, "_get_cluster_nodes", return_value=REGISTERED),
        mock.patch.object(runner, "_http_request", return_value=voters),
        mock.patch.object(runner, "_get_self_claimed_leaders", return_value={1: 1, 2: 1, 3: 1}),
        mock.patch.object(
            runner, "_fetch_metric_values", side_effect=lambda _id, name: before_the_kill[name]
        ),
        mock.patch.object(runner, "_streaming_standbys", side_effect=[1, 1, 2]) as streaming,
        mock.patch("time.sleep"),
    ):
        runner._wait_for_cluster(3, 1, timeout_sec=30, require_replication_health=True)
    assert streaming.call_count == 3


def test_a_target_that_is_not_ready_yet_is_retried() -> None:
    """A demoting target answers 409 while the leader keeps heartbeating. That
    is the safety gate working, and it means not-yet, not no."""
    runner = make_runner()
    seen = _transfer_replies(
        runner,
        [
            (409, '{"success":false,"message":"Node 2 cannot take leadership"}'),
            (409, '{"success":false,"message":"Node 2 cannot take leadership"}'),
            (200, '{"success":true,"message":"Leadership transferred to node 2"}'),
        ],
    )
    assert [status for status, _ in seen] == [409, 409, 200]


def test_an_unreachable_target_is_not_retried() -> None:
    """502 is a different answer from 409: the leader could not reach the
    target at all, which retrying will not resolve."""
    runner = make_runner()
    assert_raises(
        ci_runner.RunnerError,
        lambda: _transfer_replies(runner, [(502, '{"success":false,"message":"transport error"}')]),
        "502",
    )


def _transfers(retry_sec: int | None) -> list[dict[str, object]]:
    action: dict[str, object] = {"type": "transfer_leadership", "target_node_id": 2}
    if retry_sec is not None:
        action["retry_sec"] = retry_sec
    return [{"id": "cascade", "actions": [action]}]


def test_a_transfer_that_gives_up_before_a_demote_finishes_is_flagged() -> None:
    """A 409 means not-yet. Giving up on it fails the case for the safety gate
    doing its job."""
    problems = lint_matrix.transfers_that_cannot_wait_out_a_demote(_transfers(5), 30)
    assert len(problems) == 1
    assert "cascade" in problems[0]
    assert "retries for only 5s" in problems[0]


def test_the_runner_default_is_budget_enough() -> None:
    assert lint_matrix.transfers_that_cannot_wait_out_a_demote(_transfers(None), 30) == []


def test_the_retry_default_is_read_from_the_runner_not_restated() -> None:
    """The mistake this replaces: naming a gate without checking it is live."""
    assert lint_matrix.runner_transfer_retry_default() == lint_matrix.DEFAULT_TRANSFER_RETRY_SEC


def test_the_real_matrix_can_wait_out_a_demote() -> None:
    """The check against ci_matrix.yaml itself, not a fixture."""
    lint_matrix.check_transfers_can_wait_out_a_demote()


def test_contract_violations_flag_missing_declarations() -> None:
    violations = lint_matrix.collect_contract_violations(
        [{"id": "a", "contracts": ["W1"]}, {"id": "b"}, {"id": "c", "contracts": []}],
        {"W1", "L2"},
    )
    assert len(violations) == 1
    assert "2 case(s) declare no contracts" in violations[0]
    assert "b, c" in violations[0]
    assert "testing/ci_matrix.yaml" in violations[0]


def test_contract_violations_flag_unknown_ids() -> None:
    violations = lint_matrix.collect_contract_violations(
        [{"id": "a", "contracts": ["W1", "ZZ9"]}], {"W1", "L2"}
    )
    assert len(violations) == 1
    assert "a -> ['ZZ9']" in violations[0]
    assert "Defined IDs: ['L2', 'W1']" in violations[0]


def test_contract_violations_flag_malformed_field() -> None:
    violations = lint_matrix.collect_contract_violations([{"id": "a", "contracts": "W1"}], {"W1"})
    assert len(violations) == 1
    assert "non-list-of-strings" in violations[0]


def test_contract_violations_silent_when_policy_holds() -> None:
    assert (
        lint_matrix.collect_contract_violations(
            [{"id": "a", "contracts": ["W1"]}, {"id": "b", "contracts": ["L2", "W1"]}],
            {"W1", "L2"},
        )
        == []
    )


def test_case_config_accepts_and_validates_contracts() -> None:
    case = ci_runner.CaseConfig.model_validate({"id": "c", "contracts": ["W1", "R2"]})
    assert case.contracts == ["W1", "R2"]
    # Absent field still parses so the matrix runs before the IDs land.
    assert ci_runner.CaseConfig.model_validate({"id": "c"}).contracts == []
    assert_raises(
        ValidationError,
        lambda: ci_runner.CaseConfig.model_validate({"id": "c", "contracts": ["w1"]}),
        "malformed contract ID",
    )
    assert_raises(
        ValidationError,
        lambda: ci_runner.CaseConfig.model_validate({"id": "c", "contracts": ["W1", "W1"]}),
        "duplicate contract ID",
    )


def test_real_matrix_still_parses() -> None:
    matrix = ci_runner.parse_matrix(MATRIX_PATH)
    assert matrix.suites
    assert matrix.cases
    for suite in matrix.suites.values():
        assert suite.cases


# ---------------------------------------------------------------------------
# FATAL contracts declare an inversion
# ---------------------------------------------------------------------------

SAMPLE_INVERSION_CASE = "assert-sanity-acked"
"""A real matrix case, because the check now resolves the names it reads.

An invented ID would make the accepting test below fail for the right reason —
which is the point of the change — so the sample has to point at something that
exists. `test_the_sample_inversion_case_is_real` fails loudly if it is renamed,
rather than letting this drift into an unresolvable token nobody notices."""

CONTRACT_REGISTRY_SAMPLE = f"""
contracts:
  W1:
    severity: FATAL
    title: ACKed write durability
    inversions:
      - {SAMPLE_INVERSION_CASE}
  V1:
    severity: SLO
    title: Something measured, not gated
    inversions: []
"""


def test_real_registry_defines_fatal_contracts() -> None:
    """Guards the loader against silently reading nothing, which would make the
    inversion check below pass against any file at all."""
    registry = lint_matrix.load_contracts_registry()
    fatal = [cid for cid, meta in registry.items() if meta["severity"] == "FATAL"]
    assert len(fatal) >= 8, f"only {len(fatal)} FATAL contracts in the registry"


def test_registry_ids_match_the_prose_document() -> None:
    """The YAML is the machine-readable half and `CONTRACTS.md` is the human
    one. A contract in one and not the other sends a reader looking for an
    argument that is not there, or gates on a contract nobody documented."""
    registry = set(lint_matrix.load_contracts_registry())
    prose = lint_matrix.extract_contract_ids_from_prose(CONTRACTS_PATH.read_text(encoding="utf-8"))
    documented = {
        cid for cid, meta in lint_matrix.load_contracts_registry().items() if meta["prose"]
    }
    assert documented - prose == set(), f"in the registry, undocumented: {documented - prose}"
    assert prose - registry == set(), f"documented, not in the registry: {prose - registry}"


def _check_registry(yaml_text: str, tmp: Path) -> None:
    """Run the inversion check against `yaml_text` instead of the real registry."""
    doc = tmp / "contracts.yaml"
    doc.write_text(yaml_text, encoding="utf-8")
    original = lint_matrix.CONTRACTS_REGISTRY_PATH
    lint_matrix.CONTRACTS_REGISTRY_PATH = doc
    try:
        lint_matrix.check_fatal_contracts_have_inversions()
    finally:
        lint_matrix.CONTRACTS_REGISTRY_PATH = original


def test_inversion_check_accepts_a_complete_registry() -> None:
    _check_registry(CONTRACT_REGISTRY_SAMPLE, Path(tempfile.mkdtemp(prefix="contracts-ok-")))


def test_the_sample_inversion_case_is_real() -> None:
    """Keeps the sample honest: if this case is renamed, say so here rather than
    letting the accepting test start passing on an unresolvable name."""
    matrix = ci_runner.parse_matrix(MATRIX_PATH)
    assert any(case.id == SAMPLE_INVERSION_CASE for case in matrix.cases), (
        f"{SAMPLE_INVERSION_CASE} is gone; point CONTRACT_INDEX_SAMPLE at a case that exists"
    )


def test_inversion_check_rejects_a_fatal_contract_without_one() -> None:
    """The check exists to catch exactly this, so it has to be seen catching it."""
    stripped = CONTRACT_REGISTRY_SAMPLE.replace(f"      - {SAMPLE_INVERSION_CASE}\n", "")
    assert_raises(
        AssertionError,
        lambda: _check_registry(stripped, Path(tempfile.mkdtemp(prefix="contracts-bad-"))),
        "W1 is FATAL with no inversion",
    )


def test_inversion_check_rejects_a_dangling_reference() -> None:
    """A non-empty entry was the whole bar until the names had to resolve, so a
    case that was renamed or deleted left the contract still claiming a working
    oracle. Prose in place of a name fails the same way, which is why it is not
    a separate shape any more."""
    renamed = CONTRACT_REGISTRY_SAMPLE.replace(SAMPLE_INVERSION_CASE, "assert-sanity-deleted")
    assert_raises(
        AssertionError,
        lambda: _check_registry(renamed, Path(tempfile.mkdtemp(prefix="contracts-dangling-"))),
        "assert-sanity-deleted",
    )


def test_inversion_refs_resolve_by_case_harness_model_or_function() -> None:
    """The four shapes that can actually go red, each accepted on its own."""
    for name in (
        SAMPLE_INVERSION_CASE,
        "testing/torn_raft.py",
        "tla/cutover_authority.inv-green-self-elect.cfg",
        "test_real_registry_defines_fatal_contracts",
    ):
        sample = CONTRACT_REGISTRY_SAMPLE.replace(SAMPLE_INVERSION_CASE, name)
        _check_registry(sample, Path(tempfile.mkdtemp(prefix="contracts-shape-")))


def test_an_inversion_that_cannot_fail_is_refused() -> None:
    """A prose doc or an implementation file resolves but proves nothing.

    Without this the "FATAL contracts declare an inversion" gate is satisfied
    by naming any path in the tree, which is how U1-U5 shipped with inversions
    that could never turn red.
    """
    for name in ("docs/CONTRACTS.md", "src/commands/upgrade/blue_green.rs", "Cargo.toml"):
        sample = CONTRACT_REGISTRY_SAMPLE.replace(SAMPLE_INVERSION_CASE, name)
        try:
            _check_registry(sample, Path(tempfile.mkdtemp(prefix="contracts-inert-")))
        except AssertionError as exc:
            assert "can go red" in str(exc), exc
        else:
            raise AssertionError(f"{name} was accepted as an inversion")


def test_log_marker_check_catches_a_reworded_line() -> None:
    """The harness reads L2 and L3 out of container logs by matching strings
    that live in Rust `tracing` calls. Rewording one there would not fail
    anything — the grep would just stop matching, and a run with a real
    split-brain signal in its logs would report PASS."""
    markers = {"LOG_SPLIT_BRAIN_SIGNALS": ("potential split-brain", "gone from the source")}
    found = lint_matrix.missing_log_markers(markers, 'tracing::error!("potential split-brain")')
    assert found == ["LOG_SPLIT_BRAIN_SIGNALS: 'gone from the source'"], found


def test_log_marker_check_reads_the_real_sources() -> None:
    """Without this the case above would pass against an empty corpus, which is
    also how the check itself would stop working."""
    corpus = lint_matrix._rust_corpus()
    assert len(corpus) > 100_000, "the Rust corpus is implausibly small"
    assert lint_matrix.missing_log_markers(lint_matrix._harness_log_markers(), corpus) == []


def test_brace_groups_expand_to_one_id_each() -> None:
    """`assert-sanity-chaos-oracle{,-post,-full}` is three case IDs."""
    assert lint_matrix.expand_braces("c{,-post,-full}") == ["c", "c-post", "c-full"]
    assert lint_matrix.expand_braces("plain") == ["plain"]


def test_inversion_check_refuses_to_pass_on_a_registry_it_cannot_read() -> None:
    """Silence from the loader must be an error, not a pass: a registry that
    moved or got reshaped would otherwise retire the whole check."""
    assert_raises(
        AssertionError,
        lambda: _check_registry(
            "# nothing here\n", Path(tempfile.mkdtemp(prefix="contracts-empty-"))
        ),
        "no contracts: map",
    )


def test_inversion_check_refuses_a_registry_with_no_fatal_contracts() -> None:
    """A registry of SLOs alone would let every FATAL assertion pass by having
    nothing to assert about."""
    slo_only = CONTRACT_REGISTRY_SAMPLE.replace("severity: FATAL", "severity: SLO")
    assert_raises(
        AssertionError,
        lambda: _check_registry(slo_only, Path(tempfile.mkdtemp(prefix="contracts-slo-"))),
        "pass vacuously",
    )


# ---------------------------------------------------------------------------
# Leadership resolution across nodes
# ---------------------------------------------------------------------------


def test_quorum_leader_needs_a_majority_of_the_configured_cluster() -> None:
    runner = make_runner()
    assert len(runner.node_map) == 3

    # Two of three agreeing is a quorum.
    assert runner._quorum_leader({1: 3, 2: 3, 3: 3}) == (3, True)
    assert runner._quorum_leader({1: 1, 2: 3, 3: 3}) == (3, True)

    # One node's opinion never establishes a leader, however sure it is. This
    # is the isolated-ex-leader case: node1 alone still naming itself.
    assert runner._quorum_leader({1: 1}) == (None, False)

    # Sizing the majority on the configured cluster, not on who replied: two
    # reachable nodes that disagree cannot certify either answer.
    assert runner._quorum_leader({1: 1, 2: 3}) == (None, False)

    # A leaderless cluster is not a disagreement.
    assert runner._quorum_leader({1: None, 2: None, 3: None}) == (None, False)


def test_partitioned_ex_leader_does_not_count_as_the_leader() -> None:
    """The `asymmetric-leader-partition` shape: node1 is isolated and still
    names itself, while the majority has already elected node3.

    Resolving leadership from one node's view picked node1 — deterministically,
    since it sorts first — so a correct failover read as "leadership never
    moved".
    """
    runner = make_runner()
    leader, agreed = runner._quorum_leader({1: 1, 2: 3, 3: 3})
    assert agreed is True
    assert leader == 3, "the majority's leader, not the first responder's"


def test_self_claims_are_the_only_observable_form_of_split_brain() -> None:
    """`/cluster/nodes` marks `is_leader` from a single `Option<node_id>`, so
    at most one entry in any one response is ever true. Counting leaders in
    that response can never exceed 1, which made the old split-brain check
    unreachable. Two nodes each naming *themselves* is the observable form."""

    def self_claims(views: dict[int, int | None]) -> list[int]:
        return sorted(node_id for node_id, seen in views.items() if seen == node_id)

    # Both node1 and node3 believe they lead — a suspicion worth confirming.
    assert self_claims({1: 1, 2: 1, 3: 3}) == [1, 3]
    # Healthy: one self-claim, everyone else pointing at it.
    assert self_claims({1: 3, 2: 3, 3: 3}) == [3]
    # Hearsay cannot manufacture a second leader.
    assert self_claims({1: 3, 2: 3, 3: 1}) == []


def test_split_brain_requires_two_valid_leases_not_two_beliefs() -> None:
    """An isolated ex-leader keeps naming itself — it cannot learn otherwise —
    while its lease expires and it fences itself. That is the documented
    asymmetric-partition behaviour, not split brain. L1 constrains write
    authority, so the lease is what the check must confirm against.
    """
    runner = make_runner()
    leases: dict[int, float] = {}

    def stub_metric(node_id: int, metric_name: str) -> list[float]:
        assert metric_name == "pgbattery_lease_valid"
        return [leases[node_id]]

    runner._fetch_metric_values = stub_metric  # type: ignore[method-assign]

    # Isolated ex-leader (node1) still claiming, but fenced. Not split brain.
    leases = {1: 0.0, 3: 1.0}
    assert [n for n in (1, 3) if runner._holds_valid_lease(n)] == [3]

    # Two live leases at once is the real thing, and must still be reachable.
    leases = {1: 1.0, 3: 1.0}
    assert [n for n in (1, 3) if runner._holds_valid_lease(n)] == [1, 3]


def test_lease_probe_treats_a_scrape_failure_as_no_lease() -> None:
    """This only ever escalates a suspicion into a failure, so a scrape error
    must not invent a second leader."""
    runner = make_runner()

    def boom(node_id: int, metric_name: str) -> list[float]:
        raise ci_runner.RunnerError("unreachable")

    runner._fetch_metric_values = boom  # type: ignore[method-assign]
    assert runner._holds_valid_lease(1) is False


# ---------------------------------------------------------------------------
# Fault-injection confinement
# ---------------------------------------------------------------------------

INJECTION_COMMANDS = (
    "iptables -A INPUT -s 172.28.0.12 -j DROP",
    "iptables -D INPUT -s 172.28.0.12 -j DROP",
    "iptables -I INPUT -p tcp -s 172.28.0.12 --dport 5433 -j DROP",
    "tc qdisc add dev eth0 root netem delay 200ms 50ms",
    "tc qdisc del dev eth0 root",
    "tc filter add dev eth0 parent ffff: protocol ip prio 1 u32",
    "docker network disconnect pgbattery_raft_net node1",
    "docker kill node1",
)

READ_ONLY_COMMANDS = (
    # Naming the binary is not running it: a presence check and a log label.
    "iptables",
    "iptables-172.28.0.12",
    "iptables -S INPUT",
    "iptables -L INPUT -n -v",
    "tc qdisc show dev eth0",
    "tc -s qdisc show dev eth0",
    "docker compose ps -q node1",
    "docker exec node1 psql",
)


def test_fault_verb_pattern_matches_mutations_only() -> None:
    """The scan must key on the mutating subcommand, not the tool name.

    Flagging the bare word pushes a caller into renaming a log label to get
    past the check, which looks like migration and is not.
    """
    for command in INJECTION_COMMANDS:
        assert lint_matrix.RAW_FAULT_VERB.search(command), f"missed injection: {command}"
    for command in READ_ONLY_COMMANDS:
        assert not lint_matrix.RAW_FAULT_VERB.search(command), f"false positive: {command}"


def test_fault_verb_scan_sees_a_literal_but_not_a_docstring() -> None:
    """Docstrings discuss these commands constantly; only literals count."""
    source = '"""Runs iptables -A INPUT to partition."""\nCMD = "iptables -A INPUT -j DROP"\n'
    assert lint_matrix.count_raw_fault_verbs(source) == [2]


def test_pending_migration_entries_still_inject() -> None:
    """A file that stops injecting must leave the list, or the list becomes a
    permanent exemption rather than a ratchet."""
    for name in lint_matrix.PENDING_FAULT_MIGRATION:
        source = (PROJECT_ROOT / "testing" / name).read_text(encoding="utf-8")
        assert lint_matrix.count_raw_fault_verbs(source), (
            f"{name} no longer injects directly; drop it from PENDING_FAULT_MIGRATION"
        )


def test_a_bare_word_after_a_harness_path_reads_as_a_subcommand() -> None:
    """`correctness_lite.py run` and `linearizability_register.py run` both
    called verbs that do not exist, and both exited 2 before doing anything."""
    used = lint_matrix.harness_subcommands_used(
        "uv run --project testing python testing/correctness_lite.py run --artifact-dir x"
    )
    assert used == {"correctness_lite": "run"}


def test_an_option_is_not_a_subcommand() -> None:
    """The single-command form is the correct one, and must not be flagged."""
    assert (
        lint_matrix.harness_subcommands_used(
            "uv run --project testing python testing/correctness_lite.py --artifact-dir x"
        )
        == {}
    )


def test_a_single_command_app_defines_no_subcommand() -> None:
    """One `@app.command()` means the app is invoked with no verb at all."""
    source = "@app.command()\ndef main() -> None:\n    pass\n"
    assert not lint_matrix.module_defines_subcommand(source, "run")
    assert not lint_matrix.module_defines_subcommand(source, "main")


def test_a_multi_command_app_defines_its_verbs() -> None:
    """A harness that really does take verbs must not be flagged for them."""
    source = (
        "@app.command()\ndef run() -> None:\n    pass\n"
        "@app.command()\ndef check() -> None:\n    pass\n"
    )
    assert lint_matrix.module_defines_subcommand(source, "run")
    assert not lint_matrix.module_defines_subcommand(source, "missing")


def test_an_explicitly_named_command_counts() -> None:
    """`@app.command("restamp")` names a verb the function does not."""
    source = '@app.command("restamp")\ndef whatever() -> None:\n    pass\n'
    assert lint_matrix.module_defines_subcommand(source, "restamp")


def test_the_dead_tests_md_ref_values_are_caught_against_the_real_repository() -> None:
    """The exact strings eighty cases carried must now fail the lint.

    `docs/TESTS.md` and `BUGS.md` were never in the repository, and the field
    that named them survived eighty cases because nothing resolved it.
    """
    rel_paths, basenames = lint_matrix.repo_file_index()
    dead = {
        "BUGS.md: hung postmaster wedges leader silently",
        "Control Plane 27. Witness Node 2+1 Topology, docs/TESTS.md",
    }
    assert lint_matrix.unresolved_file_references(
        lint_matrix.file_references({"id": "x", "tests_md_ref": sorted(dead)}),
        rel_paths,
        basenames,
    ) == ["BUGS.md", "docs/TESTS.md"]


def test_a_reference_resolves_by_basename_or_by_path() -> None:
    """Case text says `network.rs`; the file is `src/cluster/network.rs`."""
    rel_paths, basenames = lint_matrix.repo_file_index()
    refs = lint_matrix.file_references(
        {"comment": "the LSN gate in network.rs, per docs/CONTRACTS.md and docker-compose.yml"}
    )
    assert refs == {"network.rs", "docs/CONTRACTS.md", "docker-compose.yml"}
    assert lint_matrix.unresolved_file_references(refs, rel_paths, basenames) == []


def test_prose_that_only_looks_like_a_path_is_not_a_reference() -> None:
    """Version numbers and config keys must not be read as files to resolve."""
    assert (
        lint_matrix.file_references(
            {"c": "openraft 0.9 sets postgresql.conf and postmaster.pid under /tmp/faketime"}
        )
        == set()
    )


def test_a_step_of_a_mirrored_job_that_preflight_skips_is_caught() -> None:
    """Job granularity was not enough. `ruff format --check` shared a job with
    two commands preflight already ran, so the job read as covered while four of
    its six steps ran nowhere locally — and one of them failed the push."""
    job = (
        "jobs:\n"
        "  lint:\n"
        "    steps:\n"
        "      - run: uv run --project testing ruff format --check testing/\n"
        "      - run: uv run --python 3.14 --script testing/lint_matrix.py\n"
    )
    commands = lint_matrix.job_run_commands(job, "lint")
    assert len(commands) == 2
    covered = "gate a uv run --python 3.14 --script testing/lint_matrix.py\n"
    assert lint_matrix.unrun_job_steps(commands, covered) == [
        "uv run --project testing ruff format --check testing/"
    ]
    assert lint_matrix.unrun_job_steps(commands, covered + "\n".join(commands)) == []


def test_a_multi_line_run_block_is_not_matched_as_a_command() -> None:
    """A script is not a command; matching one as text would fail on whitespace
    and push authors toward pasting shell into preflight to satisfy a lint."""
    job = "jobs:\n  lint:\n    steps:\n      - run: |\n          set -e\n          echo hi\n"
    assert lint_matrix.job_run_commands(job, "lint") == []


def test_a_new_ci_lint_job_is_caught_rather_than_discovered_by_a_red_push() -> None:
    """The drift the pre-push hook exists to prevent, in the one direction the
    hook itself cannot notice: CI grows a gate and nothing runs it locally."""
    assert lint_matrix.unmirrored_ci_jobs(
        {"ci.yml:clippy", "ci.yml:newlint"}, {"ci.yml:clippy"}, {}
    ) == ["ci.yml:newlint"]
    assert (
        lint_matrix.unmirrored_ci_jobs(
            {"ci.yml:clippy", "ci.yml:newlint"},
            {"ci.yml:clippy"},
            {"ci.yml:newlint": "needs a runner"},
        )
        == []
    )


def test_every_preflight_gate_names_a_job_that_exists() -> None:
    """Against the real script and the real workflows, so a renamed job is
    caught here rather than by a gate that quietly stops meaning anything."""
    lint_matrix.check_preflight_mirrors_ci()


def test_a_step_that_expects_a_refusal_does_not_wait_for_writability() -> None:
    """`stale-leader-fencing` and `majority-loss` assert a write is refused.
    Waiting for a writable path there would wait out the clock on the exact
    state under test."""
    assert not ci_runner.sql_step_needs_a_writable_path(
        {"expect_exit": [1, 2]}, "INSERT INTO t VALUES (1);"
    )


def test_a_direct_step_does_not_wait_for_writability() -> None:
    """`direct` addresses one node's own PostgreSQL, which is legitimately a
    read-only standby."""
    assert not ci_runner.sql_step_needs_a_writable_path(
        {"direct": True}, "INSERT INTO t VALUES (1);"
    )


def test_a_read_only_step_does_not_wait_for_writability() -> None:
    """An assertion that only reads must not be held up by a cluster that is
    deliberately fenced."""
    assert not ci_runner.sql_step_needs_a_writable_path({}, "SELECT count(*) FROM t;")


def test_a_write_through_the_gateway_waits_however_the_node_was_named() -> None:
    """The read-only flake hit steps naming an explicit node, not just
    `node: leader` — the gateway routes both to the same primary."""
    assert ci_runner.sql_step_needs_a_writable_path(
        {"node": 3}, "INSERT INTO ci_failover_load(seq) VALUES (1);"
    )
    assert ci_runner.sql_step_needs_a_writable_path(
        {"node": "leader"}, "DO $$ BEGIN INSERT INTO t VALUES (1); END $$;"
    )


def test_a_write_verb_inside_a_comment_is_not_a_write() -> None:
    """Matched at the start of a line, so prose about INSERT does not count."""
    assert not ci_runner.sql_step_needs_a_writable_path(
        {}, "-- this file used to INSERT rows\nSELECT 1;\n"
    )


def _emit_matrix(cases: list[dict[str, object]], suite_cases: list[str]) -> ci_runner.MatrixConfig:
    return ci_runner.MatrixConfig(
        version=1,
        compose_file="docker-compose.yml",
        cluster=ci_runner.ClusterConfig(expected_nodes=3, nodes=[]),
        suites={"s": ci_runner.SuiteConfig(cases=suite_cases)},
        cases=[ci_runner.CaseConfig(**case) for case in cases],  # type: ignore[arg-type]
    )


def _excluded_parallel_case(runner: ci_runner.CIRunner) -> str:
    """Mark a real `ha-parallel` case excluded on `runner`, and return its id.

    Synthesised rather than found. An exclusion is meant to be temporary, so a
    test that needs one to exist goes red on the day the last one is repaired —
    which is what happened when `cascade-double-failover-wedge` was fixed. The
    selection path under test is still the real one over the real matrix.
    """
    case_id = runner.matrix.suites["ha-parallel"].cases[0]
    for case in runner.matrix.cases:
        if case.id == case_id:
            case.ci_excluded_reason = "synthetic, so the exclusion path has something to skip"
            return case_id
    raise AssertionError(f"suite ha-parallel names {case_id}, which the matrix does not define")


def test_a_suite_run_skips_an_excluded_case() -> None:
    """A local suite run that went red on a case no workflow executes would
    disagree with CI about the same suite."""
    runner = make_runner()
    excluded = _excluded_parallel_case(runner)
    selected = runner._select_cases()
    assert selected == ci_runner.runnable_case_ids(runner.matrix, "ha-parallel")
    assert excluded not in selected


def test_naming_an_excluded_case_still_runs_it() -> None:
    """The exclusion governs what runs by default, not what may be run — the
    case still has to be reachable to be worked on."""
    runner = make_runner()
    excluded = _excluded_parallel_case(runner)
    runner.case_filter = excluded
    assert runner._select_cases() == [excluded]


def test_an_excluded_case_is_not_emitted() -> None:
    """The CI matrix is built from this, so a case CI cannot run must not
    appear in it — and must say in the matrix why."""
    matrix = _emit_matrix(
        [{"id": "a"}, {"id": "b", "ci_excluded_reason": "asserts an unsupported operation"}],
        ["a", "b"],
    )
    assert ci_runner.runnable_case_ids(matrix, "s") == ["a"]


def test_matrix_order_is_preserved() -> None:
    matrix = _emit_matrix([{"id": "a"}, {"id": "b"}, {"id": "c"}], ["c", "a", "b"])
    assert ci_runner.runnable_case_ids(matrix, "s") == ["c", "a", "b"]


def test_an_empty_case_list_is_an_error_not_a_value() -> None:
    """`fromJSON([])` gives GitHub Actions zero jobs and a green check. A suite
    with nothing runnable has to be loud, or it reads as coverage."""
    matrix = _emit_matrix([{"id": "a", "ci_excluded_reason": "why"}], ["a"])
    try:
        ci_runner.runnable_case_ids(matrix, "s")
    except ci_runner.RunnerError as exc:
        assert "no runnable cases" in str(exc)
    else:
        raise AssertionError("an empty case list must raise")


def test_an_unknown_suite_is_an_error() -> None:
    matrix = _emit_matrix([{"id": "a"}], ["a"])
    try:
        ci_runner.runnable_case_ids(matrix, "nope")
    except ci_runner.RunnerError as exc:
        assert "Unknown suite" in str(exc)
    else:
        raise AssertionError("an unknown suite must raise")


def test_a_departed_nodes_series_is_not_counted() -> None:
    """Prometheus never removes a series. A node that leaves keeps its
    `node="4"` gauge at 0.0 for the life of the leader process, and counting it
    made `observed_replicas` permanently wrong for any cluster that had ever
    had a fourth node — which `witness-topology` creates on purpose."""
    runner = make_runner()
    assert not runner._series_belongs_to_cluster('{node="4"}')


def test_a_present_nodes_series_is_counted() -> None:
    runner = make_runner()
    assert runner._series_belongs_to_cluster('{node="2"}')


def test_an_unlabelled_series_is_counted() -> None:
    """Most gauges carry no labels at all and must be unaffected."""
    runner = make_runner()
    assert runner._series_belongs_to_cluster(None)
    assert runner._series_belongs_to_cluster("")


def test_a_series_labelled_by_something_else_is_counted() -> None:
    """Only the `node` label is filtered; nothing else is guessed at."""
    runner = make_runner()
    assert runner._series_belongs_to_cluster('{sync_mode="async"}')


def _leader_count_runner(
    answers: dict[int, list[float] | Exception],
) -> tuple[DispatchRunner, Path]:
    """A dispatch runner whose per-node metric reads are canned."""
    runner = make_dispatch_runner()

    def poll(*, node_id: int, metric_name: str) -> list[float]:
        _ = metric_name
        answer = answers[node_id]
        if isinstance(answer, Exception):
            raise answer
        return answer

    runner._poll_metric_values = poll  # type: ignore[assignment,method-assign]
    return runner, Path(tempfile.mkdtemp(prefix="leader-count-")) / "step.log"


def test_a_killed_node_does_not_break_the_leader_count() -> None:
    """The assertion exists for cases that kill a node, so a metrics port with
    nothing listening has to read as not-leader rather than as a runner error."""
    runner, log = _leader_count_runner(
        {
            1: ci_runner.RunnerError("HTTP request failed: [Errno 61] Connection refused"),
            2: [1.0],
            3: [0.0],
        }
    )
    runner._execute_step({"type": "metric_leader_count", "expected": 1}, "c", "assert", 0)
    _ = log


def test_a_node_that_is_up_but_silent_still_fails_the_leader_count() -> None:
    """A timeout is not a refusal: the node may be running and leading, and this
    assertion must not pass while blind to a second leader."""
    runner, _ = _leader_count_runner(
        {
            1: ci_runner.RunnerError("HTTP request failed: timed out"),
            2: [1.0],
            3: [0.0],
        }
    )
    try:
        runner._execute_step({"type": "metric_leader_count", "expected": 1}, "c", "assert", 0)
    except ci_runner.RunnerError as exc:
        assert "timed out" in str(exc)
    else:
        raise AssertionError("a timeout must not be swallowed")


def test_a_missing_leader_metric_is_not_a_zero() -> None:
    """An exporter that answered without the metric tells us nothing; reading
    it as 'not leader' would let a renamed metric pass silently."""
    runner, _ = _leader_count_runner({1: [], 2: [1.0], 3: [0.0]})
    try:
        runner._execute_step({"type": "metric_leader_count", "expected": 1}, "c", "assert", 0)
    except ci_runner.RunnerError as exc:
        assert "pgbattery_raft_is_leader" in str(exc)
    else:
        raise AssertionError("a missing metric must not read as zero")


def test_a_started_cluster_is_waited_on_for_replication_health() -> None:
    """A leader whose sync list is not yet honoured refuses writes, so a case's
    first SQL step fails on a cluster that is merely up. The between-cases
    barrier has always demanded this; a freshly started one is no different."""
    runner = ClusterStartRunner(Path(tempfile.mkdtemp(prefix="ci-runner-start-")))
    runner._start_cluster("unit")

    assert runner.waits, "the cluster was never waited on"
    assert runner.waits[0].get("require_replication_health") is True, (
        f"started a case against a cluster whose replication was never checked: {runner.waits[0]}"
    )


def test_a_cluster_that_needed_a_restart_to_form_is_refused() -> None:
    """The end state is the same, so only the restart count tells a join that
    timed out and succeeded on its second process."""
    for counts, reason in (
        ("/pgbattery-node1-1 0\n/pgbattery-node2-1 1\n", "pgbattery-node2-1 (1x)"),
        ("", "no container restart counts"),
    ):
        runner = ClusterStartRunner(Path(tempfile.mkdtemp(prefix="ci-runner-restart-")))
        runner.restart_counts = counts
        try:
            runner._start_cluster("unit")
        except ci_runner.RunnerError as exc:
            assert reason in str(exc)
        else:
            raise AssertionError(f"accepted a cluster with restart counts {counts!r}")
        assert runner.failure_logs == ["unit"], "no logs kept of the restarted node"


def test_a_cluster_that_never_forms_leaves_its_logs() -> None:
    """No case has run by then, so no case's failure keeps them."""
    runner = ClusterStartRunner(Path(tempfile.mkdtemp(prefix="ci-runner-unformed-")))
    runner.never_forms = True
    try:
        runner._start_cluster("unit")
    except ci_runner.RunnerError as exc:
        assert "leaders=0" in str(exc)
    else:
        raise AssertionError("accepted a cluster that never formed")
    assert runner.failure_logs == ["unit"]
    assert "unit-not-formed" in runner.snapshots


def test_a_writable_probe_that_hangs_is_retried_not_propagated() -> None:
    """A commit that cannot reach its synchronous standby blocks rather than
    erroring, so the probe hangs and is killed at its per-attempt budget. That
    is the condition being waited out; failing the case there fails it on the
    very state it is about — which is how `replication-severed-raft-healthy`
    died, on a gate 15s long guarding a step that declares 180."""
    runner = WritableProbeRunner(
        Path(tempfile.mkdtemp(prefix="ci-runner-probe-")),
        [probe_killed_at_its_budget, probe_killed_at_its_budget, probe_accepted],
    )
    node = ci_runner.ClusterNodeConfig(
        id=1, name="node1", mgmt_url="http://localhost:9081", metrics_url="http://localhost:9091"
    )
    runner._await_node_accepts_writes(node, Path("step.log"), budget_sec=180)
    assert runner.attempts == 3, f"gave up before the path took writes: {runner.attempts}"


def test_a_writable_probe_that_never_lands_still_fails() -> None:
    """The retry must not become an unbounded wait: a path that never takes a
    write has to say so rather than hold the suite open."""
    runner = WritableProbeRunner(
        Path(tempfile.mkdtemp(prefix="ci-runner-probe-never-")), [probe_killed_at_its_budget]
    )
    node = ci_runner.ClusterNodeConfig(
        id=1, name="node1", mgmt_url="http://localhost:9081", metrics_url="http://localhost:9091"
    )
    with mock.patch.object(ci_runner, "SQL_WRITABLE_TIMEOUT_SEC", 0):
        assert_raises(
            ci_runner.RunnerError,
            lambda: runner._await_node_accepts_writes(node, Path("step.log"), budget_sec=0),
            "never accepted a write",
        )


def test_cases_a_suite_abort_skipped_are_named_in_the_summary() -> None:
    """A reuse-cluster suite stops at its first failure, and a summary listing
    only what ran reads as coverage of the whole suite. The nightly matrix hid
    half its cases that way for weeks, every one of them reported green by
    omission."""
    runner = StubRunner(Path(tempfile.mkdtemp(prefix="ci-runner-notrun-")))
    runner.selected_case_ids = ["first", "second", "third", "fourth"]
    runner._record_cases_not_reached("second")

    skipped = {entry.case_id: entry for entry in runner.summary}
    assert set(skipped) == {"third", "fourth"}, (
        f"cases after the failure are missing from the summary: {sorted(skipped)}"
    )
    for case_id, entry in skipped.items():
        assert not entry.passed, f"{case_id} was never run and must not read as a pass"
        assert "NOT RUN" in entry.detail, entry.detail


def test_a_failed_case_does_not_hide_the_ones_after_it() -> None:
    """They run on a cluster the failed one never touched."""
    runner = AbortingSuiteRunner(Path(tempfile.mkdtemp(prefix="ci-runner-goes-on-")))
    exit_code = runner.run()

    assert exit_code == 1
    assert runner.ran == ["first", "second", "third", "fourth"], runner.ran
    assert runner.started == ["ha-controlplane-pr", "after-second"], runner.started


def test_an_aborted_suite_run_reports_the_cases_it_never_reached() -> None:
    """The wiring, not just the helper: a run that stops early must leave the
    skipped cases in its own summary, or the omission reads as coverage."""
    runner = AbortingSuiteRunner(Path(tempfile.mkdtemp(prefix="ci-runner-abort-")))
    runner.keep_cluster_on_failure = True
    exit_code = runner.run()

    assert exit_code == 1
    assert runner.ran == ["first", "second"], f"kept going on a kept cluster: {runner.ran}"
    reported = {entry.case_id: entry for entry in runner.summary}
    for case_id in ("third", "fourth"):
        assert case_id in reported, f"{case_id} never ran and is absent from the summary"
        assert "NOT RUN" in reported[case_id].detail, reported[case_id].detail


def test_a_suite_that_fails_on_its_last_case_reports_nothing_skipped() -> None:
    """There is nothing after it, and an empty 'not run' line would train the
    reader to skip the one that matters."""
    runner = StubRunner(Path(tempfile.mkdtemp(prefix="ci-runner-notrun-last-")))
    runner.selected_case_ids = ["first", "second"]
    runner._record_cases_not_reached("second")
    assert runner.summary == []


def test_two_leaders_still_fail_when_a_third_node_is_down() -> None:
    """The refusal allowance must not become a way to pass with two leaders."""
    runner, _ = _leader_count_runner(
        {
            1: ci_runner.RunnerError("Connection refused"),
            2: [1.0],
            3: [1.0],
        }
    )
    try:
        runner._execute_step({"type": "metric_leader_count", "expected": 1}, "c", "assert", 0)
    except ci_runner.RunnerError as exc:
        assert "got 2" in str(exc)
    else:
        raise AssertionError("two leaders must fail regardless of a down node")


def test_a_postmaster_answering_ends_the_wait() -> None:
    assert ci_runner.postmaster_readiness(0) is ci_runner.PostmasterReadiness.ACCEPTING


def test_a_postmaster_still_starting_is_waited_on() -> None:
    """The case this was written for: the reconcile loop re-points a restored
    standby onto the leader's timeline, which stops and restarts its PostgreSQL.
    Rejecting (1) and silent (2) are both that window."""
    assert ci_runner.postmaster_readiness(1) is ci_runner.PostmasterReadiness.NOT_YET
    assert ci_runner.postmaster_readiness(2) is ci_runner.PostmasterReadiness.NOT_YET


def test_a_probe_that_never_ran_fails_rather_than_waiting() -> None:
    """Exit 3 is pg_isready declining to try — bad parameters, or missing from
    the image. Waiting it out would report a healthy node as down a minute
    later, which is the failure this whole step exists to stop happening."""
    assert ci_runner.postmaster_readiness(3) is ci_runner.PostmasterReadiness.BAD_INVOCATION


def test_an_unrecognised_exit_is_not_waited_on() -> None:
    assert ci_runner.postmaster_readiness(127) is ci_runner.PostmasterReadiness.BAD_INVOCATION


def test_a_follower_level_with_the_target_has_caught_up() -> None:
    lag = {"is_synced": True, "node_lsn": 5_000, "lag_bytes": 0}
    assert ci_runner.follower_has_caught_up(lag, 5_000)


def test_a_follower_short_of_the_target_has_not() -> None:
    lag = {"is_synced": True, "node_lsn": 4_999, "lag_bytes": 1}
    assert not ci_runner.follower_has_caught_up(lag, 5_000)


def test_a_leader_that_kept_writing_does_not_hold_the_wait_open() -> None:
    """The case this was written for: a write workload runs across the wait, so
    the follower is always some bytes behind a leader that is still committing.
    What the wait means is that everything written before it began has landed,
    and that is reached."""
    lag = {"is_synced": True, "node_lsn": 5_200, "lag_bytes": 18_312}
    assert ci_runner.follower_has_caught_up(lag, 5_000)


def test_a_follower_outside_the_sync_threshold_has_not_caught_up() -> None:
    """`is_synced` is pgbattery's own judgement and stays the gate: a follower
    level with a stale target but a megabyte behind the leader is not synced."""
    lag = {"is_synced": False, "node_lsn": 5_000, "lag_bytes": 2_000_000}
    assert not ci_runner.follower_has_caught_up(lag, 5_000)


def test_a_lag_answer_missing_its_fields_is_not_caught_up() -> None:
    assert not ci_runner.follower_has_caught_up({}, 5_000)


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------


def main() -> int:
    """Run every ``test_*`` function and print a summary table.

    Returns:
        0 when all tests pass, 1 otherwise.
    """
    console = Console()
    tests = [
        (name, fn)
        for name, fn in sorted(globals().items())
        if name.startswith("test_") and callable(fn)
    ]
    failures: list[tuple[str, str]] = []
    for name, fn in tests:
        try:
            fn()
        except Exception as exc:
            failures.append((name, f"{type(exc).__name__}: {exc}"))

    table = Table(title="ci_runner unit tests", show_lines=False)
    table.add_column("Test")
    table.add_column("Status")
    table.add_column("Detail")
    failed_names = dict(failures)
    for name, _ in tests:
        if name in failed_names:
            table.add_row(name, "[red]FAIL[/]", failed_names[name])
        else:
            table.add_row(name, "[green]PASS[/]", "")
    console.print(table)
    console.print()
    if failures:
        console.print(f"[red bold]{len(failures)} of {len(tests)} test(s) failed[/]")
        return 1
    console.print(f"[green bold]All {len(tests)} tests passed[/]")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
