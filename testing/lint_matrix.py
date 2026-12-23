#!/usr/bin/env -S uv run --python 3.14 --script
# /// script
# requires-python = ">=3.14"
# dependencies = [
#     "rich>=14.0",
#     "typer>=0.21",
#     # topology.py reads docker-compose.yml, which is the truth source for the
#     # cluster the matrix claims to describe, and parses it into models.
#     "pyyaml>=6.0",
#     "pydantic>=2.12",
# ]
# ///
"""Lint the CI test harness: matrix structure, Python syntax, SQL and contract refs.

Runs fast (~100ms) and catches broken matrix/runner/SQL combinations before
they hit the heavy integration tests.

Checks:
    1. ``ci_matrix.yaml`` is valid JSON with expected top-level keys.
    2. All Python test scripts (``ci_runner.py``, ``correctness_lite.py``,
       ``overnight_test.py``, and the optional scripts that exist) parse without
       syntax errors.
    3. Every ``sql`` step in the matrix references a file that exists in
       ``testing/sql/``, and every ``.sql`` file on disk is referenced.
    4. Every step ``type`` used in the matrix is defined in the ``StepType``
       enum in ``ci_runner.py``.
    5. Every case ID referenced by a suite exists in the ``cases`` list.
    6. All ``.sql`` files are non-empty valid UTF-8.
    7. No duplicate case IDs in the matrix.
    8. ``docs/contracts.yaml`` defines contract IDs / severities / inversions;
       ``docs/CONTRACTS.md`` headings stay in sync for prose contracts.
    9. Every case declares at least one contract ID from the registry.
    10. No step holds a fault, or waits, for a literal number of seconds.

Exit codes:
    0: All checks passed.
    1: One or more checks failed.
"""

from __future__ import annotations

import ast
import contextlib
import json
import re
import tomllib
from collections.abc import Callable, Container, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final

import typer
import yaml
from pydantic import BaseModel, ConfigDict
from rich.console import Console
from rich.table import Table

import fault_primitives as fp
import scheduled_workflows
import topology
import trace_check
import trace_cutover
import trace_lease
import trace_timeline
from fault_timing import Span, SpanError

TESTING_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTING_DIR.parent
SQL_DIR = TESTING_DIR / "sql"
MATRIX_PATH = TESTING_DIR / "ci_matrix.yaml"
RUNNER_PATH = TESTING_DIR / "ci_runner.py"
CORRECTNESS_LITE_PATH = TESTING_DIR / "correctness_lite.py"
OVERNIGHT_PATH = TESTING_DIR / "overnight_test.py"
LINEARIZABILITY_PATH = TESTING_DIR / "linearizability_register.py"
ELLE_MATRIX_PATH = TESTING_DIR / "run_elle_matrix.sh"
UNIT_TEST_PATH = TESTING_DIR / "test_ci_runner_units.py"
CONTRACTS_PATH = PROJECT_ROOT / "docs" / "CONTRACTS.md"
CONTRACTS_REGISTRY_PATH = PROJECT_ROOT / "docs" / "contracts.yaml"
STATE_MACHINE_INVENTORY_PATH = PROJECT_ROOT / "docs" / "state_machine_inventory.toml"
TLA_CODE_MAP_PATH = PROJECT_ROOT / "tla" / "code_map.toml"

DEFAULT_TRANSFER_RETRY_SEC = 60
"""`ci_runner.py`'s default `retry_sec` for a transfer_leadership step."""

MIN_TRANSFER_RETRY_SEC = 30
"""Floor for that budget: a demote stops PostgreSQL, may run pg_rewind, and
restarts into recovery, and the target refuses the transfer throughout."""

# Optional scripts are checked only if they exist (skeletons during build-out).
_OPTIONAL_SCRIPTS = [LINEARIZABILITY_PATH, UNIT_TEST_PATH]
PYTHON_SCRIPTS = [RUNNER_PATH, CORRECTNESS_LITE_PATH, OVERNIGHT_PATH] + [
    p for p in _OPTIONAL_SCRIPTS if p.exists()
]

# Contract IDs are the `### <ID> — <title>` headings in docs/CONTRACTS.md.
CONTRACT_HEADING_PATTERN = re.compile(r"^###\s+([A-Z]{1,3}[0-9]{1,2})\b", re.MULTILINE)
# Cases named in a violation message before it switches to a count.
_MAX_LISTED_CASES = 12

console = Console()
results: list[tuple[str, bool, str]] = []


def check(name: str, fn: Callable[[], None]) -> None:
    """Run a check function and record the outcome.

    Args:
        name: Human-readable check name for the results table.
        fn: Callable that raises on failure.
    """
    try:
        fn()
        results.append((name, True, ""))
    except Exception as exc:
        results.append((name, False, str(exc)))


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------


class MatrixEnvelope(BaseModel):
    """The two keys every other check in this file reads.

    Both are required: a matrix missing either would make every check over it
    pass over an empty list, which reads as a clean lint.
    """

    model_config = ConfigDict(extra="allow")

    cases: list[dict[str, Any]]
    suites: dict[str, dict[str, Any]]


def check_matrix_json() -> None:
    """Validate ci_matrix.yaml is well-formed JSON with required keys."""
    MatrixEnvelope.model_validate(json.loads(MATRIX_PATH.read_text(encoding="utf-8")))


def check_python_syntax() -> None:
    """Validate all Python test scripts parse without syntax errors."""
    for script in PYTHON_SCRIPTS:
        if not script.exists():
            raise AssertionError(f"{script.name} not found")
        source = script.read_text(encoding="utf-8")
        ast.parse(source, filename=str(script))


def check_sql_references() -> None:
    """Verify every SQL file referenced by the matrix exists, and vice versa.

    The matrix is not the only caller. Standalone harnesses — the ones that
    drive a scenario the matrix has no step type for — reference their SQL by
    filename too, and a file used by one of those is not orphaned. Both
    directions still hold: a matrix reference with no file fails, and a file no
    caller anywhere names fails.
    """
    data = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    referenced: set[str] = set()
    for case in data["cases"]:
        for phase in ["actions", "assertions", "cleanup"]:
            for step in case.get(phase, []):
                if step.get("type") == "sql":
                    referenced.add(step["file"])

    on_disk = {f.name for f in SQL_DIR.iterdir() if f.suffix == ".sql"}

    # Anything a harness script names by filename counts as a reference.
    harness_text = "\n".join(
        path.read_text(encoding="utf-8")
        for path in sorted(TESTING_DIR.glob("*.py"))
        if path.name != "lint_matrix.py"
    )
    referenced_by_harness = {name for name in on_disk if name in harness_text}

    missing = referenced - on_disk
    orphaned = on_disk - referenced - referenced_by_harness

    msgs: list[str] = []
    if missing:
        msgs.append(f"referenced but missing on disk: {sorted(missing)}")
    if orphaned:
        msgs.append(f"on disk but named by neither the matrix nor a harness: {sorted(orphaned)}")
    if msgs:
        raise AssertionError("; ".join(msgs))


def check_step_types() -> None:
    """Verify every step type used in the matrix is defined in StepType enum."""
    runner_source = RUNNER_PATH.read_text(encoding="utf-8")
    tree = ast.parse(runner_source)

    defined_types: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == "StepType":
            for item in node.body:
                if isinstance(item, ast.Assign):
                    for target in item.targets:
                        if isinstance(target, ast.Name) and isinstance(item.value, ast.Constant):
                            value = item.value.value
                            if isinstance(value, str):
                                defined_types.add(value)

    data = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    used_types: set[str] = set()
    for case in data["cases"]:
        for phase in ["actions", "assertions", "cleanup"]:
            for step in case.get(phase, []):
                used_types.add(step["type"])

    unknown = used_types - defined_types
    if unknown:
        raise AssertionError(f"step types used in matrix but not in StepType: {sorted(unknown)}")


def check_suite_case_refs() -> None:
    """Verify every case ID referenced by a suite exists in the cases list."""
    data = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    case_ids = {case["id"] for case in data["cases"]}
    for suite_name, suite in data["suites"].items():
        for case_id in suite["cases"]:
            if case_id not in case_ids:
                raise AssertionError(f"suite '{suite_name}' references unknown case '{case_id}'")


def check_sql_files_valid() -> None:
    """Basic validation that SQL files are non-empty and UTF-8 decodable."""
    for sql_file in sorted(SQL_DIR.iterdir()):
        if sql_file.suffix != ".sql":
            continue
        content = sql_file.read_text(encoding="utf-8")
        if not content.strip():
            raise AssertionError(f"{sql_file.name} is empty")


def check_no_duplicate_case_ids() -> None:
    """Verify no duplicate case IDs in the matrix."""
    data = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    ids = [case["id"] for case in data["cases"]]
    seen: set[str] = set()
    for case_id in ids:
        if case_id in seen:
            raise AssertionError(f"duplicate case ID: '{case_id}'")
        seen.add(case_id)


# ---------------------------------------------------------------------------
# Contract-to-test policy
# ---------------------------------------------------------------------------


def load_contracts_registry() -> dict[str, dict[str, Any]]:
    """Contract id → {severity, title, inversions, prose?} from contracts.yaml."""
    if not CONTRACTS_REGISTRY_PATH.exists():
        raise AssertionError(f"{CONTRACTS_REGISTRY_PATH} not found")
    raw = yaml.safe_load(CONTRACTS_REGISTRY_PATH.read_text(encoding="utf-8"))
    contracts = raw.get("contracts") if isinstance(raw, dict) else None
    if not isinstance(contracts, dict) or not contracts:
        raise AssertionError(f"{CONTRACTS_REGISTRY_PATH} has no contracts: map")
    out: dict[str, dict[str, Any]] = {}
    for cid, body in contracts.items():
        if not isinstance(cid, str) or not isinstance(body, dict):
            raise AssertionError(f"bad contract entry {cid!r}")
        severity = body.get("severity")
        if severity not in {"FATAL", "SLO"}:
            raise AssertionError(f"{cid}: severity must be FATAL or SLO, got {severity!r}")
        inversions = body.get("inversions") or []
        if not isinstance(inversions, list) or not all(isinstance(x, str) for x in inversions):
            raise AssertionError(f"{cid}: inversions must be a list of strings")
        out[cid] = {
            "severity": severity,
            "title": body.get("title", cid),
            "inversions": inversions,
            "prose": body.get("prose", True),
        }
    return out


def extract_contract_ids_from_prose(markdown: str) -> set[str]:
    """`### <ID>` headings in CONTRACTS.md (human prose, synced to the registry)."""
    return set(CONTRACT_HEADING_PATTERN.findall(markdown))


def extract_contract_ids(_markdown: str | None = None) -> set[str]:
    """Contract IDs the matrix may cite — from the YAML registry."""
    return set(load_contracts_registry())


def _format_case_list(case_ids: list[str]) -> str:
    """Render a case-ID list, truncating long lists to keep messages readable."""
    if len(case_ids) <= _MAX_LISTED_CASES:
        return ", ".join(case_ids)
    shown = ", ".join(case_ids[:_MAX_LISTED_CASES])
    return f"{shown}, ... (+{len(case_ids) - _MAX_LISTED_CASES} more)"


def collect_contract_violations(cases: list[dict[str, Any]], known_ids: set[str]) -> list[str]:
    """Check every case against the contract-reference policy."""
    missing: list[str] = []
    malformed: list[str] = []
    unknown: list[str] = []
    for case in cases:
        case_id = str(case.get("id", "<unnamed>"))
        declared = case.get("contracts")
        if declared is None or declared == []:
            missing.append(case_id)
            continue
        if not isinstance(declared, list) or not all(isinstance(item, str) for item in declared):
            malformed.append(f"{case_id} (contracts={declared!r})")
            continue
        unresolved = sorted(set(declared) - known_ids)
        if unresolved:
            unknown.append(f"{case_id} -> {unresolved}")

    violations: list[str] = []
    if missing:
        violations.append(
            f"{len(missing)} case(s) declare no contracts. Add "
            f'"contracts": ["W1", ...] to each case in testing/ci_matrix.yaml '
            f"({CONTRACTS_REGISTRY_PATH.name}: every CI test case must reference "
            f"at least one contract ID). Cases: {_format_case_list(missing)}"
        )
    if malformed:
        violations.append(
            f"{len(malformed)} case(s) have a non-list-of-strings 'contracts' field: "
            f"{_format_case_list(malformed)}"
        )
    if unknown:
        violations.append(
            f"{len(unknown)} case(s) reference contract IDs that "
            f"{CONTRACTS_REGISTRY_PATH.name} does not define: "
            f"{_format_case_list(unknown)}. Defined IDs: {sorted(known_ids)}"
        )
    return violations


def check_contracts_doc() -> None:
    """Registry exists, yields IDs, and prose headings stay in sync."""
    registry = load_contracts_registry()
    if not registry:
        raise AssertionError(f"no contracts in {CONTRACTS_REGISTRY_PATH}")
    if not CONTRACTS_PATH.exists():
        raise AssertionError(f"{CONTRACTS_PATH} not found")
    prose_ids = extract_contract_ids_from_prose(CONTRACTS_PATH.read_text(encoding="utf-8"))
    expected_prose = {cid for cid, meta in registry.items() if meta.get("prose", True)}
    missing_headings = sorted(expected_prose - prose_ids)
    extra_headings = sorted(prose_ids - set(registry))
    problems: list[str] = []
    if missing_headings:
        problems.append(
            f"{CONTRACTS_PATH.name} missing ### headings for registry IDs: {missing_headings}"
        )
    if extra_headings:
        problems.append(
            f"{CONTRACTS_PATH.name} has ### headings not in the registry: {extra_headings}"
        )
    if problems:
        raise AssertionError(" | ".join(problems))


def check_case_contract_refs() -> None:
    """Enforce the contract-reference policy on every case in the matrix."""
    data = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    known_ids = extract_contract_ids()
    violations = collect_contract_violations(data["cases"], known_ids)
    if violations:
        raise AssertionError(" | ".join(violations))


RAW_FAULT_VERB: Final[re.Pattern[str]] = re.compile(
    r"docker\s+(?:network\s+(?:dis)?connect|kill|stop|start|pause|unpause|restart)\b"
    r"|\biptables\s+-[AIDF]\b"
    r"|\btc\s+(?:qdisc|filter)\s+(?:add|del|change|replace)\b"
)
"""Shell verbs that mutate network state to inject or heal a fault.

Each entry requires the mutating subcommand, not just the tool name. A module
legitimately names ``iptables`` without running it — asserting the binary
exists in the image, labelling a log file — and flagging the bare word would
push callers into renaming things to get past the check rather than routing the
command through the primitive layer.

``docker`` is a tool whose ordinary uses far outnumber its fault ones, so only
its fault subcommands are listed: ``docker compose ps`` and ``docker exec psql``
are reads and must stay allowed.
"""

PRIMITIVE_MODULE: Final[str] = "fault_primitives.py"

PENDING_FAULT_MIGRATION: Final[frozenset[str]] = frozenset()
"""Modules that still inject faults directly, each tracked by a task.

Now empty: every harness routes through the primitive layer. Anything added
here is a regression that owes a task, not a standing exemption.

The point of this list is to stop the *spread*. It is not a correctness check:
matching source text cannot tell a command from a sentence about a command, and
a verb assembled at runtime is invisible to it. What it does buy is that a new
module cannot quietly start injecting faults, and that an entry cannot be
forgotten — a file that becomes clean has to be removed from the list, which is
the only ratchet worth having here.
"""

FAULT_VERB_SCAN_EXEMPT: Final[frozenset[str]] = frozenset(
    {
        PRIMITIVE_MODULE,
        # This module has to spell the verbs out to detect them.
        "lint_matrix.py",
    }
)


def count_raw_fault_verbs(source: str) -> list[int]:
    """Line numbers of string literals containing a raw fault verb.

    Parses rather than greps so comments and docstrings — which discuss these
    commands constantly — cannot register as injections. Docstrings are string
    literals too, so they are excluded explicitly.

    Deliberately shallow: a verb assembled at runtime is invisible to it. It
    answers "does this module name a fault command", which is enough to notice a
    new module starting to, and not enough to be relied on for anything else.
    """
    tree = ast.parse(source)
    docstrings: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            body = node.body
            if (
                body
                and isinstance(body[0], ast.Expr)
                and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)
            ):
                docstrings.add(id(body[0].value))
    return sorted(
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and id(node) not in docstrings
        and RAW_FAULT_VERB.search(node.value)
    )


def _can_go_red(name: str) -> bool:
    """Whether `name` is an artifact CI can watch fail.

    A harness under `testing/` runs and can raise; a `<spec>.inv-<name>.cfg`
    is a counterexample model `make check-counterexamples` requires to fail.
    An implementation file under `src/` or `crates/` is neither — naming one
    satisfies a "has an inversion" check while proving nothing.
    """
    path = PROJECT_ROOT / name
    if not path.is_file():
        return False
    if ".inv-" in path.name and path.suffix == ".cfg":
        return True
    return path.suffix == ".py" and TESTING_DIR in path.parents


def check_fatal_contracts_have_inversions() -> None:
    """Every FATAL contract must name inversions that can actually go red.

    Resolving is not enough: an implementation path under `src/` resolves and
    can never fail. See [`_can_go_red`] for what counts.
    """
    registry = load_contracts_registry()
    case_ids = {str(case.get("id", "")) for case in json.loads(MATRIX_PATH.read_text())["cases"]}
    fn_names = _known_test_function_names()
    problems: list[str] = []
    fatal_seen = 0
    resolved_any = False
    for cid, meta in sorted(registry.items()):
        if meta["severity"] != "FATAL":
            continue
        fatal_seen += 1
        inversions: list[str] = meta["inversions"]
        if not inversions:
            problems.append(f"{cid} is FATAL with no inversion")
            continue
        dangling = [
            name
            for name in inversions
            if name not in case_ids and name not in fn_names and not _can_go_red(name)
        ]
        if dangling:
            problems.append(
                f"{cid}'s inversion names {dangling}: not a matrix case, a test "
                f"function, a testing/ harness, or an `inv-` model config, so "
                f"nothing there can go red"
            )
        else:
            resolved_any = True
    if fatal_seen == 0:
        raise AssertionError("no FATAL contracts in the registry; the check would pass vacuously")
    if not resolved_any and not problems:
        raise AssertionError("no inversion reference resolved; the resolver is not working")
    if problems:
        raise AssertionError("; ".join(problems))


# Kept for unit tests / callers that still expand brace groups in strings.
BACKTICKED: Final[re.Pattern[str]] = re.compile(r"`([^`]+)`")
BRACE_GROUP: Final[re.Pattern[str]] = re.compile(r"^(.*)\{([^}]*)\}(.*)$")
TEST_FN: Final[re.Pattern[str]] = re.compile(r"^\s*(?:pub\s+)?(?:async\s+)?(?:fn|def)\s+(\w+)")


def expand_braces(token: str) -> list[str]:
    """Expand one shell-style brace group, if present."""
    match = BRACE_GROUP.match(token)
    if match is None:
        return [token]
    prefix, alternatives, suffix = match.groups()
    return [f"{prefix}{alt}{suffix}" for alt in alternatives.split(",")]


def _known_test_function_names() -> set[str]:
    """Every Rust and Python function name in the tree."""
    names: set[str] = set()
    roots = (PROJECT_ROOT / "src", PROJECT_ROOT / "crates", TESTING_DIR)
    for root in roots:
        for path in root.rglob("*"):
            if path.suffix not in {".rs", ".py"} or not path.is_file():
                continue
            if "target" in path.parts or "__pycache__" in path.parts:
                continue
            for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
                found = TEST_FN.match(line)
                if found:
                    names.add(found.group(1))
    return names


def cluster_topology_mismatches(cluster: dict[str, Any], derived: topology.Topology) -> list[str]:
    """Where the matrix's `cluster` block disagrees with the compose file.

    The runner builds its node map from the matrix, so this is the one place
    the topology is still written down twice. Reconciling it here is cheaper
    than threading the derivation through the runner, and it turns a silent
    divergence — a runner polling a management port nothing is listening on,
    reading no metrics, and concluding the node is down — into a lint failure.
    """
    problems: list[str] = []
    voters = {node.node_id: node for node in derived.voters}

    expected = cluster.get("expected_nodes")
    if expected != len(voters):
        problems.append(
            f"expected_nodes is {expected} but {derived.compose_file.name} declares "
            f"{len(voters)} voters"
        )

    declared = cluster.get("nodes") or []
    if {int(node["id"]) for node in declared} != set(voters):
        problems.append(
            f"matrix node ids {sorted(int(n['id']) for n in declared)} != "
            f"compose voter ids {sorted(voters)}"
        )
        return problems

    for node in declared:
        node_id = int(node["id"])
        real = voters[node_id]
        if node.get("name") != real.service:
            problems.append(f"node {node_id}: matrix name {node.get('name')!r} != {real.service!r}")
        if node.get("mgmt_url") != f"http://localhost:{real.mgmt_port}":
            problems.append(
                f"node {node_id}: mgmt_url {node.get('mgmt_url')!r} does not address the "
                f"published management port {real.mgmt_port}"
            )
        if node.get("metrics_url") != f"http://localhost:{real.metrics_port}/metrics":
            problems.append(
                f"node {node_id}: metrics_url {node.get('metrics_url')!r} does not address the "
                f"published metrics port {real.metrics_port}"
            )
    return problems


def check_matrix_cluster_matches_compose() -> None:
    """The matrix's cluster block must describe the cluster compose creates."""
    data = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    compose_file = PROJECT_ROOT / data["compose_file"]
    problems = cluster_topology_mismatches(data["cluster"], topology.load(compose_file))
    if problems:
        raise AssertionError("; ".join(problems))


def transfers_that_cannot_wait_out_a_demote(
    cases: list[dict[str, Any]], min_retry_sec: int
) -> list[str]:
    """Transfers that give up before the target could finish demoting.

    A target still demoting refuses with 409 and the leader keeps heartbeating
    (`transfer_leadership` in `management_api/cluster.rs` asks readiness before
    it goes silent). The refusal means "not yet", so the runner retries within
    `retry_sec`; a budget shorter than a demote turns a working safety gate into
    a failed case.

    No wait can substitute for this. `min_healthy_replicas` reads the leader's
    replication view, which still shows the outgoing leader healthy for as long
    as it takes that node to notice it must demote.
    """
    problems: list[str] = []
    for case in cases:
        for index, action in enumerate(case.get("actions") or []):
            if action.get("type") != "transfer_leadership":
                continue
            retry_sec = int(action.get("retry_sec", DEFAULT_TRANSFER_RETRY_SEC))
            if retry_sec < min_retry_sec:
                problems.append(
                    f"{case['id']}: the transfer at action {index} (to node "
                    f"{action.get('target_node_id')}) retries for only {retry_sec}s, "
                    f"under the {min_retry_sec}s a target needs to finish demoting; "
                    f"a 409 means not-yet, and giving up on it fails the case for "
                    f"the gate working"
                )
    return problems


def runner_transfer_retry_default() -> int:
    """The default `retry_sec` as `ci_runner.py` actually reads it.

    Read rather than restated. A gate this file names but never checks against
    its source is how `min_healthy_replicas: 2` came to be documented as a
    settling guarantee it did not provide.
    """
    match = re.search(
        r"""step\.get\(\s*["']retry_sec["']\s*,\s*(\d+)\s*\)""",
        RUNNER_PATH.read_text(encoding="utf-8"),
    )
    if match is None:
        raise AssertionError(
            "could not find the retry_sec default in ci_runner.py; this check would "
            "otherwise pass while measuring a constant nothing reads"
        )
    return int(match.group(1))


def check_transfers_can_wait_out_a_demote() -> None:
    """A leadership transfer must outlast the target's demote before failing."""
    actual = runner_transfer_retry_default()
    if actual != DEFAULT_TRANSFER_RETRY_SEC:
        raise AssertionError(
            f"ci_runner.py defaults retry_sec to {actual}s, not the "
            f"{DEFAULT_TRANSFER_RETRY_SEC}s this lint assumes"
        )
    data = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    problems = transfers_that_cannot_wait_out_a_demote(data["cases"], MIN_TRANSFER_RETRY_SEC)
    if problems:
        raise AssertionError(" | ".join(problems))


def implicit_build_targets(compose: topology.ComposeDocument, filename: str) -> list[str]:
    """Services that build from the Dockerfile without naming a stage."""
    problems: list[str] = []
    for name, service in compose.services.items():
        if service.build is None:
            continue
        if not service.build.target:
            problems.append(
                f"{filename}: service {name!r} builds without an explicit `target`, so it "
                f"gets whichever stage is last in the Dockerfile"
            )
    return problems


def waits_that_ask_membership_to_shrink(
    cases: list[dict[str, Any]], expected_nodes: int
) -> list[str]:
    """Waits whose `nodes` is below the cluster's membership.

    `nodes` counts what `/api/v1/cluster/nodes` reports, which is Raft
    membership: killing, pausing or partitioning a node does not change it.
    A case that kills one and then waits for one fewer is waiting for something
    the fault cannot produce, so it can only time out. `live_nodes` is how a
    case says a member is down, and it is what the working partition cases use.

    Above the cluster count is fine — `witness-topology` adds a fourth member
    and waits for four.
    """
    problems: list[str] = []
    for case in cases:
        for phase in ("actions", "assertions", "cleanup"):
            for index, step in enumerate(case.get(phase) or []):
                if step.get("type") not in ("wait_cluster", "cluster_topology"):
                    continue
                nodes = step.get("nodes")
                if nodes is None or nodes >= expected_nodes:
                    continue
                problems.append(
                    f"{case['id']} {phase}[{index}] waits for nodes={nodes} against a "
                    f"{expected_nodes}-member cluster; membership does not shrink when a node "
                    f"goes down — say live_nodes={nodes} instead"
                )
    return problems


def check_waits_do_not_ask_membership_to_shrink() -> None:
    """No wait asks the cluster to forget a member a fault cannot remove."""
    data = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    problems = waits_that_ask_membership_to_shrink(
        data["cases"], int(data["cluster"]["expected_nodes"])
    )
    if problems:
        raise AssertionError(" | ".join(problems))


def check_build_targets_are_explicit() -> None:
    """Every building service must name the Dockerfile stage it wants.

    A bare ``build: .`` resolves to the last stage in the Dockerfile, so
    appending a stage silently repoints every such service at it. That is not
    hypothetical: adding ``runtime-lazyfs`` — which stays root so its entrypoint
    can mount FUSE — repointed the whole 3-node cluster at it, ``initdb``
    refused to run as root, and every node restart-looped. The build succeeded
    and the image was valid, so the only symptom was a cluster that never
    converged, thirteen minutes into every HA case.

    A stage name in the compose file is the ratchet: it cannot be invalidated
    by editing the Dockerfile somewhere else.
    """
    problems: list[str] = []
    for path in sorted(PROJECT_ROOT.glob("docker-compose*.yml")):
        compose = topology.ComposeDocument.model_validate(
            yaml.safe_load(path.read_text(encoding="utf-8"))
        )
        problems.extend(implicit_build_targets(compose, path.name))
    if problems:
        raise AssertionError("; ".join(problems))


RUST_SOURCE_ROOTS: Final[tuple[str, ...]] = ("src", "crates")


def _rust_corpus() -> str:
    """Every Rust source in the workspace, concatenated."""
    chunks: list[str] = []
    for root in RUST_SOURCE_ROOTS:
        for path in (PROJECT_ROOT / root).rglob("*.rs"):
            if "target" in path.parts:
                continue
            chunks.append(path.read_text(encoding="utf-8", errors="replace"))
    if not chunks:
        raise AssertionError(
            f"no Rust sources under {RUST_SOURCE_ROOTS}; every marker would read as missing"
        )
    return "\n".join(chunks)


def missing_log_markers(markers: Mapping[str, Sequence[str]], corpus: str) -> list[str]:
    """Markers the harness greps for that no longer appear in the Rust sources."""
    return [
        f"{group}: {marker!r}"
        for group, group_markers in markers.items()
        for marker in group_markers
        if marker not in corpus
    ]


def _harness_log_markers() -> dict[str, tuple[str, ...]]:
    import correctness_lite

    return {
        "LOG_LIVENESS_MARKERS": correctness_lite.LOG_LIVENESS_MARKERS,
        "LOG_SPLIT_BRAIN_SIGNALS": correctness_lite.LOG_SPLIT_BRAIN_SIGNALS,
        "LOG_FENCE_MARKERS": correctness_lite.LOG_FENCE_MARKERS,
        "LOG_FENCE_CONFIRMED": (correctness_lite.LOG_FENCE_CONFIRMED,),
        "LOG_FENCE_MOOT": (correctness_lite.LOG_FENCE_MOOT,),
    }


def check_log_markers_still_exist() -> None:
    """Every log line the harness greps for must still be emitted somewhere.

    `correctness_lite.py` reads L2 and L3 out of the container logs by matching
    strings that live in Rust `tracing` calls, and nothing connects the two
    copies. Rewording `"potential split-brain"` in `src/` would not fail
    anything — the grep would simply stop matching, and a run with a real
    split-brain signal in its logs would report PASS. That is the silent
    direction, so the strings are pinned here.

    Matching is exact and substring-based, the same way the harness matches, so
    this asserts precisely what the harness relies on.
    """
    missing = missing_log_markers(_harness_log_markers(), _rust_corpus())
    if missing:
        raise AssertionError(
            "log markers the harness greps for are no longer emitted: "
            + "; ".join(missing)
            + ". The grep would silently stop matching, and correctness_lite would "
            "report PASS on a log containing the real signal."
        )


def embedded_python(script: str) -> list[str]:
    """The `<<'PY' ... PY` blocks a shell script feeds to an interpreter."""
    return re.findall(r"<<'PY'[^\n]*\n(.*?)\n^PY$", script, re.S | re.M)


def harness_names_used(script: str) -> set[str]:
    """Names the Elle matrix reaches for on `linearizability_register`.

    The embedded blocks are parsed rather than grepped, so a shell variable that
    happens to be spelled `harness.log` is not mistaken for an attribute access.
    The alias comes from the `import ... as` line rather than being assumed,
    because renaming it would otherwise leave this check matching nothing.
    """
    blocks = embedded_python(script)
    if not blocks:
        raise AssertionError(
            f"{ELLE_MATRIX_PATH.name} has no embedded Python blocks; this check would "
            "match nothing and pass while blind"
        )
    used: set[str] = set()
    for block in blocks:
        tree = ast.parse(block)
        aliases = {
            alias.asname
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
            if alias.name == "linearizability_register" and alias.asname
        }
        used.update(
            node.attr
            for node in ast.walk(tree)
            if isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id in aliases
        )
    return used


def module_exports(source: str) -> set[str]:
    """Top-level names a module binds: imports, defs, classes, assignments.

    Read rather than imported. Importing `linearizability_register` drags in
    psycopg and every other runtime dependency, which would make this check fail
    for reasons that have nothing to do with the names it is pinning.
    """
    exports: set[str] = set()
    for node in ast.parse(source).body:
        match node:
            case ast.Import() | ast.ImportFrom():
                exports.update(alias.asname or alias.name.split(".")[0] for alias in node.names)
            case ast.FunctionDef() | ast.AsyncFunctionDef() | ast.ClassDef():
                exports.add(node.name)
            case ast.Assign():
                exports.update(t.id for t in node.targets if isinstance(t, ast.Name))
            case ast.AnnAssign(target=ast.Name(id=name)):
                exports.add(name)
    return exports


def missing_harness_names(names: Iterable[str], exported: Container[str]) -> list[str]:
    """Names used by the matrix that the module does not export."""
    return sorted(name for name in names if name not in exported)


def check_elle_driver_names_resolve() -> None:
    """Every name the Elle matrix calls on the harness must still exist.

    `run_elle_matrix.sh` drives fault waves 2..N from a sibling process that
    imports `linearizability_register` and calls into it by attribute. The two
    files are joined by nothing, so `linreg`'s split left `find_leader` behind
    and the driver raised `AttributeError` on every attack for as long as it
    took a nightly run to say so.

    The direction that hurts is silence: the driver runs only under
    `ELLE_PROFILE=full`, which is nightly, so the PR smoke never exercises it.
    """
    missing = missing_harness_names(
        harness_names_used(ELLE_MATRIX_PATH.read_text(encoding="utf-8")),
        module_exports(LINEARIZABILITY_PATH.read_text(encoding="utf-8")),
    )
    if missing:
        raise AssertionError(
            f"{ELLE_MATRIX_PATH.name} calls names linearizability_register does not export: "
            + ", ".join(missing)
            + ". The fault-wave driver dies on AttributeError and every attack reports an "
            "infrastructure error instead of a verdict."
        )


def harness_subcommands_used(matrix_text: str) -> dict[str, str]:
    """`{script: subcommand}` for every `testing/<script>.py <word>` in the matrix.

    Only a bare word counts: an option (`--artifact-dir`) is an argument, not a
    subcommand.
    """
    found: dict[str, str] = {}
    for match in re.finditer(r"testing/([a-z_]+)\.py\s+([a-z][a-z-]*)\b", matrix_text):
        found[match.group(1)] = match.group(2)
    return found


def module_defines_subcommand(source: str, name: str) -> bool:
    """Whether `source` registers `name` as a Typer command.

    Matches the decorator and the function it names — a single-command app
    (`@app.command()` on one function, invoked with no verb) registers nothing
    a caller may pass as a word.
    """
    if not re.search(r"@app\.command\(", source):
        return False
    commands = re.findall(r"@app\.command\([^)]*\)\s*\ndef\s+([a-z_]+)", source)
    named = re.findall(r"@app\.command\(\s*[\"']([a-z-]+)[\"']", source)
    return name in named or (len(commands) > 1 and name in commands)


def check_harness_subcommands_exist() -> None:
    """A matrix step must not call a harness with a verb the harness rejects.

    `correctness-lite-invariants` called `correctness_lite.py run` against a
    single-command Typer app, which answers "Got unexpected extra argument
    (run)" and exits 2. The case had been failing on that alone, and could not
    say so, because it sits at position seventeen of a nightly suite that had
    not reached position eleven in months.
    """
    wrong: list[str] = []
    for script, verb in harness_subcommands_used(MATRIX_PATH.read_text(encoding="utf-8")).items():
        path = TESTING_DIR / f"{script}.py"
        if not path.exists():
            wrong.append(f"{script}.py does not exist")
            continue
        if not module_defines_subcommand(path.read_text(encoding="utf-8"), verb):
            wrong.append(f"{script}.py has no {verb!r} command")
    if wrong:
        raise AssertionError(
            "matrix steps call harnesses with arguments they reject: "
            + "; ".join(wrong)
            + ". The step exits 2 before doing anything, and the case reports that as its own "
            "failure."
        )


def check_ci_runs_every_case() -> None:
    """Every case is run by a workflow, or says in the matrix why it is not.

    `ha-ci.yml` used to restate the `ha-parallel` case list, and the copy fell
    twelve cases behind the suite: written, maintained, counted in `--list`, and
    executed by nothing. The workflow now derives its matrix from
    `--emit-cases`, so the drift cannot recur; what this guards is the escape
    hatch, since an exclusion with no reason is the same silence in a new place.
    """
    matrix = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    suited = {case_id for suite in matrix["suites"].values() for case_id in suite["cases"]}
    blank: list[str] = []
    orphaned: list[str] = []
    for case in matrix["cases"]:
        reason = case.get("ci_excluded_reason")
        if reason is not None and not reason.strip():
            blank.append(case["id"])
        if case["id"] not in suited and not reason:
            orphaned.append(case["id"])
    problems: list[str] = []
    if blank:
        problems.append(f"excluded with a blank reason: {', '.join(sorted(blank))}")
    if orphaned:
        problems.append(f"in no suite and unexplained: {', '.join(sorted(orphaned))}")
    if problems:
        raise AssertionError(
            "; ".join(problems) + ". A case CI never runs reads as coverage; give it a "
            "`ci_excluded_reason` saying why, or put it in a suite."
        )


def check_workflow_matrix_is_derived() -> None:
    """`ha-ci.yml` must build its parallel matrix from the suite, not restate it.

    A literal case list is exactly what went stale. This keeps the derivation in
    place rather than checking the two lists agree today.
    """
    workflow = (PROJECT_ROOT / ".github/workflows/ha-ci.yml").read_text(encoding="utf-8")
    if "--emit-cases" not in workflow:
        raise AssertionError(
            "ha-ci.yml no longer enumerates ha-parallel cases with --emit-cases. "
            "A hardcoded list drifts from the suite silently."
        )
    if "fromJSON(needs.ha-parallel-cases.outputs.cases)" not in workflow:
        raise AssertionError(
            "the ha-parallel job does not consume the enumerated case list, so the "
            "enumeration proves nothing about what runs."
        )


def check_fault_injection_confined() -> None:
    """Keep direct fault injection confined to the modules already tracked for it.

    A fault has to verify its own effect or it reads as coverage while injecting
    nothing; that verification lives in `fault_primitives.py`. This checks only
    which modules inject directly, not how many times, because a count is noise
    that churns on unrelated edits without saying anything more.
    """
    problems: list[str] = []
    # Includes package subdirectories: moving an attack into one would otherwise
    # walk straight out of this check.
    sources = sorted(TESTING_DIR.glob("*.py")) + sorted(TESTING_DIR.glob("*/*.py"))
    for path in sources:
        if path.name in FAULT_VERB_SCAN_EXEMPT or path.name.startswith("test_"):
            continue
        injects = bool(count_raw_fault_verbs(path.read_text(encoding="utf-8")))
        pending = path.name in PENDING_FAULT_MIGRATION
        if injects and not pending:
            problems.append(
                f"{path.name} injects faults directly; route them through "
                f"{PRIMITIVE_MODULE}, which verifies its own effect and resolves "
                f"docker names against the active compose project"
            )
        elif pending and not injects:
            problems.append(
                f"{path.name} no longer injects faults directly — drop it from "
                f"PENDING_FAULT_MIGRATION so it cannot regress unnoticed"
            )
    if problems:
        raise AssertionError(" | ".join(problems))


MARKDOWN_LINK_PATH = re.compile(
    r"\[[^\]]*\]\(([^)\s]+\.(?:md|py|rs|sql|tla|toml|ya?ml|sh))(?:#[^)]*)?\)"
)
"""Explicit markdown links in prose docs — not freeform path tokens."""

FILE_REFERENCE = re.compile(
    r"(?<![\w./-])((?:[\w.-]+/)*[\w.-]+\.(?:md|py|rs|sql|tla|toml|ya?ml|sh))(?![\w/])"
)
"""A token in case text that reads as a path to a file in this repository."""

CROSS_REF_PRUNE: Final[frozenset[str]] = frozenset(
    {".git", ".venv", "__pycache__", "target", "node_modules", "backups", "states", "store"}
)
"""Directories that hold build output or run artifacts, not referenceable sources."""


def file_references(node: Any) -> set[str]:
    """Collect every path-shaped token appearing anywhere under ``node``.

    Serialised and scanned rather than walked by type. A case is JSON, so
    rendering it back to JSON reaches every string it holds at any depth
    without the traversal having to know the shape — and a value nested one
    level deeper than the walk expected is how a reference goes unchecked.
    """
    text = node if type(node) is str else json.dumps(node)
    return set(FILE_REFERENCE.findall(text))


def unresolved_file_references(
    refs: Iterable[str], rel_paths: Container[str], basenames: Container[str]
) -> list[str]:
    """Return the references that name no file, by full path or by basename.

    Basenames count because case text says ``network.rs`` where the file is
    ``src/cluster/network.rs``, and demanding the full path would push authors
    toward writing no reference at all.
    """
    return sorted({ref for ref in refs if ref not in rel_paths and Path(ref).name not in basenames})


def repo_file_index() -> tuple[set[str], set[str]]:
    """Every referenceable file in the repository, by relative path and by name."""
    rel_paths: set[str] = set()
    basenames: set[str] = set()
    for dirpath, dirnames, filenames in PROJECT_ROOT.walk():
        dirnames[:] = [
            d for d in dirnames if d not in CROSS_REF_PRUNE and (d == ".github" or d[0] != ".")
        ]
        for name in filenames:
            rel_paths.add(str((dirpath / name).relative_to(PROJECT_ROOT)))
            basenames.add(name)
    return rel_paths, basenames


PREFLIGHT_PATH = PROJECT_ROOT / "scripts" / "preflight.sh"
WORKFLOW_DIR = PROJECT_ROOT / ".github" / "workflows"

MIRRORS = re.compile(r"^[ \t]*#\s*mirrors:\s*(\S+\.yml):(\S+)[ \t]*$", re.MULTILINE)
"""`# mirrors: ci.yml:clippy` above a gate in `preflight.sh`."""

PREFLIGHT_CANNOT_RUN: Final[dict[str, str]] = {
    "ci.yml:msrv": "needs a second toolchain installed; compilation is covered by clippy",
    "ci.yml:bench": "compiles the benchmark harness only; nothing a code edit breaks silently",
    "ci.yml:build": "release artifact build; the ci profile already compiles everything",
    "ci.yml:docker": "builds the image, which every harness run does anyway",
    "ci.yml:simulation": "the same test in an optimized build; `cargo test` runs its first seeds",
    "ci.yml:session-state-oracle": (
        "needs a live PostgreSQL, which CI gets from a service container and a "
        "developer machine may not have; run it by hand with PGBATTERY_ORACLE_PSQL"
    ),
}
"""CI jobs `preflight.sh` deliberately does not mirror, and why.

A job absent from both this map and preflight's `# mirrors:` annotations fails
the lint. That is the point: the failure this script exists to prevent came from
a check running in CI that nothing ran here.
"""


def workflow_job_names(source: str) -> set[str]:
    """The job ids defined in a workflow, which are the keys under `jobs:`."""
    parsed = yaml.safe_load(source)
    jobs = parsed.get("jobs", {}) if isinstance(parsed, dict) else {}
    return set(jobs) if isinstance(jobs, dict) else set()


def job_run_commands(source: str, job: str) -> list[str]:
    """The single-line `run:` commands of one job, in order.

    Single-line only. A multi-line block is a script rather than a command and
    cannot be matched as text; those stay covered by the `# mirrors:`
    annotation, which is weaker and is called out where one is used.
    """
    parsed = yaml.safe_load(source)
    steps = parsed.get("jobs", {}).get(job, {}).get("steps", []) or []
    return [
        step["run"].strip()
        for step in steps
        if isinstance(step, dict)
        and isinstance(step.get("run"), str)
        and "\n" not in step["run"].strip()
    ]


def unrun_job_steps(commands: Iterable[str], preflight: str) -> list[str]:
    """Commands a mirrored job runs that do not appear in `preflight.sh`.

    Verbatim, because a paraphrase is a different gate. `ruff format --check`
    lived in the same job as two commands preflight already ran, so mirroring at
    job granularity called that job covered while four of its six steps ran
    nowhere locally — and one of them failed the push that proved it.
    """
    return [command for command in commands if command not in preflight]


def unmirrored_ci_jobs(
    ci_jobs: Iterable[str], mirrored: Container[str], excused: Container[str]
) -> list[str]:
    """CI jobs that `preflight.sh` neither runs nor says why it cannot."""
    return sorted(job for job in ci_jobs if job not in mirrored and job not in excused)


def check_preflight_mirrors_ci() -> None:
    """Verify `scripts/preflight.sh` still covers every gate CI applies.

    The pre-push hook is only a guarantee while it runs what CI runs. A lint job
    added to a workflow and not here would go back to being discovered by a red
    push, which is the failure the script was written to end.
    """
    preflight = PREFLIGHT_PATH.read_text(encoding="utf-8")
    mirrored = {f"{wf}:{job}" for wf, job in MIRRORS.findall(preflight)}

    problems: list[str] = []
    for claim in sorted(mirrored):
        workflow, job = claim.split(":", 1)
        path = WORKFLOW_DIR / workflow
        if not path.exists():
            problems.append(f"preflight mirrors {claim}, but {workflow} does not exist")
            continue
        source = path.read_text(encoding="utf-8")
        if job not in workflow_job_names(source):
            problems.append(f"preflight mirrors {claim}, but that workflow defines no such job")
            continue
        missing = unrun_job_steps(job_run_commands(source, job), preflight)
        if missing:
            problems.append(f"{claim} runs commands preflight.sh does not: {missing}")

    ci_jobs = {
        f"ci.yml:{job}"
        for job in workflow_job_names((WORKFLOW_DIR / "ci.yml").read_text(encoding="utf-8"))
    }
    unmirrored = unmirrored_ci_jobs(ci_jobs, mirrored, PREFLIGHT_CANNOT_RUN)
    if unmirrored:
        problems.append(
            "CI jobs neither run by preflight.sh nor listed in PREFLIGHT_CANNOT_RUN "
            f"with a reason: {unmirrored}"
        )

    stale = sorted(set(PREFLIGHT_CANNOT_RUN) - ci_jobs)
    if stale:
        problems.append(f"PREFLIGHT_CANNOT_RUN excuses jobs that no longer exist: {stale}")

    if problems:
        raise AssertionError(" | ".join(problems))


def check_scheduled_workflows_are_watched() -> None:
    """Verify a red run of every scheduled workflow opens an issue."""
    sources = {path.name: path.read_text(encoding="utf-8") for path in WORKFLOW_DIR.glob("*.y*ml")}
    if problems := scheduled_workflows.coverage_problems(sources):
        raise AssertionError(" | ".join(problems))


def check_case_cross_references_resolve() -> None:
    """Verify every file a case names is in the repository.

    Eighty cases carried a ``tests_md_ref`` naming ``docs/TESTS.md`` or
    ``BUGS.md``, neither of which was ever committed, and it held for eighty
    cases because nothing checked it. A case's own text is what somebody reads
    when the case and the product disagree about what should happen, so a
    reference that resolves to nothing is worse than no reference at all.
    """
    rel_paths, basenames = repo_file_index()
    data = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))
    problems = [
        f"{case['id']}: {', '.join(unresolved)}"
        for case in data["cases"]
        if (unresolved := unresolved_file_references(file_references(case), rel_paths, basenames))
    ]
    if problems:
        raise AssertionError(
            "case text names files that are not in the repository — " + " | ".join(problems)
        )


CLUSTER_PORTS: Final[tuple[int, ...]] = tuple(
    sorted(
        set(topology.GATEWAY_PORTS)
        | set(topology.MGMT_PORTS.values())
        | set(topology.METRICS_PORTS.values())
    )
)
"""Every port this cluster publishes, from the compose file rather than a list."""

CLUSTER_PORT_LITERAL_OK: Final[frozenset[str]] = frozenset(
    {
        "topology.py",
        "lint_matrix.py",
        "test_topology.py",
    }
)
"""Files where a published port may legitimately appear as a literal.

`topology.py` derives them and its own test pins what it derived; this file
names them to look for them. Anywhere else, a literal is a second copy of a
fact the compose file already states.
"""

PROSE_DOCS: Final[tuple[str, ...]] = (
    "HARDENING.md",
    "CLAUDE.md",
    "docs/STATE_MACHINE.md",
    "docs/CONTRACTS.md",
)
"""Documents that describe the system rather than instruct a tool.

These are the ones a reader consults when the code and their expectation
disagree, so a path in them that resolves to nothing is a wrong answer given
with confidence.
"""

PROSE_DOCS_PATHS: Final[tuple[Path, ...]] = tuple(PROJECT_ROOT / doc for doc in PROSE_DOCS)

PROSE_REFERENCE_EXEMPT: Final[dict[str, str]] = {}
"""References that name no file here on purpose, and why.

Empty, and the mechanism stays: an exemption is a claim about a specific string,
so it has to be written down next to the check rather than smuggled in as a
pattern that would also hide the next stale path.
"""


def restated_cluster_ports(source: str, ports: Container[int]) -> list[str]:
    """Module-level constants that write a published port out instead of deriving it.

    Every service name, address and published port comes from `topology.py`,
    which reads the compose file named by `COMPOSE_FILE`. A harness that spells
    one itself reaches nothing when the port moves, and an unreachable node is
    recorded `indeterminate` — which the L1 verdict reads as "no acceptance
    observed". It passes while blind, which this repo has been bitten by often
    enough to gate.

    Only module-level assignments, and parsed rather than matched. That is
    where the drift happens — a harness declaring its own `PORTS` list — and
    scanning every line instead would flag the literals a test uses as fixture
    data, which are assertions about a value rather than a way of reaching a
    node.
    """
    collector = _PortLiterals(ports)
    for statement in ast.parse(source).body:
        collector.visit(statement)
    return collector.found


class _PortLiterals(ast.NodeVisitor):
    """Records the published ports written literally into a constant's value.

    Dispatches on node type through `NodeVisitor` rather than testing for it,
    so the traversal reads as the grammar it walks. `visit` is only ever handed
    a top-level statement, and only assignments recurse, which is what keeps a
    literal inside a function body out of the result.
    """

    def __init__(self, ports: Container[int]) -> None:
        self.ports = ports
        self.found: list[str] = []
        self._line = 0

    def visit_Assign(self, node: ast.Assign) -> None:
        self._line = node.lineno
        self.visit(node.value)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        self._line = node.lineno
        if node.value is not None:
            self.visit(node.value)

    def visit_Constant(self, node: ast.Constant) -> None:
        if node.value in self.ports:
            self.found.append(f"line {self._line}: {node.value!r}")

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        """A literal in a function body is fixture data, not a way to reach a node."""

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        """Same, and a class body is where a test's expected values live."""


def check_derived_rust_constants_resolve() -> None:
    """Every Rust constant the harness derives must still be found.

    Fault timings are read out of the Rust source rather than restated, which
    is right, but the reading is by pattern and a renamed or rewritten constant
    only surfaces when a suite reaches for it — minutes into a docker run, as a
    precondition failure that reads like a broken cluster. Resolving them all
    here turns that into a lint failure in the second it takes to parse.
    """
    fp.read_system_timings()
    fp.replication_slot_prefix()


FAULT_COMMAND: Final[re.Pattern[str]] = re.compile(
    r"docker compose (?:kill|stop|start|restart|pause|unpause)\b"
    r"|docker network (?:dis)?connect\b|(?<![\w-])pkill\b|\biptables\s+-[AID]\b"
)


def step_timing_problems(step: Mapping[str, Any]) -> list[str]:
    """What keeps a step's hold or wait from following the system's timers."""
    kind = str(step.get("type"))
    problems = []
    if kind == "sleep":
        problems.append("a sleep names no timer: hold a fault, or wait with 'within'")
    if kind == "hold" and not step.get("comment"):
        problems.append("a hold says in its comment why it is that long")
    if "within" in step and FAULT_COMMAND.search(str(step.get("cmd", ""))):
        problems.append("'within' repeats its command, and this one injects a fault")
    spans = {"for": step.get("for", "")} if kind == "hold" else {}
    if "within" in step:
        spans["within"] = step["within"]
    for name, text in spans.items():
        try:
            Span.parse(str(text))
        except SpanError as exc:
            problems.append(f"'{name}': {exc}")
    return problems


def check_holds_and_waits_name_a_timer() -> None:
    """No step holds a fault, or waits, for a literal number of seconds.

    A literal is right on the day it is tuned and straddles nothing once the
    constant behind it moves.
    """
    cases = json.loads(MATRIX_PATH.read_text(encoding="utf-8"))["cases"]
    problems = [
        f"{case['id']} {phase}[{index}]: {problem}"
        for case in cases
        for phase in ("actions", "assertions", "cleanup")
        for index, step in enumerate(case.get(phase) or [])
        for problem in step_timing_problems(step)
    ]
    if problems:
        raise AssertionError(" | ".join(problems))


BARE_FINAL: Final[re.Pattern[str]] = re.compile(r"\s*\w+\s*:\s*Final\s*=")


def bare_finals(text: str) -> list[int]:
    """Line numbers annotated with a bare `Final`, which states no type."""
    return [n for n, line in enumerate(text.splitlines(), start=1) if BARE_FINAL.match(line)]


def check_finals_state_their_type() -> None:
    """Every `Final` names its type: `Final[int]`, never a bare `Final`."""
    sources = [*TESTING_DIR.glob("*.py"), *TESTING_DIR.glob("*/*.py")]
    sources += (PROJECT_ROOT / "demo").glob("*.py")
    problems = [
        f"{path.relative_to(PROJECT_ROOT)}:{n}"
        for path in sorted(sources)
        for n in bare_finals(path.read_text(encoding="utf-8"))
    ]
    if problems:
        raise AssertionError("bare Final, write Final[T]: " + ", ".join(problems))


def check_harness_derives_cluster_ports() -> None:
    """No harness script may restate a port `topology.py` already publishes."""
    problems = []
    for path in sorted(TESTING_DIR.glob("*.py")):
        if path.name in CLUSTER_PORT_LITERAL_OK:
            continue
        if offenders := restated_cluster_ports(path.read_text(encoding="utf-8"), CLUSTER_PORTS):
            problems.append(f"{path.name} -> {'; '.join(offenders)}")
    if problems:
        raise AssertionError(
            "harness scripts restate published ports instead of deriving them from "
            "topology.py — " + " | ".join(problems)
        )


def check_prose_file_references_resolve() -> None:
    """Markdown links in selected docs must name files that exist.

    Freeform `foo.md` tokens are not scanned — that froze essay wording.
    Case text still uses FILE_REFERENCE via check_case_cross_references_resolve.
    """
    rel_paths, basenames = repo_file_index()
    problems: list[str] = []
    for doc in PROSE_DOCS:
        content = (PROJECT_ROOT / doc).read_text(encoding="utf-8")
        refs = set(MARKDOWN_LINK_PATH.findall(content))
        dangling = unresolved_file_references(refs, rel_paths, basenames)
        # Apply exemptions
        dangling = [
            r
            for r in dangling
            if r not in PROSE_REFERENCE_EXEMPT and Path(r).name not in PROSE_REFERENCE_EXEMPT
        ]
        if dangling:
            problems.append(f"{doc}: {dangling}")
    if problems:
        raise AssertionError("prose docs link to missing files — " + " | ".join(problems))


def load_state_machine_inventory() -> dict[str, Any]:
    """Owned types/enums/foreign names from state_machine_inventory.toml."""
    if not STATE_MACHINE_INVENTORY_PATH.exists():
        raise AssertionError(f"{STATE_MACHINE_INVENTORY_PATH} not found")
    data = tomllib.loads(STATE_MACHINE_INVENTORY_PATH.read_text(encoding="utf-8"))
    enums = data.get("enums") or {}
    types = data.get("types") or []
    foreign = data.get("foreign") or {}
    if not isinstance(enums, dict) or not isinstance(types, list) or not isinstance(foreign, dict):
        raise AssertionError(f"{STATE_MACHINE_INVENTORY_PATH}: bad shape")
    return {"enums": enums, "types": types, "foreign": foreign}


# Retained for unit tests that exercise CamelCase detection.
def is_rust_type_name(token: str) -> bool:
    return token.isidentifier() and token[:1].isupper() and not token.isupper()


def without_string_literals(line: str) -> str:
    pieces = line.split('"')
    return "".join(piece for index, piece in enumerate(pieces) if index % 2 == 0)


def rust_sources() -> list[Path]:
    files: list[Path] = []
    for directory in ("src", "crates"):
        files.extend(sorted((PROJECT_ROOT / directory).rglob("*.rs")))
    return files


RUST_VISIBILITY: Final[re.Pattern[str]] = re.compile(r"^pub(\([^)]*\))?\s+")


def without_visibility(line: str) -> str:
    """A Rust line stripped and without its leading `pub`, `pub(super)`, ..."""
    return RUST_VISIBILITY.sub("", line.strip())


def declared_types(sources: Iterable[Path]) -> dict[str, Path]:
    keywords = ("enum ", "struct ", "trait ", "type ")
    found: dict[str, Path] = {}
    for path in sources:
        for line in path.read_text(encoding="utf-8").splitlines():
            stripped = without_visibility(line)
            for keyword in keywords:
                if not stripped.startswith(keyword):
                    continue
                # An indented alias is a trait impl's associated type.
                if keyword == "type " and line[0].isspace():
                    continue
                name = stripped[len(keyword) :].strip()
                for terminator in ("<", "{", "(", ";", ":", "=", " "):
                    name = name.split(terminator, maxsplit=1)[0]
                if name:
                    found.setdefault(name, path)
    return found


def enum_variant_index(sources: Iterable[Path]) -> dict[str, set[str]]:
    index: dict[str, set[str]] = {}
    for path in sources:
        lines = path.read_text(encoding="utf-8").splitlines()
        for start_i, line in enumerate(lines):
            stripped = without_visibility(line)
            if not stripped.startswith("enum "):
                continue
            name = stripped[len("enum ") :].split("<")[0].split("{")[0].strip()
            if not name.isidentifier() or name in index:
                continue
            variants: set[str] = set()
            depth = 0
            opened = False
            for body_line in lines[start_i:]:
                if depth == 1:
                    head = body_line.strip().split("(")[0].split("{")[0].split(",")[0].strip()
                    if head[:1].isupper() and head.isidentifier():
                        variants.add(head)
                code = without_string_literals(body_line)
                depth += code.count("{") - code.count("}")
                opened = opened or depth > 0
                if opened and depth == 0:
                    break
            index[name] = variants
    return index


def check_state_machine_names_resolve() -> None:
    """Every type in the inventory must still exist in the workspace."""
    inv = load_state_machine_inventory()
    sources = rust_sources()
    variants = enum_variant_index(sources)
    known = declared_types(sources).keys() | set().union(*variants.values(), set())
    foreign = set(inv["foreign"])
    missing = sorted(
        token
        for token in inv["types"]
        if is_rust_type_name(token) and token not in known and token not in foreign
    )
    if missing:
        raise AssertionError(
            f"{STATE_MACHINE_INVENTORY_PATH.name} names types the workspace does not define: "
            f"{', '.join(missing)}"
        )


def check_state_machine_describes_whole_enums() -> None:
    """Inventory enums must list every Rust variant."""
    inv = load_state_machine_inventory()
    index = enum_variant_index(rust_sources())
    problems = []
    for name, listed in sorted(inv["enums"].items()):
        listed_set = set(listed)
        if name not in index:
            problems.append(f"{name}: not an enum in the workspace")
            continue
        if undescribed := sorted(index[name] - listed_set):
            problems.append(f"{name}: missing variants {', '.join(undescribed)}")
        if extra := sorted(listed_set - index[name]):
            problems.append(f"{name}: inventory lists unknown variants {', '.join(extra)}")
    if problems:
        raise AssertionError(
            f"{STATE_MACHINE_INVENTORY_PATH.name} enum inventory drift — " + " | ".join(problems)
        )


def check_state_machine_foreign_names_are_still_needed() -> None:
    """Foreign exemptions must not name a type the workspace now defines."""
    # Unit tests may patch STATE_MACHINE_FOREIGN_TYPES; otherwise read inventory.
    foreign = STATE_MACHINE_FOREIGN_TYPES or load_state_machine_inventory()["foreign"]
    known = declared_types(rust_sources())
    stale = sorted(name for name in foreign if name in known)
    if stale:
        raise AssertionError(
            "foreign type exemptions now defined in the workspace: " + ", ".join(stale)
        )


# Patched by unit tests; populated from inventory at import when available.
# Only a missing file is tolerated: an inventory that exists and cannot be read
# must raise, because an empty exemption set makes the staleness check below
# pass having nothing to check.
STATE_MACHINE_FOREIGN_TYPES: dict[str, str] = {}
with contextlib.suppress(FileNotFoundError):
    STATE_MACHINE_FOREIGN_TYPES = dict(load_state_machine_inventory()["foreign"])


def check_no_cluster_state_leader_projection() -> None:
    """ClusterState must not grow local leader_id/leader_addr projections again."""
    sm = (PROJECT_ROOT / "src/governor/state_machine.rs").read_text(encoding="utf-8")
    if "pub leader_id:" in sm or "pub leader_addr:" in sm:
        raise AssertionError(
            "ClusterState must not carry leader_id/leader_addr projections; "
            "use RaftMetrics::current_leader and leader_rx (docs/STATE_MACHINE.md)"
        )
    raft = (PROJECT_ROOT / "src/governor/raft.rs").read_text(encoding="utf-8")
    if "state.leader_id" in raft or "state.leader_addr" in raft:
        raise AssertionError("governor/raft.rs must not write ClusterState leader projections")


def check_prose_exemptions_are_still_needed() -> None:
    """Verify no exemption names a file that now exists, or that nothing cites."""
    rel_paths, basenames = repo_file_index()
    cited: set[str] = set()
    for doc in PROSE_DOCS:
        cited |= set(MARKDOWN_LINK_PATH.findall((PROJECT_ROOT / doc).read_text(encoding="utf-8")))
    stale = sorted(
        ref
        for ref in PROSE_REFERENCE_EXEMPT
        if ref not in cited or ref in rel_paths or Path(ref).name in basenames
    )
    if stale:
        raise AssertionError(
            "PROSE_REFERENCE_EXEMPT entries that no longer describe anything — " + ", ".join(stale)
        )


# ---------------------------------------------------------------------------
# TLA+ specs: the mapping onto the binary they are a proof about
# ---------------------------------------------------------------------------

TLA_DIR: Final[Path] = PROJECT_ROOT / "tla"

PATH_SUFFIXES: Final[tuple[str, ...]] = (
    ".rs",
    ".md",
    ".tla",
    ".cfg",
    ".toml",
    ".py",
    ".yaml",
    ".yml",
    ".sh",
)
"""Extensions that make a token a path rather than a name to read out of it."""

TOKEN_TRIM: Final[str] = ".,;:()[]<>`'\"—"
"""Punctuation a spec's prose wraps a path or a name in."""


def tla_specs() -> list[Path]:
    """Every spec whose header claims to map onto this workspace."""
    specs = sorted(TLA_DIR.glob("*.tla"))
    if not specs:
        raise AssertionError(f"{TLA_DIR} holds no specs — the directory or the suffix has moved")
    return specs


def rust_paths_named(line: str) -> list[str]:
    """The `.rs` paths a line of spec prose names."""
    return [token for raw in line.split() if (token := raw.strip(TOKEN_TRIM)).endswith(".rs")]


def code_identifiers_named(line: str) -> set[str]:
    """The Rust identifiers a line of spec prose cites.

    An underscore or a pair of empty parentheses is what marks a citation; the
    English around it has neither. So `node_lsns.get(&n)` yields `node_lsns`
    alone, and `bootstrap path` yields nothing — which is what keeps this off
    ordinary words that happen to sit next to a path.
    """
    scannable = " ".join(
        " " if "/" in raw or raw.strip(TOKEN_TRIM).endswith(PATH_SUFFIXES) else raw
        for raw in line.split()
    )
    found: set[str] = set()
    run: list[str] = []
    for index, char in enumerate(scannable + " "):
        if char.isalnum() or char == "_":
            run.append(char)
            continue
        token, run = "".join(run), []
        called = scannable[index : index + 2] == "()"
        if token and not token[:1].isdigit() and ("_" in token or called):
            found.add(token)
    return found


def resolve_rust_path(reference: str, sources: Sequence[Path]) -> Path | None:
    """The workspace file a `.rs` reference names, matched by path suffix.

    Suffix rather than basename: the specs write `governor/lease.rs` and
    `gateway/handlers/mod.rs`, and matching on the basename alone would let the
    second resolve to any of the workspace's many `mod.rs`.
    """
    wanted = Path(reference).parts
    for candidate in sources:
        if candidate.relative_to(PROJECT_ROOT).parts[-len(wanted) :] == wanted:
            return candidate
    return None


def prose_indent(line: str) -> int:
    """How far a spec's comment line is indented past its comment marker.

    `\\*`, `(*` and the ` *` of a block are the markers; what follows them is
    the prose, and its indentation is what says whether a line continues the
    one above or starts something new.
    """
    stripped = line.lstrip()
    for marker in ("\\*", "(*", "*)", "*"):
        if stripped.startswith(marker):
            stripped = stripped[len(marker) :]
            break
    return len(stripped) - len(stripped.lstrip())


def attributed_lines(text: str) -> Iterable[tuple[int, str, str]]:
    """Each line of a spec paired with the source it names or continues.

    A line naming exactly one `.rs` attributes itself and every line indented
    past it: a `CODE:` or `Reality:` entry that wraps onto three more lines is
    still describing that one file, and a name on a continuation is as much a
    claim about it as one on the first line. A line naming several sources
    attributes nothing, because there is no saying which of them a name on it
    belongs to.
    """
    source = ""
    indent = 0
    for number, line in enumerate(text.splitlines(), start=1):
        named = rust_paths_named(line)
        if len(named) == 1:
            source, indent = named[0], prose_indent(line)
        elif named or prose_indent(line) <= indent:
            source = ""
        yield number, line, source


def load_tla_code_map() -> dict[str, dict[str, list[str]]]:
    """spec stem → {rust path suffix → symbols} from tla/code_map.toml."""
    if not TLA_CODE_MAP_PATH.exists():
        raise AssertionError(f"{TLA_CODE_MAP_PATH} not found")
    raw = tomllib.loads(TLA_CODE_MAP_PATH.read_text(encoding="utf-8"))
    out: dict[str, dict[str, list[str]]] = {}
    for spec, mapping in raw.items():
        if not isinstance(mapping, dict):
            raise AssertionError(f"{TLA_CODE_MAP_PATH}: [{spec}] must be a table")
        out[spec] = {
            str(path): list(syms) if isinstance(syms, list) else []
            for path, syms in mapping.items()
        }
    return out


def check_spec_code_references_resolve() -> None:
    """Every file and symbol in tla/code_map.toml must exist.

    Spec header comments may still describe the mapping for humans; the TOML
    registry is what lint resolves.
    """
    sources = rust_sources()
    code_map = load_tla_code_map()
    spec_stems = {p.stem for p in tla_specs()}
    unresolved_files: list[str] = []
    absent_symbols: list[str] = []
    unknown_specs = sorted(set(code_map) - spec_stems)
    unmapped_specs = sorted(spec_stems - set(code_map))
    texts: dict[Path, str] = {}
    for spec, mapping in sorted(code_map.items()):
        for reference, symbols in sorted(mapping.items()):
            path = resolve_rust_path(reference, sources)
            if path is None:
                unresolved_files.append(f"{spec} -> {reference}")
                continue
            text_body = texts.setdefault(path, path.read_text(encoding="utf-8"))
            if absent := sorted(n for n in symbols if n not in text_body):
                absent_symbols.append(f"{spec} {reference} -> {', '.join(absent)}")
    problems = []
    if unknown_specs:
        problems.append(f"code_map names unknown specs: {unknown_specs}")
    if unmapped_specs:
        problems.append(f"specs missing from code_map: {unmapped_specs}")
    if unresolved_files:
        problems.append("sources that do not exist: " + " | ".join(unresolved_files))
    if absent_symbols:
        problems.append("names not found in the source cited: " + " | ".join(absent_symbols))
    if problems:
        raise AssertionError("TLA+ code_map drift — " + " ; ".join(problems))


def tla_config_constants(text: str) -> dict[str, int]:
    """The integer constants a TLC config assigns.

    Comment lines go first: a `\\*` line is prose, and these configs discuss
    their own ratios in the same `Name = value` shape the assignments use.
    """
    found: dict[str, int] = {}
    for line in text.splitlines():
        if line.lstrip().startswith("\\*"):
            continue
        name, separator, value = line.partition("=")
        name, value = name.strip(), value.strip()
        if separator and name.isidentifier() and value.isdigit():
            found[name] = int(value)
    return found


def lease_fencing_tick_problems(
    constants: Mapping[str, int], timings: fp.SystemTimings
) -> list[str]:
    """How a `lease_fencing` model's ticks disagree with the shipped timings.

    One tick is `LeaseDuration` divided into the shipped lease, and on that
    scale `QuorumTimeout` and `HoldDown` must be the milliseconds the binary
    runs on — `SystemTimings.promotion_holddown_ms` is where the hold-down's
    value comes from, so the model does not get to choose it either.

    `VoteDelay` is held at the boundary those timings admit, `HoldDown -
    QuorumTimeout`: the longest a candidacy may take to reach a majority before
    a deposed leader's self-fence trails the winner's promotion. A shorter one
    explores only the interior of the safe region, which is not where an
    off-by-one in the argument would show.
    """
    missing = sorted({"QuorumTimeout", "LeaseDuration", "HoldDown", "VoteDelay"} - constants.keys())
    if missing:
        return [f"assigns no {', '.join(missing)}"]
    lease_ticks = constants["LeaseDuration"]
    lease_ms = timings.lease_duration_ms
    if lease_ticks <= 0 or lease_ms % lease_ticks:
        return [f"LeaseDuration={lease_ticks} does not divide the {lease_ms} ms lease into ticks"]
    tick_ms = lease_ms // lease_ticks
    holddown_ms = timings.promotion_holddown_ms
    expected = {
        "QuorumTimeout": timings.quorum_timeout_ms,
        "HoldDown": holddown_ms,
        "VoteDelay": holddown_ms - timings.quorum_timeout_ms,
    }
    return [
        f"{name}={constants[name]} ticks is {constants[name] * tick_ms} ms, not {want} ms"
        for name, want in expected.items()
        if constants[name] * tick_ms != want
    ]


def check_lease_fencing_model_matches_the_shipped_timings() -> None:
    """`lease_fencing`'s ticks must be the milliseconds the binary ships.

    The spec's safety argument rests on three timing constants, and its models
    state them in ticks. TLC checks the model, not the deployment: raise
    `QUORUM_TIMEOUT_MS` and every spec still passes, because the config picked
    its own numbers, and only the ratio between them is what the spec assumes.
    Deriving the tick from the lease and requiring the rest to land on the
    shipped milliseconds is what makes a green `make check` a statement about
    this binary rather than about an arithmetic relationship.

    Every `lease_fencing*.cfg` is held to it, the counterexample included: that
    model differs by one flag and nothing else, and a second set of timings
    hiding in it would make the counterexample a proof about a system nobody
    runs.
    """
    timings = fp.read_system_timings()
    configs = sorted(TLA_DIR.glob("lease_fencing*.cfg"))
    if not configs:
        raise AssertionError(f"no lease_fencing configs under {TLA_DIR} — this would check nothing")
    problems = []
    for path in configs:
        constants = tla_config_constants(path.read_text(encoding="utf-8"))
        if found := lease_fencing_tick_problems(constants, timings):
            problems.append(f"{path.name}: {'; '.join(found)}")
    if problems:
        raise AssertionError(
            "lease_fencing models no longer state the shipped timings — " + " | ".join(problems)
        )


TLA_DEFINITION: Final[re.Pattern[str]] = re.compile(
    r"^([A-Za-z_][A-Za-z0-9_]*)\s*(?:\([^)]*\))?\s*==", re.MULTILINE
)


def tla_definitions(text: str) -> set[str]:
    """The operators a spec defines at the start of a line, with or without
    arguments."""
    return set(TLA_DEFINITION.findall(text))


def trace_rule_problems(
    rules: Sequence[trace_check.Rule], definitions: Mapping[str, set[str]]
) -> list[str]:
    """Trace rules that cite nothing, or cite a spec definition that does not
    exist, and specs that no rule cites."""
    problems = []
    for rule in rules:
        if not rule.refs:
            problems.append(f"{rule.name} cites no spec definition")
        for ref in rule.refs:
            spec, _, name = ref.partition(".")
            if spec not in definitions:
                problems.append(f"{rule.name}: no tla/{spec}.tla")
            elif name not in definitions[spec]:
                problems.append(f"{rule.name}: {spec} defines no {name}")
    cited = {ref.partition(".")[0] for rule in rules for ref in rule.refs}
    return problems + [f"no rule cites {spec}" for spec in sorted(definitions.keys() - cited)]


def check_trace_rules_name_spec_definitions() -> None:
    """Every trace-validation rule must cite actions or invariants the specs
    define.

    They are how a real run is held to the specs; a rule whose cited action was
    renamed or deleted would keep passing against a model that no longer says
    what it claims to refine. A spec no rule cites is one no run is held to.
    """
    definitions = {p.stem: tla_definitions(p.read_text(encoding="utf-8")) for p in tla_specs()}
    rules = (
        *trace_check.RULES,
        *trace_timeline.RULES,
        *trace_lease.RULES,
        *trace_cutover.RULES,
    )
    if problems := trace_rule_problems(rules, definitions):
        raise AssertionError("trace rules and specs disagree — " + " | ".join(problems))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

app = typer.Typer(
    add_completion=False,
    help="Lint the pgbattery CI test harness (matrix, SQL, Python scripts).",
)


@app.command()
def lint() -> None:
    """Run all lint checks and print a summary table."""
    check("ci_matrix.yaml is valid JSON", check_matrix_json)
    check("Python scripts parse cleanly", check_python_syntax)
    check("SQL file references match disk", check_sql_references)
    check("All step types are defined", check_step_types)
    check("Suite case refs exist", check_suite_case_refs)
    check("SQL files are non-empty UTF-8", check_sql_files_valid)
    check("No duplicate case IDs", check_no_duplicate_case_ids)
    check("contracts.yaml registry is valid", check_contracts_doc)
    check("Cases reference real contract IDs", check_case_contract_refs)
    check("Fault injection confined to tracked modules", check_fault_injection_confined)
    check("FATAL contracts declare an inversion", check_fatal_contracts_have_inversions)
    check("Matrix cluster matches docker-compose", check_matrix_cluster_matches_compose)
    check("Compose services pin a build target", check_build_targets_are_explicit)
    check("Transfers can wait out a demote", check_transfers_can_wait_out_a_demote)
    check("Waits do not ask membership to shrink", check_waits_do_not_ask_membership_to_shrink)
    check("Log markers the harness greps for exist", check_log_markers_still_exist)
    check("Elle matrix driver names resolve", check_elle_driver_names_resolve)
    check("Harness subcommands the matrix calls exist", check_harness_subcommands_exist)
    check("CI runs every case, or says why not", check_ci_runs_every_case)
    check("Workflow matrix is derived from the suite", check_workflow_matrix_is_derived)
    check("Case cross-references name real files", check_case_cross_references_resolve)
    check("preflight.sh mirrors the CI gates", check_preflight_mirrors_ci)
    check("Red scheduled runs open an issue", check_scheduled_workflows_are_watched)
    check("Harness derives cluster ports", check_harness_derives_cluster_ports)
    check("Python Finals state their type", check_finals_state_their_type)
    check("Derived Rust constants resolve", check_derived_rust_constants_resolve)
    check("Holds and waits name a system timer", check_holds_and_waits_name_a_timer)
    check("Docs name real files", check_prose_file_references_resolve)
    check("Doc reference exemptions still apply", check_prose_exemptions_are_still_needed)
    check("State machine doc names real types", check_state_machine_names_resolve)
    check("State machine doc describes whole enums", check_state_machine_describes_whole_enums)
    check(
        "State machine foreign names still apply",
        check_state_machine_foreign_names_are_still_needed,
    )
    check(
        "ClusterState has no leader projections",
        check_no_cluster_state_leader_projection,
    )
    check("TLA specs name real code", check_spec_code_references_resolve)
    check(
        "TLA models state the shipped timings",
        check_lease_fencing_model_matches_the_shipped_timings,
    )
    check("Trace rules cite real spec definitions", check_trace_rules_name_spec_definitions)

    table = Table(title="Test Harness Lint", show_lines=False)
    table.add_column("Check")
    table.add_column("Status")
    table.add_column("Detail")

    failures = 0
    for name, passed, detail in results:
        status = "[green]PASS[/]" if passed else "[red]FAIL[/]"
        table.add_row(name, status, detail if not passed else "")
        if not passed:
            failures += 1

    console.print(table)
    console.print()

    if failures:
        console.print(f"[red bold]{failures} check(s) failed[/]")
        raise typer.Exit(code=1)
    else:
        console.print(f"[green bold]All {len(results)} checks passed[/]")
        raise typer.Exit(code=0)


if __name__ == "__main__":
    app()
