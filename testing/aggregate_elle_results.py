#!/usr/bin/env -S uv run --project testing python
"""Aggregate per-attack Elle results into a single Markdown summary table.

Reads testing/artifacts/elle-*/ (matrix_meta.json, results.json,
elle_result.json, history.elle.json) and writes
testing/artifacts/elle-summary.md with one row per attack.

This is also the evidence gate: a green summary has to mean "the cluster was
tortured and Elle could not falsify it", never "nothing ran". A row is an
infrastructure ERROR — not a PASS — when

  - artifacts are missing, or an expected attack has no directory at all;
  - the history is empty or too thin (see MIN_OK_TXNS);
  - the faults the run planned never landed;
  - the run used a different density profile than the caller expected.

Elle's `:unknown` verdict is a failure, not a pass: an indeterminate history
tells us nothing about strict serializability.

Environment:
  ELLE_EXPECT_ATTACKS  Space-separated attacks that MUST have artifacts.
                       Absent ones become ERROR rows instead of vanishing.
  ELLE_EXPECT_PROFILE  Density profile every attack must have run with.

Exit codes:
  0 - every attack passed on usable evidence
  1 - at least one attack found an anomaly
  2 - at least one attack had an infrastructure failure
"""

from __future__ import annotations

import json
import os
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final

from pydantic import BaseModel, ConfigDict, RootModel

import artifact_models as am

ARTIFACT_ROOT = Path("testing/artifacts")
SUMMARY_OUT = ARTIFACT_ROOT / "elle-summary.md"

MIN_OK_TXNS: Final[int] = 80
"""Committed-transaction floor, whatever `--clean-ops` a run asked for.

Elle can only find a cycle among transactions that actually committed, so the
meaningful floor is on `:ok` records, not on the raw record count — a run where
every worker is wedged against a dead gateway emits tens of thousands of
`:invoke`/`:info` pairs per second and would sail past any total-ops check.
"""

THIN_OK_FRACTION: Final[float] = 0.25
"""Below this share of completed transactions the history is mostly
indeterminate: reported loudly as a note, since Elle's verdict on such a
history is close to vacuous."""

_TYPE_LINE_PREFIX: Final[str] = '"type": "'


class _JepsenRecordType(BaseModel):
    """One history record, read only for the field the count needs."""

    model_config = ConfigDict(extra="ignore")

    type: str = ""


class _RecordTypes(RootModel[list[_JepsenRecordType]]):
    """A whole history, when the line scan found nothing to count."""


def _format_anomalies(summary: dict[str, int]) -> str:
    if not summary:
        return "-"
    return ", ".join(f"{name}x{count}" for name, count in sorted(summary.items()))


def _verdict_label(valid: bool | None) -> str:
    if valid is True:
        return "PASS"
    if valid is False:
        return "FAIL"
    return "UNKNOWN"


def _fixed_width_table(headers: list[str], rows: list[list[str]]) -> list[str]:
    """Pipe-table with each cell padded to its column's max width.

    Markdown renderers ignore the padding, but raw text views (terminal,
    less, `cat`) get aligned columns.
    """
    widths = [
        max(len(headers[i]), *(len(r[i]) for r in rows)) if rows else len(headers[i])
        for i in range(len(headers))
    ]

    def fmt_row(cells: list[str]) -> str:
        return "| " + " | ".join(c.ljust(widths[i]) for i, c in enumerate(cells)) + " |"

    lines = [fmt_row(headers)]
    lines.append("|" + "|".join("-" * (w + 2) for w in widths) + "|")
    for r in rows:
        lines.append(fmt_row(r))
    return lines


def _count_record_types(path: Path) -> dict[str, int]:
    """Count Jepsen record types in an Elle history without loading it.

    `elle_adapter.run_check` writes the history with `json.dumps(indent=0)`,
    which puts every key on its own line, so an exact count is a line scan —
    histories run to hundreds of MB once the workload is dense. Falls back to a
    full parse if the scan finds no type keys, so a formatting change surfaces
    as slow rather than as a false "empty history".
    """
    counts: Counter[str] = Counter()
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if stripped.startswith(_TYPE_LINE_PREFIX):
                counts[stripped[len(_TYPE_LINE_PREFIX) :].rstrip(",").rstrip('"')] += 1
    if not counts:
        for rec in _RecordTypes.model_validate(json.loads(path.read_text(encoding="utf-8"))).root:
            counts[rec.type] += 1
    out = {k: v for k, v in counts.items()}
    out["total"] = sum(counts.values())
    return out


def _history_stats(d: Path) -> am.HistoryStats | None:
    """Record-type counts for one attack dir, computed once and cached.

    The history itself is only uploaded from CI on failure, so the cached
    counts are what a downstream verdict job re-aggregates from.
    """
    history = d / "history.elle.json"
    cache = d / "history_stats.json"
    if history.exists():
        stats = _count_record_types(history)
        cache.write_text(json.dumps(stats, indent=2), encoding="utf-8")
        return am.HistoryStats.model_validate(stats)
    return am.load(am.HistoryStats, cache)


@dataclass
class AttackRow:
    """One matrix cell: what Elle said, plus whether we believe the evidence."""

    attack: str
    seed: str = "-"
    ops: str = "-"
    ok: str = "-"
    faults: str = "-"
    valid: str = "ERROR"
    anomalies: str = "-"
    elle_ms: str = "-"
    errors: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


def _check_faults(
    results: am.RunResults | None, meta: am.MatrixMeta | None, row: AttackRow
) -> None:
    """Assert the run fired the faults it was asked for. One that did not land
    ends the harness before it writes any result."""
    if results is None or meta is None:
        return
    row.faults = f"{results.waves}/{meta.waves}"
    if results.waves != meta.waves or results.waves < 1:
        row.errors.append(f"{results.waves} of {meta.waves} faults were fired")


def _check_history_volume(d: Path, row: AttackRow) -> None:
    """Assert the history is big enough to have been able to falsify anything."""
    stats = _history_stats(d)
    if stats is None:
        row.errors.append("missing history.elle.json and history_stats.json")
        return

    total = stats.total
    ok = stats.ok
    row.ops = str(total)
    row.ok = str(ok)

    if total == 0:
        row.errors.append("history is empty — the workload recorded nothing")
        return
    if ok < MIN_OK_TXNS:
        row.errors.append(
            f"only {ok} committed txns in the history, of {MIN_OK_TXNS}. Too few "
            "for Elle to have been able to falsify anything"
        )
        return
    if ok < total * THIN_OK_FRACTION:
        row.notes.append(
            f"{ok} of {total} records committed ({100.0 * ok / total:.1f}%) — the history is "
            "mostly indeterminate ops, so Elle's verdict rests on a thin slice of it"
        )


def _row_for(attack: str, d: Path | None, expect_profile: str) -> AttackRow:
    row = AttackRow(attack=attack)
    if d is None:
        row.errors.append("no artifact dir — the attack never ran")
        row.anomalies = "attack did not run"
        return row

    meta = am.load(am.MatrixMeta, d / "matrix_meta.json")
    results = am.load(am.RunResults, d / "results.json")
    elle = am.load(am.ElleArtifact, d / "elle_result.json")

    seed = (meta.seed if meta is not None else None) or (
        results.seed if results is not None else None
    )
    if seed is None:
        row.errors.append("no seed recorded in matrix_meta.json or results.json — not replayable")
    else:
        row.seed = str(seed)

    if meta is None:
        row.errors.append("missing matrix_meta.json — dir was not produced by run_elle_matrix.sh")
    elif expect_profile and meta.profile != expect_profile:
        row.errors.append(f"ran with profile {meta.profile!r}, expected {expect_profile!r}")

    if results is None:
        row.errors.append("missing results.json — the harness never finished")

    _check_faults(results, meta, row)
    _check_history_volume(d, row)

    if elle is None:
        row.errors.append("missing elle_result.json — Elle never produced a verdict")
        row.anomalies = "missing elle_result.json"
        return row

    verdict = _verdict_label(elle.valid)
    row.anomalies = _format_anomalies(elle.anomaly_summary)
    row.elle_ms = f"{elle.elapsed_ms:.0f}"
    # Elle's own op count is a cross-check on the history we counted, not a
    # substitute for it: it reports what the checker parsed.
    if elle.op_count is not None and row.ops not in ("-", str(elle.op_count)):
        row.notes.append(f"Elle parsed {elle.op_count} records, history holds {row.ops}")
    # The evidence gate outranks the verdict: a PASS on an unusable history is
    # exactly the "green means nothing was tested" failure this file exists to
    # prevent.
    row.valid = "ERROR" if row.errors else verdict
    return row


def _density_line(metas: list[am.MatrixMeta]) -> str:
    shapes = {
        (
            m.profile,
            f"{m.workers:g}",
            str(m.keys),
            str(m.clean_ops),
            str(m.waves),
        )
        for m in metas
    }
    if len(shapes) != 1:
        return f"Density: mixed across {len(shapes)} configurations — see each matrix_meta.json."
    profile, workers, keys, clean_ops, waves = shapes.pop()
    return (
        f"Profile `{profile}` — {workers} workers, {keys} keys, {clean_ops} commits in each "
        f"clean stretch, {waves} fault(s) per run."
    )


def main() -> int:
    expect_attacks = os.environ.get("ELLE_EXPECT_ATTACKS", "").split()
    expect_profile = os.environ.get("ELLE_EXPECT_PROFILE", "").strip()

    dirs = {
        p.name.removeprefix("elle-"): p for p in sorted(ARTIFACT_ROOT.glob("elle-*")) if p.is_dir()
    }
    if not dirs and not expect_attacks:
        print(f"No elle-* artifact dirs under {ARTIFACT_ROOT}", file=sys.stderr)
        return 2

    # Expected order first (that is the matrix order), then anything else found.
    attacks = list(dict.fromkeys([*expect_attacks, *sorted(dirs)]))
    rows = [_row_for(a, dirs.get(a), expect_profile) for a in attacks]
    metas = [
        m
        for m in (am.load(am.MatrixMeta, d / "matrix_meta.json") for d in dirs.values())
        if m is not None
    ]

    headers = ["Attack", "Seed", "Ops", "Ok txns", "Faults", "Valid", "Anomalies", "Elle ms"]
    table_rows = [
        [r.attack, r.seed, r.ops, r.ok, r.faults, r.valid, r.anomalies, r.elle_ms] for r in rows
    ]

    lines = [
        "# Elle x Attack Matrix",
        "",
        "Per-attack consistency check results from `testing/run_elle_matrix.sh`.",
        "Strict-serializable model via Elle v0.2.2.",
        "",
        _density_line(metas),
        "Replay a row with "
        "`ELLE_SEED=<seed> ELLE_PROFILE=<profile> testing/run_elle_matrix.sh <attack>`.",
        "",
    ]
    lines.extend(_fixed_width_table(headers, table_rows))
    lines.append("")

    errors = [(r.attack, e) for r in rows for e in r.errors]
    if errors:
        lines.append("## Infrastructure errors")
        lines.append("")
        lines.extend(f"- **{attack}**: {err}" for attack, err in errors)
        lines.append("")

    notes = [(r.attack, n) for r in rows for n in r.notes]
    if notes:
        lines.append("## Notes")
        lines.append("")
        lines.extend(f"- **{attack}**: {note}" for attack, note in notes)
        lines.append("")

    lines.append(
        "Legend: PASS = strict-serializable; FAIL = Elle found anomaly cycles; "
        "UNKNOWN = Elle returned indeterminate; ERROR = infrastructure failure "
        "(missing artifacts, unusable history, or faults that never landed)."
    )
    lines.append("")

    SUMMARY_OUT.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY_OUT.write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines))
    print(f"\nWrote {SUMMARY_OUT}")

    if errors:
        return 2
    if any(r.valid != "PASS" for r in rows):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
