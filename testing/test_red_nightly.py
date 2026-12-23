#!/usr/bin/env -S uv run --project testing python
"""Unit tests for the issue that reports a red scheduled run.

`FakeGitHub` answers the REST calls with the shapes GitHub documents and keeps
the issues it is told to write. The logs are lines from recorded job logs.

Run with:
    uv run --project testing python testing/test_red_nightly.py
"""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from typing import Any, Final

import httpx
from rich.console import Console

import red_nightly as rn
import test_ci_runner_units as runner_units

TESTING: Final[Path] = Path(__file__).resolve().parent
ELLE: Final[int] = 11
TLA: Final[int] = 22
NAMES: Final[dict[int, tuple[str, str]]] = {
    ELLE: ("Elle Consistency Check", ".github/workflows/elle.yml"),
    TLA: ("TLA specs", ".github/workflows/tla.yml"),
}

ELLE_LOG: Final[str] = (
    "\ufeff2026-11-29T11:46:07.5444262Z ##[group]Run ./testing/run_elle_matrix.sh\n"
    "2026-11-29T11:46:07.5446814Z \x1b[36;1m./testing/run_elle_matrix.sh\x1b[0m\n"
    "2026-11-29T11:46:07.5466097Z shell: /usr/bin/bash -e {0}\n"
    "2026-11-29T11:46:07.5469653Z ##[endgroup]\n"
    "2026-11-29T11:47:51.2793139Z Seed: 1781715974  (replay with --seed 1781715974) | workers=6\n"
    "2026-11-29T11:49:31.2295487Z   [FAIL] asymmetric_partition - Elle found anomalies. "
    "Replay: ELLE_SEED=1781715974 ELLE_PROFILE=full testing/run_elle_matrix.sh "
    "asymmetric_partition\n"
    "2026-11-29T11:53:05.5001414Z Replay a row with `ELLE_SEED=<seed> run_elle_matrix.sh`.\n"
    "2026-11-29T11:53:05.5279706Z ##[error]Process completed with exit code 1.\n"
    "2026-11-29T11:53:07.7914663Z ##[group]Run docker compose down -v || true\n"
    "2026-11-29T11:53:07.7914664Z \x1b[36;1mdocker compose down -v || true\x1b[0m\n"
    "2026-11-29T11:53:07.7914665Z shell: /usr/bin/bash -e {0}\n"
)
ELLE_REPLAY: Final[str] = (
    "ELLE_SEED=1781715974 ELLE_PROFILE=full testing/run_elle_matrix.sh asymmetric_partition"
)
DURABILITY_LOG: Final[str] = (
    "2026-12-16T01:01:05.7338319Z ##[group]Run docker compose up -d\n"
    "2026-12-16T01:01:05.7338320Z \x1b[36;1mdocker compose up -d\x1b[0m\n"
    "2026-12-16T01:01:05.7338321Z shell: /usr/bin/bash -e {0}\n"
    "2026-12-16T01:01:07.2302576Z ##[group]Run uv run python testing/durability_crash.py \\\n"
    "2026-12-16T01:01:07.2303116Z \x1b[36;1muv run python testing/durability_crash.py \\\x1b[0m\n"
    "2026-12-16T01:01:07.2303464Z \x1b[36;1m  --mode cluster-crash\x1b[0m\n"
    "2026-12-16T01:01:07.2332055Z shell: /usr/bin/bash -e {0}\n"
    "2026-12-16T01:02:24.4173720Z ##[error]Process completed with exit code 1.\n"
    "2026-12-16T01:02:24.4218611Z ##[group]Run mkdir -p artifacts\n"
)
FUZZ_LOG: Final[str] = (
    "2026-12-20T04:20:00.0000000Z Reproduce with:\n"
    "2026-12-20T04:20:00.0000001Z \n"
    "2026-12-20T04:20:00.0000002Z \tcargo fuzz run raft_rpc_frame "
    "artifacts/raft_rpc_frame/crash-c1\n"
    "2026-12-20T04:20:00.0000003Z \n"
    "2026-12-20T04:20:00.0000004Z Minimize test case with:\n"
)


class FakeGitHub:
    """One repository's runs, jobs, logs and issues, behind the REST routes."""

    def __init__(self) -> None:
        self.runs: list[dict[str, Any]] = []
        self.unlisted: set[int] = set()
        self.jobs: dict[int, list[dict[str, Any]]] = {}
        self.logs: dict[int, str] = {}
        self.issues: list[dict[str, Any]] = []
        self.comments: Counter[int] = Counter()
        self.writes: list[str] = []
        self.jobs_per_page = 100
        self.drops_labels = False

    def add_run(self, workflow: int, conclusion: str, event: str = "schedule") -> int:
        run_id = 1_000 + len(self.runs)
        name, path = NAMES[workflow]
        self.runs.append(
            {
                "id": run_id,
                "name": name,
                "path": path,
                "display_title": name,
                "workflow_id": workflow,
                "run_number": len(self.runs) + 1,
                "run_attempt": 1,
                "event": event,
                "status": "completed",
                "conclusion": conclusion,
                "html_url": f"https://github.com/o/r/actions/runs/{run_id}",
                "head_sha": "15c3fc0",
                "created_at": f"2026-12-{len(self.runs) + 1:02}T03:00:00Z",
            }
        )
        return run_id

    def add_job(self, run_id: int, name: str, conclusion: str, step: str, log: str) -> None:
        job_id = 9_000 + len(self.logs)
        self.logs[job_id] = log
        steps = [
            {"name": "Set up job", "status": "completed", "conclusion": "success", "number": 1},
            {"name": step, "status": "completed", "conclusion": conclusion, "number": 2},
        ]
        self.jobs.setdefault(run_id, []).append(
            {
                "id": job_id,
                "run_id": run_id,
                "name": name,
                "status": "completed",
                "conclusion": conclusion,
                "html_url": f"https://github.com/o/r/actions/runs/{run_id}/job/{job_id}",
                "steps": steps,
            }
        )

    def judge(self, run_id: int) -> str:
        transport = httpx.MockTransport(self.answer)
        with httpx.Client(transport=transport, base_url="https://api.github.com") as client:
            return rn.reconcile(rn.GitHub(client, "o/r"), run_id)

    def nightly(self, workflow: int, conclusion: str) -> str:
        """A scheduled run completes and the watcher judges it."""
        run_id = self.add_run(workflow, conclusion)
        if conclusion != "success":
            self.add_job(run_id, "Elle x Attacks (shard 3)", conclusion, "Run matrix", ELLE_LOG)
        return self.judge(run_id)

    @property
    def open(self) -> list[dict[str, Any]]:
        return [issue for issue in self.issues if issue["state"] == "open"]

    def answer(self, request: httpx.Request) -> httpx.Response:
        parts = request.url.path.removeprefix("/repos/o/r/").split("/")
        if request.method != "GET":
            self.writes.append(f"{request.method} {'/'.join(parts)}")
        body = json.loads(request.content) if request.content else {}
        match request.method, *parts:
            case "GET", "actions", "runs", run_id:
                return httpx.Response(200, json=self.runs[int(run_id) - 1_000])
            case "GET", "actions", "workflows", workflow, "runs":
                return self.list_runs(int(workflow), request.url.params["event"])
            case "GET", "actions", "runs", run_id, "jobs":
                return self.page_of_jobs(int(run_id), request)
            case "GET", "actions", "jobs", job_id, "logs":
                log = self.logs[int(job_id)]
                return httpx.Response(200, text=log) if log else httpx.Response(404)
            case "GET", "issues":
                label = request.url.params["labels"]
                listed = [i for i in self.open if label in {n["name"] for n in i["labels"]}]
                return httpx.Response(200, json=listed)
            case "POST", "labels":
                first = self.writes.count("POST labels") == 1
                return httpx.Response(201 if first else 422, json={})
            case "POST", "issues":
                labels = [] if self.drops_labels else [{"name": n} for n in body["labels"]]
                return httpx.Response(201, json=self.add_issue(body["title"], body["body"], labels))
            case "PATCH", "issues", number:
                self.issues[int(number) - 1].update(body)
                return httpx.Response(200, json=self.issues[int(number) - 1])
            case "POST", "issues", number, "comments":
                self.comments[int(number)] += 1
                return httpx.Response(201, json={})
        return httpx.Response(404)

    def add_issue(self, title: str, body: str, labels: list[dict[str, str]]) -> dict[str, Any]:
        number = len(self.issues) + 1
        issue = {"number": number, "state": "open", "title": title, "body": body, "labels": labels}
        self.issues.append(issue)
        return issue

    def list_runs(self, workflow: int, event: str) -> httpx.Response:
        listed = [
            run
            for run in reversed(self.runs)
            if run["workflow_id"] == workflow
            and run["event"] == event
            and run["id"] not in self.unlisted
        ]
        return httpx.Response(200, json={"total_count": len(listed), "workflow_runs": listed})

    def page_of_jobs(self, run_id: int, request: httpx.Request) -> httpx.Response:
        jobs = self.jobs.get(run_id, [])
        page = int(request.url.params.get("page", "1"))
        end = page * self.jobs_per_page
        more = request.url.copy_merge_params({"page": page + 1})
        headers = {"Link": f'<{more}>; rel="next"'} if end < len(jobs) else {}
        found = jobs[end - self.jobs_per_page : end]
        return httpx.Response(200, json={"total_count": len(jobs), "jobs": found}, headers=headers)


class IssueLifecycleTest(unittest.TestCase):
    def setUp(self) -> None:
        self.github = FakeGitHub()

    def test_a_red_run_opens_an_issue_naming_workflow_job_and_replay(self) -> None:
        self.github.nightly(ELLE, "failure")
        (issue,) = self.github.open
        self.assertEqual(issue["title"], "Scheduled run is red: Elle Consistency Check")
        self.assertEqual(issue["labels"], [{"name": rn.LABEL}])
        self.assertIn(".github/workflows/elle.yml", issue["body"])
        self.assertIn("### `Elle x Attacks (shard 3)` ended `failure`", issue["body"])
        self.assertIn("Failed step: `Run matrix`", issue["body"])
        self.assertIn(f"Replay:\n\n    {ELLE_REPLAY}\n", issue["body"])

    def test_a_second_red_run_rewrites_the_same_issue_without_commenting(self) -> None:
        self.github.nightly(ELLE, "failure")
        self.github.nightly(ELLE, "failure")
        (issue,) = self.github.issues
        self.assertIn("Newest scheduled run: [#2]", issue["body"])
        self.assertIn("Not green since: [#1]", issue["body"])
        self.assertIn("2 in a row", issue["body"])
        self.assertEqual(self.github.comments.total(), 0)

    def test_the_next_green_run_closes_it(self) -> None:
        self.github.nightly(ELLE, "failure")
        self.github.nightly(ELLE, "success")
        (issue,) = self.github.issues
        self.assertEqual((issue["state"], issue["state_reason"]), ("closed", "completed"))
        self.assertEqual(self.github.comments, Counter({1: 1}))

    def test_a_green_run_with_nothing_open_writes_nothing(self) -> None:
        self.github.nightly(ELLE, "success")
        self.assertEqual(self.github.writes, [])

    def test_a_red_run_after_a_close_opens_a_new_issue(self) -> None:
        for conclusion in ("failure", "success", "failure"):
            self.github.nightly(ELLE, conclusion)
        self.assertEqual([issue["state"] for issue in self.github.issues], ["closed", "open"])
        self.assertIn("(1 in a row)", self.github.open[0]["body"])

    def test_every_conclusion_but_success_is_red(self) -> None:
        for conclusion in ("cancelled", "timed_out", "skipped", "startup_failure"):
            with self.subTest(conclusion):
                github = FakeGitHub()
                github.nightly(ELLE, conclusion)
                self.assertIn(f"ended `{conclusion}`", github.open[0]["body"])
                github.nightly(ELLE, "success")
                self.assertEqual(github.open, [])

    def test_two_red_workflows_keep_separate_issues(self) -> None:
        self.github.nightly(ELLE, "failure")
        self.github.nightly(TLA, "failure")
        self.assertEqual(len(self.github.open), 2)
        self.github.nightly(ELLE, "success")
        (issue,) = self.github.open
        self.assertEqual(issue["title"], "Scheduled run is red: TLA specs")


class NewestRunDecidesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.github = FakeGitHub()

    def test_a_rerun_of_an_old_failure_does_not_reopen(self) -> None:
        old = self.github.add_run(ELLE, "failure")
        self.github.nightly(ELLE, "success")
        self.github.judge(old)
        self.assertEqual(self.github.issues, [])

    def test_a_rerun_that_turns_an_old_run_green_does_not_close(self) -> None:
        old = self.github.add_run(ELLE, "success")
        self.github.nightly(ELLE, "failure")
        self.github.judge(old)
        self.assertEqual(len(self.github.open), 1)

    def test_a_run_the_list_does_not_show_yet_still_counts(self) -> None:
        self.github.nightly(ELLE, "success")
        self.github.unlisted = {1_001}
        self.github.nightly(ELLE, "failure")
        self.assertEqual(len(self.github.open), 1)

    def test_a_push_run_neither_counts_nor_can_be_judged(self) -> None:
        self.github.nightly(ELLE, "failure")
        push = self.github.add_run(ELLE, "success", event="push")
        before = list(self.github.writes)
        with self.assertRaisesRegex(RuntimeError, "not a completed scheduled one"):
            self.github.judge(push)
        self.assertEqual(self.github.writes, before)
        self.github.judge(1_000)
        self.assertEqual(len(self.github.open), 1)


class FindingTheIssueTest(unittest.TestCase):
    MARKER: Final[str] = f"<!-- red-nightly workflow={ELLE} -->"

    def setUp(self) -> None:
        self.github = FakeGitHub()

    def test_a_lookalike_is_left_alone(self) -> None:
        label = [{"name": rn.LABEL}]
        self.github.add_issue("Scheduled run is red: Elle Consistency Check", "by hand", label)
        self.github.add_issue("quotes the marker", f"see {self.MARKER}", label)
        self.github.add_issue("unlabelled", self.MARKER, [])
        self.github.add_issue("a pull request", self.MARKER, label)["pull_request"] = {"url": "x"}
        self.github.nightly(ELLE, "success")
        self.assertEqual(len(self.github.open), 4)
        self.github.nightly(ELLE, "failure")
        self.assertEqual(len(self.github.open), 5)

    def test_a_dropped_label_is_an_error(self) -> None:
        self.github.drops_labels = True
        with self.assertRaisesRegex(RuntimeError, "no red-nightly label"):
            self.github.nightly(ELLE, "failure")


class IssueTextTest(unittest.TestCase):
    def setUp(self) -> None:
        self.github = FakeGitHub()

    def body_for(self, *jobs: tuple[str, str]) -> str:
        run_id = self.github.add_run(ELLE, "failure")
        for name, log in jobs:
            self.github.add_job(run_id, name, "failure", "Run", log)
        self.github.judge(run_id)
        return str(self.github.open[0]["body"])

    def test_a_job_without_a_replay_line_shows_its_step_and_says_so(self) -> None:
        body = self.body_for(("Dirty crash", DURABILITY_LOG))
        self.assertIn("printed no replay command. This is the whole step that failed", body)
        self.assertIn(
            "    uv run python testing/durability_crash.py \\\n      --mode cluster-crash\n", body
        )
        self.assertNotIn("docker compose up", body)

    def test_a_missing_log_still_opens_the_issue(self) -> None:
        self.assertIn("No command is known", self.body_for(("Gone", "")))

    def test_a_run_that_never_started_a_job_still_opens_the_issue(self) -> None:
        self.assertIn("No job is marked as failed", self.body_for())

    def test_jobs_beyond_the_first_page_are_named(self) -> None:
        self.github.jobs_per_page = 1
        body = self.body_for(("First", ELLE_LOG), ("Second", ELLE_LOG))
        self.assertIn("`First`", body)
        self.assertIn("`Second`", body)

    def test_text_from_a_job_cannot_leave_its_code_span_or_block(self) -> None:
        hostile = "2026-12-01T00:00:00.0Z Replay: ``` @someone <!-- red-nightly workflow=22 -->\n"
        body = self.body_for(("a`b\n# @someone", hostile))
        self.assertIn("### `a'b # @someone` ended", body)
        self.assertIn("\n    ``` @someone <!--", body)

    def test_a_body_too_long_for_github_is_cut_and_still_found(self) -> None:
        body = self.body_for(("Long", "Replay: " + "x" * 100_000))
        self.assertEqual(len(body), rn.MAX_BODY)
        self.github.nightly(ELLE, "success")
        self.assertEqual(self.github.open, [])


class ReplayLineTest(unittest.TestCase):
    """What the harnesses print is what `replay_commands` reads."""

    def test_recorded_logs(self) -> None:
        self.assertEqual(rn.replay_commands(ELLE_LOG), [ELLE_REPLAY])
        self.assertEqual(rn.replay_commands(DURABILITY_LOG), [])
        crash = "cargo fuzz run raft_rpc_frame artifacts/raft_rpc_frame/crash-c1"
        self.assertEqual(rn.replay_commands(FUZZ_LOG), [crash])

    def test_a_failed_case_prints_its_replay_unwrapped(self) -> None:
        case = "dual-writability-network-partition"
        with tempfile.TemporaryDirectory() as directory:
            runner = runner_units.StubRunner(Path(directory))
            runner.suite_name = "ha-controlplane-nightly"
            runner.fail_steps = {("action", 0)}
            output = io.StringIO()
            runner.console = Console(file=output, width=80)
            self.assertFalse(runner._run_case(case))
        expected = f"./testing/ci_runner.py --suite ha-controlplane-nightly --case {case}"
        self.assertEqual(rn.replay_commands(output.getvalue()), [expected])

    def test_the_seeded_harnesses_print_the_line(self) -> None:
        for script, line in (
            ("run_elle_matrix.sh", "Replay: $replay"),
            ("correctness_lite.py", 'Replay: {replay}", soft_wrap=True'),
        ):
            with self.subTest(script):
                self.assertIn(line, (TESTING / script).read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
