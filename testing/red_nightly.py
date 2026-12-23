#!/usr/bin/env -S uv run --project testing python
"""Keep one open issue for each workflow whose newest scheduled run is not green.

`red-nightly.yml` starts this when a scheduled run completes. The verdict comes
from the workflow's newest completed scheduled run, whichever run started it, so
re-running an old failure cannot reopen or close anything.

Only `success` is green. A run that was cancelled, timed out or skipped gave no
verdict, and a nightly that stopped giving verdicts has to show as well.

Exit codes:
    0: The issue now matches the newest scheduled run.
    1: It could not be read or written, or the run is not a completed scheduled one.
"""

from __future__ import annotations

import re
import textwrap
from collections.abc import Iterator
from itertools import takewhile
from typing import Annotated, Any, Final

import httpx
import typer
from pydantic import BaseModel, TypeAdapter
from rich.console import Console

LABEL: Final[str] = "red-nightly"
RUNS_READ: Final[int] = 50
MAX_BODY: Final[int] = 60_000
"""Below the 65_536 characters GitHub accepts, so a long body is cut, not refused."""

LOG_DECORATION: Final[re.Pattern[str]] = re.compile(
    r"^\ufeff?\d{4}-\d\d-\d\dT[\d:.]+Z ?|\x1b\[[\d;]*m"
)
REPLAY: Final[re.Pattern[str]] = re.compile(
    r"(?:\bReplay:|^Reproduce with:)\s+(\S.*)$", re.MULTILINE
)
"""How the harnesses, and cargo-fuzz, announce the command that repeats a failure."""

STEP_FAILED: Final[re.Pattern[str]] = re.compile(
    r"^##\[error\](?:Process completed with exit code|The operation was canceled)", re.MULTILINE
)


class Run(BaseModel):
    """A workflow run, from `/actions/runs/{id}` or a workflow's list of runs."""

    id: int
    name: str | None
    path: str
    workflow_id: int
    run_number: int
    event: str
    status: str | None
    conclusion: str | None
    html_url: str
    created_at: str

    @property
    def link(self) -> str:
        return f"[#{self.run_number}]({self.html_url}), {self.created_at}"


class RunPage(BaseModel):
    workflow_runs: list[Run]


class Outcome(BaseModel):
    """What a job and a step have in common."""

    name: str
    conclusion: str | None

    @property
    def bad(self) -> bool:
        return self.conclusion not in ("success", "skipped")


class Job(Outcome):
    id: int
    html_url: str
    steps: list[Outcome] = []


class JobPage(BaseModel):
    jobs: list[Job]


class Label(BaseModel):
    name: str


class Issue(BaseModel):
    number: int
    state: str
    body: str | None
    labels: list[Label]
    pull_request: dict[str, Any] | None = None


class GitHub:
    """The few REST calls this needs, for one repository."""

    def __init__(self, client: httpx.Client, repo: str) -> None:
        self.client = client
        self.repo = f"/repos/{repo}"

    def _send(self, method: str, path: str, **json: Any) -> httpx.Response:
        return self.client.request(method, f"{self.repo}{path}", json=json).raise_for_status()

    def _pages(self, path: str, **params: str | int) -> Iterator[bytes]:
        response = self.client.get(f"{self.repo}{path}", params={"per_page": 100, **params})
        yield response.raise_for_status().content
        while "next" in response.links:
            response = self.client.get(response.links["next"]["url"])
            yield response.raise_for_status().content

    def run(self, run_id: int) -> Run:
        response = self.client.get(f"{self.repo}/actions/runs/{run_id}")
        return Run.model_validate_json(response.raise_for_status().content)

    def scheduled_runs(self, workflow_id: int) -> list[Run]:
        path = f"/actions/workflows/{workflow_id}/runs"
        page = next(self._pages(path, event="schedule", per_page=RUNS_READ))
        return RunPage.model_validate_json(page).workflow_runs

    def failed_jobs(self, run_id: int) -> list[Job]:
        pages = self._pages(f"/actions/runs/{run_id}/jobs")
        return [job for page in pages for job in JobPage.model_validate_json(page).jobs if job.bad]

    def log(self, job_id: int) -> str:
        """A job's log, or nothing: a lost log must not cost the issue."""
        try:
            response = self.client.get(f"{self.repo}/actions/jobs/{job_id}/logs")
            return response.raise_for_status().text
        except httpx.HTTPError:
            return ""

    def open_issues(self, marker: str) -> list[Issue]:
        pages = self._pages("/issues", labels=LABEL, state="open", direction="asc")
        issues = [i for page in pages for i in TypeAdapter(list[Issue]).validate_json(page)]
        return [
            issue
            for issue in issues
            if issue.pull_request is None and (issue.body or "").startswith(marker)
        ]

    def open_issue(self, title: str, body: str) -> Issue:
        label = {"name": LABEL, "color": "b60205", "description": "A scheduled run is not green"}
        created = self.client.post(f"{self.repo}/labels", json=label)
        if created.status_code != httpx.codes.UNPROCESSABLE_ENTITY:  # it already exists
            created.raise_for_status()
        response = self._send("POST", "/issues", title=title, body=body, labels=[LABEL])
        issue = Issue.model_validate_json(response.content)
        if LABEL not in {label.name for label in issue.labels}:
            raise RuntimeError(f"#{issue.number} has no {LABEL} label, so no later run can find it")
        return issue

    def rewrite(self, issue: Issue, body: str) -> None:
        self._send("PATCH", f"/issues/{issue.number}", body=body)

    def close(self, issue: Issue, comment: str) -> None:
        path = f"/issues/{issue.number}"
        self._send("PATCH", path, state="closed", state_reason="completed")
        self._send("POST", f"{path}/comments", body=comment)


def plain(log: str) -> str:
    """A job log without the runner's timestamps and colours."""
    return "\n".join(LOG_DECORATION.sub("", line) for line in log.splitlines())


def replay_commands(log: str) -> list[str]:
    """The commands the job itself printed for repeating what failed."""
    return list(dict.fromkeys(REPLAY.findall(plain(log))))


def failed_step_command(log: str) -> str:
    """The script of the step that failed, as the runner echoed it before running it."""
    text = plain(log)
    failed = STEP_FAILED.search(text)
    if failed is None:
        return ""
    step = text[: failed.start()].rpartition("##[group]Run ")[2]
    echoed, is_script, _ = step.partition("\nshell: ")
    return echoed.partition("\n")[2] if is_script else ""


def code(text: str) -> str:
    """Names come from the API, so they are shown as code: no markup, no mentions."""
    return "`" + " ".join(text.replace("`", "'").split()) + "`"


def job_section(job: Job, log: str) -> str:
    steps = ", ".join(code(step.name) for step in job.steps if step.bad) or "none marked"
    if commands := "\n".join(replay_commands(log)):
        source = "Replay:"
    elif commands := failed_step_command(log):
        source = "The job printed no replay command. This is the whole step that failed:"
    else:
        source = "No command is known: the log is missing or does not show the step."
    # Indented, because nothing in a log can close an indented block.
    return (
        f"### {code(job.name)} ended {code(job.conclusion or 'without a conclusion')}\n\n"
        f"[Log]({job.html_url}). Failed step: {steps}.\n\n"
        f"{source}\n\n{textwrap.indent(commands, '    ')}\n"
    )


def issue_body(marker: str, runs: list[Run], jobs: list[tuple[Job, str]]) -> str:
    """The whole issue, from the workflow's scheduled runs, newest first."""
    newest = runs[0]
    reds = list(takewhile(lambda run: run.conclusion != "success", runs))
    at_least = "at least " if len(reds) == len(runs) else ""
    sections = "\n".join(job_section(job, log) for job, log in jobs)
    body = f"""{marker}
The newest scheduled run of {code(newest.path)} ended {code(newest.conclusion or "unknown")}.

- Newest scheduled run: {newest.link}
- Not green since: {reds[-1].link} ({at_least}{len(reds)} in a row)

This text is rewritten after every red scheduled run, so notes belong in comments.
The next green scheduled run closes the issue.

## Failing jobs

{sections or "No job is marked as failed. The run page says why it ended."}

Commands run from the repository root, or the directory the job changes to.
A crash file or history they need is in the run's artifacts.
"""
    return body[:MAX_BODY]


def reconcile(github: GitHub, run_id: int) -> str:
    """Bring the workflow's issue in line with its newest scheduled run."""
    started_by = github.run(run_id)
    if started_by.event != "schedule" or started_by.status != "completed":
        raise RuntimeError(
            f"run {run_id} is a {started_by.status} {started_by.event} run, "
            "not a completed scheduled one"
        )
    listed = github.scheduled_runs(started_by.workflow_id)
    # The list can lag behind the run that has just completed.
    completed = {run.id: run for run in listed if run.status == "completed"}
    completed[started_by.id] = started_by
    runs = sorted(completed.values(), key=lambda run: run.run_number, reverse=True)

    newest = runs[0]
    name = newest.name or newest.path
    marker = f"<!-- red-nightly workflow={newest.workflow_id} -->"
    issues = github.open_issues(marker)
    if newest.conclusion == "success":
        for issue in issues:
            github.close(issue, f"Green again: {newest.link}")
        return f"{name} is green; closed {[issue.number for issue in issues]}"

    jobs = [(job, github.log(job.id)) for job in github.failed_jobs(newest.id)]
    body = issue_body(marker, runs, jobs)
    if issues:
        github.rewrite(issues[0], body)
        return f"{name} is still red; rewrote #{issues[0].number}"
    issue = github.open_issue(f"Scheduled run is red: {name}", body)
    return f"{name} is red; opened #{issue.number}"


app = typer.Typer(add_completion=False, pretty_exceptions_show_locals=False)
console = Console()


@app.command()
def main(
    run_id: Annotated[int, typer.Option(help="A completed scheduled run.")],
    repo: Annotated[str, typer.Option(envvar="GITHUB_REPOSITORY")],
    token: Annotated[str, typer.Option(envvar="GITHUB_TOKEN")],
) -> None:
    """Open, rewrite or close the issue of the workflow RUN_ID belongs to."""
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    # A job log is served by redirect, from another host that must not see the
    # token; httpx drops the header when the host changes.
    with httpx.Client(
        base_url="https://api.github.com", headers=headers, timeout=30, follow_redirects=True
    ) as client:
        console.print(reconcile(GitHub(client, repo), run_id), markup=False)


if __name__ == "__main__":
    app()
