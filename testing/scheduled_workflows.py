"""Which workflows run on a schedule, and whether `red-nightly.yml` watches each one."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final

import yaml
from pydantic import BaseModel

WATCHER: Final[str] = "red-nightly.yml"

FILTER_CHARACTERS: Final[frozenset[str]] = frozenset("*?+[]!\\")
"""Characters the `workflows` filter reads as a pattern: `TLA+` does not match "TLA+"."""


class Workflow(BaseModel):
    """The parts of a workflow file that say what starts it."""

    name: str = ""
    on: Any


class WorkflowRunTrigger(BaseModel):
    """`on.workflow_run`."""

    workflows: list[str]


def parse(source: str) -> Workflow:
    # BaseLoader, because YAML 1.1 reads the key `on` as the boolean true.
    return Workflow.model_validate(yaml.load(source, Loader=yaml.BaseLoader))


def coverage_problems(sources: Mapping[str, str]) -> list[str]:
    """Every way a red scheduled run could go unreported, from workflow text by file name."""
    if WATCHER not in sources:
        return [f"{WATCHER} is missing, so no scheduled workflow is watched"]
    trigger = parse(sources[WATCHER]).on["workflow_run"]
    watched = WorkflowRunTrigger.model_validate(trigger).workflows
    workflows = {file: parse(source) for file, source in sources.items()}
    scheduled = {file: flow.name for file, flow in workflows.items() if "schedule" in flow.on}

    problems = [
        f"{file} runs on a schedule but {WATCHER} does not list {name!r}"
        for file, name in scheduled.items()
        if name not in watched
    ]
    problems += [
        f"{file} is named {name!r}, which the workflows filter reads as a pattern"
        for file, name in scheduled.items()
        if FILTER_CHARACTERS & set(name)
    ]
    problems += [
        f"{WATCHER} lists {name!r}, which names no scheduled workflow"
        for name in watched
        if name not in scheduled.values()
    ]
    return problems
