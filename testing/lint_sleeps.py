"""Finds the sleeps a test's outcome can depend on.

A pause between two looks at a state is fine: the state ends the loop, and the
clock only ends a hang. Any other sleep hopes that something will have happened
by then. Those whose length is itself the input go through `fault_timing.hold`,
or say so on their line: `# input: <what it is>`. A worker paces itself on the
event that stops it, `stop.wait(0.1)`, which is no sleep.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from itertools import pairwise
from typing import Final

MARKER: Final[re.Pattern[str]] = re.compile(r"# input: \S")
PG_SLEEP: Final[re.Pattern[str]] = re.compile(r"pg_sleep\(\s*'?[\d.]+")
SHELL_WORD: Final[re.Pattern[str]] = re.compile(r"[;&|(){}\n\"'`]|[^\s;&|(){}\"'`]+")
SHELL_BREAKS: Final[frozenset[str]] = frozenset(";&|(){}\n\"'`")
SHELL_PREFIXES: Final[frozenset[str]] = frozenset(
    {"do", "then", "else", "if", "while", "until", "!", "exec"}
)


def python_sleeps(source: str) -> list[str]:
    """Each `sleep` in `source`, or in the shell it runs, that no state ends."""
    lines = source.splitlines()
    finder = _Sleeps()
    finder.visit(ast.parse(source))
    return [f"line {at}: {what}" for at, what in finder.loose if not MARKER.search(lines[at - 1])]


class _Sleeps(ast.NodeVisitor):
    def __init__(self) -> None:
        self.waits = False
        self.loose: list[tuple[int, str]] = []

    def visit(self, node: ast.AST) -> None:
        outer = self.waits
        match node:
            case ast.While() | ast.For():
                self.waits = _is_wait(node)
            case ast.FunctionDef() | ast.Lambda():
                self.waits = False
            case ast.Call(func=ast.Attribute(attr="sleep") | ast.Name(id="sleep")):
                if not self.waits:
                    self.loose.append((node.lineno, ast.unparse(node)))
            case ast.Expr(value=ast.Constant()):
                return  # a docstring
            case ast.JoinedStr(values=values):
                text = "".join(str(v.value) if v.__class__ is ast.Constant else "x" for v in values)
                self._shell(node.lineno, text)
                return
            case ast.Constant(value=str() as text):
                self._shell(node.lineno, text)
            case _:
                pass
        self.generic_visit(node)
        self.waits = outer

    def _shell(self, at: int, text: str) -> None:
        self.loose += [(at, problem) for problem in shell_sleeps(text)]


def _is_wait(loop: ast.While | ast.For) -> bool:
    """Whether a state ends `loop`, and its length or a clock ends a hang."""
    inside = [node for statement in loop.body for node in _in_this_function(statement)]
    ends = any(node.__class__ in (ast.Return, ast.Break) for node in inside)
    match loop:
        case ast.For():
            return ends
        case ast.While(test=test):
            looks = [test, *(node.test for node in inside if node.__class__ is ast.If)]
            return any(map(_reads_clock, looks)) and (ends or _names_a_state(test))


def _in_this_function(node: ast.AST) -> Iterator[ast.AST]:
    if node.__class__ not in (ast.FunctionDef, ast.Lambda):
        yield node
        for child in ast.iter_child_nodes(node):
            yield from _in_this_function(child)


def _reads_clock(node: ast.AST) -> bool:
    return re.search(r"\btime\.(monotonic|time)\(\)", ast.unparse(node)) is not None


def _names_a_state(test: ast.expr) -> bool:
    """`while True` and `while time.monotonic() < deadline` do not."""
    match test:
        case ast.Constant():
            return False
        case ast.BoolOp(values=values):
            return any(map(_names_a_state, values))
        case _:
            return not _reads_clock(test)


def shell_sleeps(script: str) -> list[str]:
    """Sleeps outside a loop that a state ends, and any `pg_sleep` of a length.

    `while` and `until` name their state, and a command's own timeout ends a
    hang. A `for` has to leave early. A session that is only to be there is
    parked for `'infinity'`.
    """
    problems = [f"{m.group()}): park it for 'infinity'" for m in PG_SLEEP.finditer(script)]
    loops: list[set[str]] = []
    command = True
    for word, after in pairwise([*SHELL_WORD.findall(script), ""]):
        if word in SHELL_BREAKS:
            command = True
            continue
        if command and word in ("for", "while", "until"):
            loops.append({word})
        elif command and word == "done" and loops:
            loop = loops.pop()
            if {"for", "sleep"} <= loop and not loop & {"exit", "break"}:
                problems.append("a sleep in a 'for' that nothing leaves early")
            if loops and "exit" in loop:
                loops[-1].add("exit")
        elif command and loops:
            loops[-1].add(word)
        elif command and word == "sleep" and re.match(r"[\d.$]", after):
            problems.append("a sleep outside any loop")
        command = word in SHELL_PREFIXES
    return problems
