"""Try every order in which the SQL statements of several workers can run.

The code under test needs no changes: it receives a connection that stops before every
statement and before every commit. Each schedule starts from a fresh database state.
"""

from __future__ import annotations

import contextlib
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from interleave.harness import Worker


class SteppedConnection:
    """A connection that pauses before each statement and each commit."""

    def __init__(self, conn: Any, pause: Callable[[str], None]) -> None:
        self._conn = conn
        self._pause = pause

    def execute(self, query: str, params: Any = ()) -> Any:
        self._pause(" ".join(query.split()))
        return self._conn.execute(query, params) if params else self._conn.execute(query)

    @contextlib.contextmanager
    def transaction(self):
        with self._conn.transaction():
            yield
            self._pause("COMMIT")


@dataclass
class Failure:
    steps: list[tuple[str, str]]
    errors: dict[str, BaseException]

    def __str__(self) -> str:
        lines = [f"  {number:>2}. {name}: {sql}" for number, (name, sql) in enumerate(self.steps, 1)]
        lines += [f"  {name} raised {type(error).__name__}" for name, error in self.errors.items()]
        return "\n".join(lines)


@dataclass
class Report:
    schedules: int = 0
    failures: list[Failure] = field(default_factory=list)


def explore(
    connect: Callable[[], Any],
    setup: Callable[[Any], None],
    workers: dict[str, Callable[[Any], Any]],
    invariant: Callable[[Any, dict[str, Any]], bool],
    limit: int = 5000,
) -> Report:
    """Run every schedule and report those that raise or break ``invariant``."""
    report = Report()
    control = connect()
    pending: list[list[str]] = [[]]
    while pending:
        if report.schedules == limit:
            raise RuntimeError(f"more than {limit} schedules; use a smaller scenario")
        prefix = pending.pop()
        setup(control)
        choices, failure = _run(connect, control, workers, invariant, prefix)
        report.schedules += 1
        if failure:
            report.failures.append(failure)
        # Every decision made beyond the prefix opens one new branch per option not taken.
        for position in range(len(prefix), len(choices)):
            taken, options = choices[position]
            earlier = [choice for choice, _ in choices[:position]]
            pending.extend(earlier + [other] for other in options if other != taken)
    return report


def _run(connect, control, workers, invariant, prefix):
    connections, running, pids, next_sql = [], {}, {}, {}
    results: dict[str, Any] = {}
    errors: dict[str, BaseException] = {}
    steps: list[tuple[str, str]] = []
    choices: list[tuple[str, list[str]]] = []
    blocked: set[str] = set()

    def waits(name: str) -> bool:
        query = "SELECT cardinality(pg_blocking_pids(%s))"
        return control.execute(query, (pids[name],)).fetchone()[0] > 0

    def advance(name: str) -> None:
        kind, value = running[name].advance(lambda: waits(name))
        blocked.discard(name)
        if kind == "blocked":
            blocked.add(name)
        elif kind == "paused":
            next_sql[name] = value
        else:
            next_sql.pop(name, None)
            (results if kind == "done" else errors)[name] = value

    try:
        for name, function in workers.items():
            conn = connect()
            connections.append(conn)
            conn.execute("SET deadlock_timeout = '50ms'")  # needs a superuser; test databases have one
            pids[name] = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
            running[name] = Worker(name, lambda pause, f=function, c=conn: f(SteppedConnection(c, pause)), 10.0)
            advance(name)  # stops before the first statement, so nothing has happened yet

        while len(results) + len(errors) < len(workers):
            options = [name for name in workers if name in next_sql and name not in blocked]
            if options:
                position = len(choices)
                name = prefix[position] if position < len(prefix) else options[0]
                choices.append((name, options))
                steps.append((name, next_sql[name]))
                advance(name)
            # A commit or an abort may have released a waiting worker; let it move on.
            for name in [n for n in workers if n in blocked]:
                if not waits(name):
                    advance(name)
    finally:
        for _ in range(2):
            for worker in running.values():
                with contextlib.suppress(Exception):
                    worker.finish()
        for conn in connections:
            conn.close()

    broken = bool(errors) or not invariant(control, results)
    return choices, Failure(steps, errors) if broken else None
