"""Try the orders in which the SQL statements of several workers can run.

The code under test needs no changes. An adapter stops each worker before a statement
or a commit, and each schedule starts from a fresh database state.

``max_preemptions`` bounds how often a schedule may switch away from a worker that could
have gone on (context bounding, as in Microsoft's CHESS). Without it the number of
schedules grows exponentially with the number of statements.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from interleave.harness import Worker


STUCK_AFTER = 10.0


class SteppedConnection:
    """A psycopg connection that pauses before each statement, commit and rollback.

    A rollback that follows a failed statement is not a step: it has no locks left to release.
   """

    def __init__(self, conn: Any, pause: Callable[[str], None]) -> None:
        self._conn = conn
        self._pause = pause
        self._aborted = False  # Postgres drops the locks as soon as a statement fails
        self._depth = 0

    def execute(self, query: str, params: Any = ()) -> Any:
        self._pause(" ".join(query.split()))
        try:
            return self._conn.execute(query, params) if params else self._conn.execute(query)
        except Exception:
            self._aborted = True
            raise

    @contextlib.contextmanager
    def transaction(self):
        self._aborted = False
        nested = self._depth > 0
        self._depth += 1
        try:
            with self._conn.transaction():
                try:
                    yield
                except Exception:
                    if not self._aborted:
                        self._pause("ROLLBACK TO SAVEPOINT" if nested else "ROLLBACK")  # locks are still held
                    raise
                self._pause("RELEASE SAVEPOINT" if nested else "COMMIT")
        finally:
            self._depth -= 1
            self._aborted = False  # a failed savepoint leaves the outer transaction usable


@dataclass
class Failure:
    steps: list[tuple[str, str]]
    errors: dict[str, BaseException]
    preemptions: int = 0

    def __str__(self) -> str:
        lines = [f"  {number:>2}. {name}: {sql}" for number, (name, sql) in enumerate(self.steps, 1)]
        lines += [f"  {name} raised {type(error).__name__}: {error}" for name, error in self.errors.items()]
        return "\n".join(lines)


@dataclass
class Report:
    schedules: int = 0
    failures: list[Failure] = field(default_factory=list)
    allowed: int = 0
    """Schedules in which a worker raised one of ``allowed_errors``."""
    complete: bool = True
    """False when ``limit`` stopped the search: no failures then proves nothing."""

    @property
    def simplest(self) -> Failure:
        """The failing schedule that is easiest to read: fewest preemptions, then fewest steps."""
        return min(self.failures, key=lambda failure: (failure.preemptions, len(failure.steps)))


class _PsycopgRun:
    """One schedule over raw psycopg connections."""

    def __init__(self, connect, control, workers) -> None:
        self._control = control
        self._workers = workers
        self._connections: dict[str, Any] = {}
        self._pids: dict[str, int] = {}
        self._connect = connect

    def target(self, name: str):
        conn = self._connect()
        self._connections[name] = conn
        conn.execute("SET deadlock_timeout = '50ms'")  # needs a superuser; test databases have one
        self._pids[name] = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
        function = self._workers[name]
        return lambda pause: function(SteppedConnection(conn, pause))

    def waits(self, name: str) -> bool:
        query = "SELECT cardinality(pg_blocking_pids(%s))"
        return self._control.execute(query, (self._pids[name],)).fetchone()[0] > 0

    def release(self, name: str) -> None:
        self._connections[name].close()

    def close(self) -> None:
        for conn in self._connections.values():
            conn.close()


def explore(
    connect: Callable[[], Any],
    setup: Callable[[Any], None],
    workers: dict[str, Callable[[Any], Any]],
    invariant: Callable[[Any, dict[str, Any]], bool],
    limit: int = 5000,
    max_preemptions: int | None = None,
    allowed_errors: tuple[type[BaseException], ...] = (),
) -> Report:
    """Run the schedules of psycopg workers and report those that raise or break ``invariant``.

    A worker that raises one of ``allowed_errors`` (a serialization failure the application
    would retry, say) does not fail the schedule. It is missing from the invariant's results.
    """
    control = connect()
    if not control.autocommit:
        control.close()
        raise ValueError("connect() must return connections opened with autocommit=True")
    try:
        return search(
            names=list(workers),
            setup=lambda: setup(control),
            start=lambda: _PsycopgRun(connect, control, workers),
            check=lambda results: invariant(control, results),
            limit=limit,
            max_preemptions=max_preemptions,
            allowed_errors=allowed_errors,
        )
    finally:
        control.close()


def search(names, setup, start, check, limit=5000, max_preemptions=None, allowed_errors=()) -> Report:
    """Depth-first search over schedules. ``start()`` returns the adapter for one run."""
    report = Report()
    pending: list[list[str]] = [[]]
    while pending:
        if report.schedules == limit:
            report.complete = False
            break
        prefix = pending.pop()
        setup()
        choices, failure, allowed = _run(names, start(), check, prefix, allowed_errors)
        report.schedules += 1
        report.allowed += allowed
        if failure:
            report.failures.append(failure)
        # Every decision made beyond the prefix opens one new branch per option not taken.
        for position in range(len(prefix), len(choices)):
            _, options = choices[position]
            earlier = choices[:position]
            for other in options:
                if other == choices[position][0]:
                    continue
                if max_preemptions is not None:
                    if _preemptions([*earlier, (other, options)]) > max_preemptions:
                        continue
                pending.append([name for name, _ in earlier] + [other])
    return report


def _preemptions(choices) -> int:
    """How many times the schedule left a worker that could still have run."""
    return sum(
        previous != name and previous in options
        for (previous, _), (name, options) in zip(choices, choices[1:])
    )


def _run(names, run, check, prefix, allowed_errors):
    running, next_sql = {}, {}
    results: dict[str, Any] = {}
    errors: dict[str, BaseException] = {}
    steps: list[tuple[str, str]] = []
    choices: list[tuple[str, list[str]]] = []
    blocked: set[str] = set()

    def advance(name: str) -> None:
        kind, value = running[name].advance(lambda: run.waits(name))
        blocked.discard(name)
        if kind == "blocked":
            blocked.add(name)
        elif kind == "paused":
            next_sql[name] = value
        else:
            next_sql.pop(name, None)
            (results if kind == "done" else errors)[name] = value

    try:
        for name in names:
            running[name] = Worker(name, run.target(name), 30.0)
            advance(name)  # stops before the first statement, so nothing has happened yet

        stuck_since = None
        while len(results) + len(errors) < len(names):
            options = [name for name in names if name in next_sql and name not in blocked]
            if not options:
                stuck_since = stuck_since or time.monotonic()
                if time.monotonic() - stuck_since > STUCK_AFTER:
                    for finished in [*results, *errors]:
                        run.release(finished)  # its open transaction holds the lock
                    raise RuntimeError(f"{sorted(blocked)} wait on a lock nobody releases; is a transaction left open?")
                time.sleep(0.002)
            else:
                stuck_since = None
                position = len(choices)
                if position < len(prefix):
                    name = prefix[position]
                    if name not in options:
                        raise RuntimeError("the code under test did not repeat the same steps")
                elif choices and choices[-1][0] in options:
                    name = choices[-1][0]  # keep going: switching would cost a preemption
                else:
                    name = options[0]
                choices.append((name, options))
                steps.append((name, next_sql[name]))
                advance(name)
            # A commit or an abort may have released a waiting worker; let it move on.
            for name in [n for n in names if n in blocked]:
                if not run.waits(name):
                    advance(name)
        unseen = sorted(set(results) - {name for name, _ in steps})
        if unseen:
            raise RuntimeError(f"{unseen} never stopped at a statement: check the connection or `tables`")
    finally:
        for _ in range(2):
            for worker in running.values():
                with contextlib.suppress(Exception):
                    worker.finish()
        run.close()

    # SQLAlchemy wraps the driver's error and keeps it in ``orig``.
    expected = [
        isinstance(error, allowed_errors) or isinstance(getattr(error, "orig", None), allowed_errors)
        for error in errors.values()
    ]
    broken = not all(expected) or not check(results)
    failure = Failure(steps, errors, _preemptions(choices)) if broken else None
    return choices, failure, any(expected)
