"""Explore schedules of code that uses SQLAlchemy, on PostgreSQL, without changing it.

Engine events stop a worker thread before each statement that touches one of ``tables``
and before the commit or rollback that follows. Other statements run without stopping.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Callable
from typing import Any

from sqlalchemy import event, text

from interleave.explorer import Report, search


def describe(statement: str, tables: tuple[str, ...]) -> str:
    """Shorten a statement to its verb, the watched tables it names and its lock."""
    sql = " ".join(statement.split())
    named = [table for table in tables if re.search(rf"\b{table}\b", sql)]
    lock = re.search(r"FOR (NO KEY )?UPDATE.*$", sql)
    return " ".join([sql.split()[0], "+".join(named), lock.group(0) if lock else ""]).strip()


def explore(
    engine: Any,
    setup: Callable[[], None],
    workers: dict[str, Callable[[], Any]],
    invariant: Callable[[dict[str, Any]], bool],
    tables: tuple[str, ...],
    limit: int = 5000,
    max_preemptions: int | None = 2,
    allowed_errors: tuple[type[BaseException], ...] = (),
) -> Report:
    """Run the schedules of ``workers`` and report those that raise or break ``invariant``."""
    watched = re.compile(r"\b(" + "|".join(map(re.escape, tables)) + r")\b")
    local = threading.local()
    pids: dict[str, int] = {}
    control = engine.connect().execution_options(isolation_level="AUTOCOMMIT")

    def remember_backend(conn) -> None:
        pids[local.name] = conn.connection.dbapi_connection.info.backend_pid

    def before_statement(conn, cursor, statement, parameters, context, executemany):
        if getattr(local, "pause", None) is None:
            return
        remember_backend(conn)  # any statement may wait on a lock, watched or not
        local.aborted = False
        if watched.search(statement):
            local.dirty = True
            local.pause(describe(statement, tables))

    def before_commit(conn):
        if getattr(local, "pause", None) is None or not local.dirty:
            return
        remember_backend(conn)
        local.dirty = False
        local.pause("COMMIT")

    def before_rollback(conn):
        if getattr(local, "pause", None) is None or not local.dirty:
            return
        local.dirty = False
        if not local.aborted:  # after a failed statement the locks are already gone
            remember_backend(conn)
            local.pause("ROLLBACK")

    def failed_statement(context):
        local.aborted = True

    class Run:
        def target(self, name: str):
            def body(pause):
                local.name, local.pause, local.dirty, local.aborted = name, pause, False, False
                try:
                    return workers[name]()
                finally:
                    local.pause = None

            return body

        def waits(self, name: str) -> bool:
            if name not in pids:
                return False
            query = text("SELECT cardinality(pg_blocking_pids(:pid))")
            return control.execute(query, {"pid": pids[name]}).scalar() > 0

        def release(self, name: str) -> None:
            pass  # the workers own their connections

        def close(self) -> None:
            pids.clear()

    listeners = [
        ("before_cursor_execute", before_statement),
        ("commit", before_commit),
        ("rollback", before_rollback),
        ("handle_error", failed_statement),
    ]
    for name, listener in listeners:
        event.listen(engine, name, listener)
    try:
        return search(list(workers), setup, Run, invariant, limit, max_preemptions, allowed_errors)
    finally:
        for name, listener in listeners:
            event.remove(engine, name, listener)
        control.close()
