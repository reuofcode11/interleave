"""A run that groups tasks, a timeout that fails it, and a finalizer that judges it.

This is a small model of a race found while reviewing apache/airflow#79497: the finalizer
combines an old copy of the run's status with fresh task states, so a run that timed out
is reported as successful.
"""

from __future__ import annotations

import psycopg

from interleave.harness import Pause

SCHEMA = """
DROP TABLE IF EXISTS tasks;
DROP TABLE IF EXISTS runs;
CREATE TABLE runs (
    id     SERIAL PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'running'
);
CREATE TABLE tasks (
    id     SERIAL PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES runs (id),
    state  TEXT NOT NULL DEFAULT 'running'
);
"""

READ_STATUS = "SELECT status FROM runs WHERE id = %s"


def _no_pause(label: str) -> None:
    pass


def start_run(conn: psycopg.Connection, tasks: int = 2) -> int:
    run_id = conn.execute("INSERT INTO runs DEFAULT VALUES RETURNING id").fetchone()[0]
    for _ in range(tasks):
        conn.execute("INSERT INTO tasks (run_id) VALUES (%s)", (run_id,))
    return run_id


def time_out(conn: psycopg.Connection, run_id: int, pause: Pause = _no_pause) -> bool:
    """Fail a running run and skip its unfinished tasks, in one transaction."""
    with conn.transaction():
        query = "UPDATE runs SET status = 'failed' WHERE id = %s AND status = 'running' RETURNING id"
        if conn.execute(query, (run_id,)).fetchone() is None:
            return False
        pause("run_failed")
        conn.execute("UPDATE tasks SET state = 'skipped' WHERE run_id = %s AND state = 'running'", (run_id,))
        return True


def _verdict(conn: psycopg.Connection, run_id: int) -> str | None:
    """Skipped is not a failure: a branch that was not taken must not fail its run."""
    states = [row[0] for row in conn.execute("SELECT state FROM tasks WHERE run_id = %s", (run_id,)).fetchall()]
    if "running" in states:
        return None
    return "failed" if "failed" in states else "success"


def finalize_naive(conn: psycopg.Connection, run_id: int, pause: Pause = _no_pause) -> str | None:
    """Broken: the run can be timed out after its status is read and before the verdict is written."""
    with conn.transaction():
        if conn.execute(READ_STATUS, (run_id,)).fetchone()[0] != "running":
            return None
        pause("run_loaded")
        verdict = _verdict(conn, run_id)
        if verdict:
            conn.execute("UPDATE runs SET status = %s WHERE id = %s", (verdict, run_id))
        return verdict


def finalize_locked(conn: psycopg.Connection, run_id: int, pause: Pause = _no_pause) -> str | None:
    """Fixed by locking: nobody can change the run while it is judged, and a held run is skipped."""
    with conn.transaction():
        row = conn.execute(READ_STATUS + " FOR UPDATE SKIP LOCKED", (run_id,)).fetchone()
        if row is None or row[0] != "running":
            return None
        pause("run_loaded")
        verdict = _verdict(conn, run_id)
        if verdict:
            conn.execute("UPDATE runs SET status = %s WHERE id = %s", (verdict, run_id))
        return verdict


def finalize_conditional(conn: psycopg.Connection, run_id: int, pause: Pause = _no_pause) -> str | None:
    """Fixed without an early lock: the write only applies if the run is still running."""
    with conn.transaction():
        if conn.execute(READ_STATUS, (run_id,)).fetchone()[0] != "running":
            return None
        pause("run_loaded")
        verdict = _verdict(conn, run_id)
        if not verdict:
            return None
        query = "UPDATE runs SET status = %s WHERE id = %s AND status = 'running' RETURNING status"
        row = conn.execute(query, (verdict, run_id)).fetchone()
        return row[0] if row else None
