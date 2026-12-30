"""A tiny job queue with a broken and a fixed way to claim a job."""

from __future__ import annotations

import psycopg

from interleave.harness import Pause

SCHEMA = """
DROP TABLE IF EXISTS jobs;
CREATE TABLE jobs (
    id       SERIAL PRIMARY KEY,
    status   TEXT NOT NULL DEFAULT 'pending',
    owner    TEXT,
    attempts INTEGER NOT NULL DEFAULT 0
);
"""

NEXT_PENDING = "SELECT id FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 1"
TAKE = "UPDATE jobs SET status = 'running', owner = %s, attempts = attempts + 1 WHERE id = %s"


def _no_pause(label: str) -> None:
    pass


def add_job(conn: psycopg.Connection) -> None:
    conn.execute("INSERT INTO jobs DEFAULT VALUES")


def claim_naive(conn: psycopg.Connection, worker: str, pause: Pause = _no_pause) -> int | None:
    """Broken: two workers can read the same pending job before either one updates it."""
    with conn.transaction():
        row = conn.execute(NEXT_PENDING).fetchone()
        if row is None:
            return None
        pause("job_selected")
        conn.execute(TAKE, (worker, row[0]))
        return row[0]


def claim(conn: psycopg.Connection, worker: str, pause: Pause = _no_pause) -> int | None:
    """Fixed: the selected row stays locked, and other workers skip it instead of waiting."""
    with conn.transaction():
        row = conn.execute(NEXT_PENDING + " FOR UPDATE SKIP LOCKED").fetchone()
        if row is None:
            return None
        pause("job_selected")
        conn.execute(TAKE, (worker, row[0]))
        return row[0]
