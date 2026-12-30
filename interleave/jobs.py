"""A tiny job queue with broken and fixed ways to claim and to complete a job.

A claim is a lease: if the worker does not finish in time, another worker may take the job.
Every claim raises ``attempts``, which therefore works as a fencing token: a number that
tells the current holder of a job from an earlier one.
"""

from __future__ import annotations

from typing import NamedTuple

import psycopg

from interleave.harness import Pause

SCHEMA = """
DROP TABLE IF EXISTS jobs;
CREATE TABLE jobs (
    id       SERIAL PRIMARY KEY,
    status   TEXT NOT NULL DEFAULT 'pending',
    owner    TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    result   TEXT,
    lease_expires_at TIMESTAMPTZ
);
"""

NEXT_AVAILABLE = """
SELECT id FROM jobs
WHERE status = 'pending' OR (status = 'running' AND lease_expires_at < now())
ORDER BY id LIMIT 1
"""
TAKE = """
UPDATE jobs SET status = 'running', owner = %s, attempts = attempts + 1,
    lease_expires_at = now() + interval '30 seconds'
WHERE id = %s RETURNING attempts
"""
FINISH = "UPDATE jobs SET status = 'done', result = %s WHERE id = %s"


class Claim(NamedTuple):
    job_id: int
    token: int


def _no_pause(label: str) -> None:
    pass


def add_job(conn: psycopg.Connection) -> None:
    conn.execute("INSERT INTO jobs DEFAULT VALUES")


def claim_naive(conn: psycopg.Connection, worker: str, pause: Pause = _no_pause) -> Claim | None:
    """Broken: two workers can read the same pending job before either one updates it."""
    with conn.transaction():
        row = conn.execute(NEXT_AVAILABLE).fetchone()
        if row is None:
            return None
        pause("job_selected")
        token = conn.execute(TAKE, (worker, row[0])).fetchone()[0]
        return Claim(row[0], token)


def claim(conn: psycopg.Connection, worker: str, pause: Pause = _no_pause) -> Claim | None:
    """Fixed: the selected row stays locked, and other workers skip it instead of waiting."""
    with conn.transaction():
        row = conn.execute(NEXT_AVAILABLE + " FOR UPDATE SKIP LOCKED").fetchone()
        if row is None:
            return None
        pause("job_selected")
        token = conn.execute(TAKE, (worker, row[0])).fetchone()[0]
        return Claim(row[0], token)


def complete_naive(conn: psycopg.Connection, claimed: Claim, result: str) -> bool:
    """Broken: a worker whose lease was taken over can still write its result."""
    conn.execute(FINISH, (result, claimed.job_id))
    return True


def complete_if_owner(conn: psycopg.Connection, worker: str, claimed: Claim, result: str) -> bool:
    """Broken: a name does not identify a claim. The same worker may hold the job again."""
    row = conn.execute(FINISH + " AND owner = %s RETURNING id", (result, claimed.job_id, worker)).fetchone()
    return row is not None


def complete_check_then_write(
    conn: psycopg.Connection, claimed: Claim, result: str, pause: Pause = _no_pause
) -> bool:
    """Broken: the right check, but the job can be taken over between the check and the write."""
    with conn.transaction():
        row = conn.execute("SELECT attempts FROM jobs WHERE id = %s", (claimed.job_id,)).fetchone()
        if row[0] != claimed.token:
            return False
        pause("token_checked")
        conn.execute(FINISH, (result, claimed.job_id))
        return True


def complete(conn: psycopg.Connection, claimed: Claim, result: str) -> bool:
    """Fixed: the check and the write are one statement, so nothing can happen in between."""
    query = FINISH + " AND status = 'running' AND attempts = %s RETURNING id"
    return conn.execute(query, (result, claimed.job_id, claimed.token)).fetchone() is not None


def _cancel(conn: psycopg.Connection, job_ids: list[int], pause: Pause) -> None:
    with conn.transaction():
        for position, job_id in enumerate(job_ids):
            conn.execute("SELECT id FROM jobs WHERE id = %s FOR UPDATE", (job_id,))
            if position == 0:
                pause("first_locked")
        for job_id in job_ids:
            conn.execute("UPDATE jobs SET status = 'cancelled' WHERE id = %s", (job_id,))


def cancel_as_given(conn: psycopg.Connection, job_ids: list[int], pause: Pause = _no_pause) -> None:
    """Broken: two callers that list the same jobs in opposite order can deadlock."""
    _cancel(conn, job_ids, pause)


def cancel(conn: psycopg.Connection, job_ids: list[int], pause: Pause = _no_pause) -> None:
    """Fixed: everyone locks in the same order, so a cycle of waits cannot form."""
    _cancel(conn, sorted(job_ids), pause)
