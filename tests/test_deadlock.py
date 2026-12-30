"""Bug 4: two transactions lock the same rows in opposite order."""

import psycopg
import pytest

from interleave.harness import Blocked
from interleave.jobs import add_job, cancel, cancel_as_given


def _cancellers(harness, connect, cancel_jobs):
    conn_a, conn_b = connect(), connect()
    a = harness.worker("A", lambda pause: cancel_jobs(conn_a, [1, 2], pause))
    b = harness.worker("B", lambda pause: cancel_jobs(conn_b, [2, 1], pause))
    return a, b


def test_opposite_lock_order_deadlocks(db, connect, harness):
    add_job(db)
    add_job(db)
    a, b = _cancellers(harness, connect, cancel_as_given)

    a.run_to("first_locked")  # A holds job 1
    b.run_to("first_locked")  # B holds job 2
    with pytest.raises(Blocked):
        a.finish()  # A now waits for job 2
    with pytest.raises(psycopg.errors.DeadlockDetected):
        b.finish()  # B asks for job 1, closing the cycle; Postgres aborts it
    a.finish()


def test_same_lock_order_only_waits(db, connect, harness):
    add_job(db)
    add_job(db)
    a, b = _cancellers(harness, connect, cancel)

    a.run_to("first_locked")  # A holds job 1
    with pytest.raises(Blocked):
        b.run_to("first_locked")  # B wants job 1 first too, so it holds nothing yet
    a.finish()
    b.finish()

    assert db.execute("SELECT DISTINCT status FROM jobs").fetchall() == [("cancelled",)]
