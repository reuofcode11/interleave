"""Bug 3: a timed-out run is overwritten with success."""

import pytest

from interleave.harness import Blocked
from interleave.runs import finalize_conditional, finalize_locked, finalize_naive, start_run, time_out


def _status(conn, run_id):
    return conn.execute("SELECT status FROM runs WHERE id = %s", (run_id,)).fetchone()[0]


def _finalizer(harness, connect, finalize, run_id):
    conn = connect()
    return harness.worker("finalizer", lambda pause: finalize(conn, run_id, pause))


def test_naive_finalizer_turns_a_timeout_into_success(db, connect, harness):
    run_id = start_run(db)
    finalizer = _finalizer(harness, connect, finalize_naive, run_id)

    finalizer.run_to("run_loaded")  # it believes the run is still running
    assert time_out(db, run_id)  # the run fails and its tasks are skipped
    assert finalizer.finish() == "success"  # nothing failed, so it looks successful

    assert _status(db, run_id) == "success"


def test_conditional_write_keeps_the_timeout(db, connect, harness):
    run_id = start_run(db)
    finalizer = _finalizer(harness, connect, finalize_conditional, run_id)

    finalizer.run_to("run_loaded")
    assert time_out(db, run_id)
    assert finalizer.finish() is None

    assert _status(db, run_id) == "failed"


def test_row_lock_makes_the_timeout_wait_its_turn(db, connect, harness):
    run_id = start_run(db)
    finalizer = _finalizer(harness, connect, finalize_locked, run_id)
    conn = connect()
    timeout = harness.worker("timeout", lambda pause: time_out(conn, run_id))

    finalizer.run_to("run_loaded")  # holds the row lock
    with pytest.raises(Blocked):
        timeout.finish()  # cannot change the run yet
    assert finalizer.finish() is None  # tasks are still running
    assert timeout.finish()

    assert _status(db, run_id) == "failed"


def test_finalizer_skips_a_run_that_is_being_timed_out(db, connect, harness):
    run_id = start_run(db)
    conn = connect()
    timeout = harness.worker("timeout", lambda pause: time_out(conn, run_id, pause))

    timeout.run_to("run_failed")  # written but not committed
    finalizer = _finalizer(harness, connect, finalize_locked, run_id)
    assert finalizer.finish() is None  # returns at once; waiting here would raise Blocked
    assert timeout.finish()

    assert _status(db, run_id) == "failed"
