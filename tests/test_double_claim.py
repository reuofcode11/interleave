"""Bug 1: the same job is handed to two workers."""

from interleave.jobs import Claim, add_job, claim, claim_naive


def _two_workers(harness, connect, claim_job):
    conn_a, conn_b = connect(), connect()
    a = harness.worker("A", lambda pause: claim_job(conn_a, "A", pause))
    b = harness.worker("B", lambda pause: claim_job(conn_b, "B", pause))
    return a, b


def test_naive_claim_gives_one_job_to_two_workers(db, connect, harness):
    add_job(db)
    a, b = _two_workers(harness, connect, claim_naive)

    a.run_to("job_selected")  # A has read the job but not taken it yet
    assert b.finish() == Claim(1, 1)  # B reads the same job, takes it and commits
    assert a.finish() == Claim(1, 2)  # A takes it too

    assert db.execute("SELECT owner, attempts FROM jobs").fetchone() == ("A", 2)


def test_skip_locked_gives_the_job_to_one_worker(db, connect, harness):
    add_job(db)
    a, b = _two_workers(harness, connect, claim)

    a.run_to("job_selected")  # A holds the row lock
    assert b.finish() is None  # B skips the locked job without waiting
    assert a.finish() == Claim(1, 1)

    assert db.execute("SELECT owner, attempts FROM jobs").fetchone() == ("A", 1)


def test_skip_locked_lets_the_second_worker_take_the_next_job(db, connect, harness):
    add_job(db)
    add_job(db)
    a, b = _two_workers(harness, connect, claim)

    a.run_to("job_selected")
    assert b.finish() == Claim(2, 1)
    assert a.finish() == Claim(1, 1)
