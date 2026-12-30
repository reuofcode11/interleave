"""Bug 2: a worker that was presumed dead comes back and overwrites a newer result."""

from interleave.jobs import (
    add_job,
    claim,
    complete,
    complete_check_then_write,
    complete_if_owner,
    complete_naive,
)


def _expire_lease(conn):
    """Stands for time passing while a worker is stuck, without sleeping in the test."""
    conn.execute("UPDATE jobs SET lease_expires_at = now() - interval '1 second'")


def _final(conn):
    return conn.execute("SELECT result FROM jobs").fetchone()[0]


def test_naive_complete_lets_a_stale_worker_overwrite(db):
    add_job(db)
    old = claim(db, "A")
    _expire_lease(db)  # A stalls
    new = claim(db, "B")

    assert complete_naive(db, new, "from B")
    assert complete_naive(db, old, "from A, too late")

    assert _final(db) == "from A, too late"


def test_checking_the_owner_is_not_enough(db):
    add_job(db)
    old = claim(db, "A")
    _expire_lease(db)
    claim(db, "A")  # the same worker, restarted, takes the job again

    assert complete_if_owner(db, "A", old, "from the old run")
    assert _final(db) == "from the old run"


def test_check_then_write_can_be_overtaken(db, connect, harness):
    add_job(db)
    old = claim(db, "A")
    conn_a = connect()
    a = harness.worker("A", lambda pause: complete_check_then_write(conn_a, old, "from A", pause))

    a.run_to("token_checked")  # A's token is still the current one
    _expire_lease(db)
    new = claim(db, "B")
    assert complete(db, new, "from B")
    assert a.finish()  # A writes on the strength of an outdated check

    assert _final(db) == "from A"


def test_fencing_token_rejects_the_stale_worker(db):
    add_job(db)
    old = claim(db, "A")
    _expire_lease(db)
    new = claim(db, "A")  # even the same worker name

    assert complete(db, new, "from the new run")
    assert not complete(db, old, "from the old run")
    assert _final(db) == "from the new run"


def test_a_late_worker_is_accepted_if_nobody_took_over(db):
    add_job(db)
    old = claim(db, "A")
    _expire_lease(db)

    assert complete(db, old, "late but not replaced")
