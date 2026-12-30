"""The explorer finds each bug by itself and finds nothing in the fixed versions."""

from functools import partial

import psycopg
import pytest

from interleave import jobs, runs
from interleave.explorer import explore


def _two_jobs(conn):
    conn.execute(jobs.SCHEMA)
    jobs.add_job(conn)
    jobs.add_job(conn)


def _one_job(conn):
    conn.execute(jobs.SCHEMA)
    jobs.add_job(conn)


def _expired_claim(conn):
    _one_job(conn)
    jobs.claim(conn, "A")
    conn.execute("UPDATE jobs SET lease_expires_at = now() - interval '1 second'")


def _one_run(conn):
    conn.execute(runs.SCHEMA)
    runs.start_run(conn)


def _value(conn, query):
    return conn.execute(query).fetchone()[0]


def _claims(connect, claim_job):
    return explore(
        connect,
        setup=_one_job,
        workers={"A": partial(claim_job, worker="A"), "B": partial(claim_job, worker="B")},
        invariant=lambda conn, results: _value(conn, "SELECT attempts FROM jobs") == 1,
    )


def _completions(connect, finish_old_claim):
    def take_over(conn):
        claimed = jobs.claim(conn, "B")
        return claimed and jobs.complete(conn, claimed, "from B")

    return explore(
        connect,
        setup=_expired_claim,
        workers={"A": lambda conn: finish_old_claim(conn, jobs.Claim(1, 1), "from A"), "B": take_over},
        # If B reported success, B's result is the one that must be stored.
        invariant=lambda conn, results: not results["B"] or _value(conn, "SELECT result FROM jobs") == "from B",
    )


def _verdicts(connect, finalize):
    return explore(
        connect,
        setup=_one_run,
        workers={"finalizer": lambda conn: finalize(conn, 1), "timeout": lambda conn: runs.time_out(conn, 1)},
        invariant=lambda conn, results: not results["timeout"] or _value(conn, "SELECT status FROM runs") == "failed",
    )


def _cancellations(connect, cancel_jobs):
    return explore(
        connect,
        setup=_two_jobs,
        workers={"A": lambda conn: cancel_jobs(conn, [1, 2]), "B": lambda conn: cancel_jobs(conn, [2, 1])},
        invariant=lambda conn, results: True,  # the failure here is an aborted worker
    )


SCENARIOS = [
    pytest.param(_claims, jobs.claim_naive, jobs.claim, id="double-claim"),
    pytest.param(_completions, jobs.complete_naive, jobs.complete, id="stale-worker"),
    pytest.param(_completions, jobs.complete_check_then_write, jobs.complete, id="check-then-write"),
    pytest.param(_verdicts, runs.finalize_naive, runs.finalize_locked, id="verdict-lock"),
    pytest.param(_verdicts, runs.finalize_naive, runs.finalize_conditional, id="verdict-conditional"),
    pytest.param(_cancellations, jobs.cancel_as_given, jobs.cancel, id="deadlock"),
]


@pytest.mark.parametrize(("scenario", "broken", "fixed"), SCENARIOS)
def test_explorer_finds_the_bug_and_clears_the_fix(connect, scenario, broken, fixed):
    before = scenario(connect, broken)
    after = scenario(connect, fixed)
    print(f"\nbroken: {len(before.failures)} of {before.schedules} schedules fail")
    print(before.simplest if before.failures else "")
    print(f"fixed: {len(after.failures)} of {after.schedules} schedules fail")

    assert before.failures
    assert after.complete
    assert not after.failures, str(after.failures[0])


@pytest.mark.parametrize(("scenario", "broken", "fixed"), SCENARIOS)
def test_two_preemptions_are_enough_for_these_bugs(connect, scenario, broken, fixed, monkeypatch):
    monkeypatch.setitem(globals(), "explore", partial(explore, max_preemptions=2))
    assert scenario(connect, broken).failures
    assert not scenario(connect, fixed).failures


def test_reaching_the_limit_keeps_what_was_found(connect):
    report = explore(
        connect,
        setup=_one_job,
        workers={"A": partial(jobs.claim_naive, worker="A"), "B": partial(jobs.claim_naive, worker="B")},
        invariant=lambda conn, results: _value(conn, "SELECT attempts FROM jobs") == 1,
        limit=3,
    )
    assert report.schedules == 3
    assert not report.complete
    assert report.failures


def test_a_rollback_is_its_own_step(connect):
    def give_up(conn):
        with conn.transaction():
            conn.execute("SELECT 1")
            raise ValueError("changed my mind")

    report = explore(connect, _one_job, {"A": give_up}, invariant=lambda conn, results: True)
    assert [sql for _, sql in report.failures[0].steps] == ["SELECT 1", "ROLLBACK"]


def test_the_outer_rollback_is_a_step_after_a_savepoint_failed(connect):
    def carry_on(conn):
        with conn.transaction():
            conn.execute("SELECT 1")
            try:
                with conn.transaction():
                    conn.execute("SELECT 1/0")
            except Exception:
                pass  # only the savepoint is lost; the outer transaction still holds its locks
            raise ValueError("changed my mind")

    report = explore(connect, _one_job, {"A": carry_on}, invariant=lambda conn, results: True)
    assert [sql for _, sql in report.failures[0].steps] == ["SELECT 1", "SELECT 1/0", "ROLLBACK"]


def test_an_allowed_error_is_not_a_failure(connect):
    def increment(conn):
        conn.execute("SET default_transaction_isolation = 'serializable'")
        with conn.transaction():
            attempts = _value(conn, "SELECT attempts FROM jobs")
            conn.execute("UPDATE jobs SET attempts = %s", (attempts + 1,))

    def run(**options):
        return explore(
            connect,
            setup=_one_job,
            workers={"A": increment, "B": increment},
            # Every increment that was not refused must be counted.
            invariant=lambda conn, results: _value(conn, "SELECT attempts FROM jobs") == len(results),
            **options,
        )

    assert run().failures  # without the option, Postgres refusing a transaction looks like a bug
    report = run(allowed_errors=(psycopg.errors.SerializationFailure,))
    assert report.complete
    assert report.allowed
    assert not report.failures, str(report.failures[0])


def test_a_worker_that_bypasses_the_explorer_is_an_error_not_a_pass(connect):
    def own_connection(conn):
        return jobs.claim_naive(connect(), "B")

    with pytest.raises(RuntimeError, match="never stopped"):
        explore(
            connect,
            setup=_one_job,
            workers={"A": partial(jobs.claim_naive, worker="A"), "B": own_connection},
            invariant=lambda conn, results: True,
        )


def test_a_transaction_left_open_is_an_error_not_a_hang(connect, monkeypatch):
    monkeypatch.setattr("interleave.explorer.STUCK_AFTER", 0.5)

    def leave_open(conn):
        conn.execute("BEGIN")
        conn.execute("UPDATE jobs SET attempts = attempts + 1")

    with pytest.raises(RuntimeError, match="nobody releases"):
        explore(connect, _one_job, {"A": leave_open, "B": leave_open}, invariant=lambda conn, results: True)


def test_savepoints_are_named_in_the_steps(connect):
    def nested(conn):
        with conn.transaction():
            with conn.transaction():
                conn.execute("SELECT 1")
            raise ValueError("changed my mind")

    report = explore(connect, _one_job, {"A": nested}, invariant=lambda conn, results: True)
    assert [sql for _, sql in report.failures[0].steps] == ["SELECT 1", "RELEASE SAVEPOINT", "ROLLBACK"]


def test_a_connection_without_autocommit_is_refused_at_once(connect):
    def without_autocommit():
        conn = connect()
        conn.autocommit = False
        return conn

    with pytest.raises(ValueError, match="autocommit"):
        explore(without_autocommit, _one_job, {"A": jobs.claim}, invariant=lambda conn, results: True)
