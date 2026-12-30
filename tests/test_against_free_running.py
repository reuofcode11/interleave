"""Check the explorer itself: small random programs, run freely, must not reach an outcome it missed."""

import random
import threading
import time

import psycopg
import pytest

from interleave.explorer import explore

DEADLOCK = psycopg.errors.DeadlockDetected


def _setup(conn):
    conn.execute("DROP TABLE IF EXISTS cells")
    conn.execute("CREATE TABLE cells (id int PRIMARY KEY, v int)")
    conn.execute("INSERT INTO cells VALUES (1, 0), (2, 0)")


def _program(rng):
    """One or two transactions, each a list of (operation, row)."""
    return [
        [(rng.choice(["read", "lock", "add", "write"]), rng.randint(1, 2)) for _ in range(rng.randint(1, 3))]
        for _ in range(rng.randint(1, 2))
    ]


def _worker(program, tag):
    def run(conn):
        seen = 0
        for operations in program:
            with conn.transaction():
                for operation, row in operations:
                    if operation == "read":
                        seen = conn.execute("SELECT v FROM cells WHERE id = %s", (row,)).fetchone()[0]
                    elif operation == "lock":
                        seen = conn.execute("SELECT v FROM cells WHERE id = %s FOR UPDATE", (row,)).fetchone()[0]
                    elif operation == "add":
                        conn.execute("UPDATE cells SET v = v + 1 WHERE id = %s", (row,))
                    else:
                        conn.execute("UPDATE cells SET v = %s WHERE id = %s", (seen * 3 + tag, row))
        return seen

    return run


def _outcome(conn, results):
    rows = conn.execute("SELECT v FROM cells ORDER BY id").fetchall()
    return tuple(row[0] for row in rows), results.get("A"), results.get("B")


def _explored(connect, workers, max_preemptions=None):
    outcomes = set()

    def record(conn, results):
        outcomes.add(_outcome(conn, results))
        return True

    report = explore(connect, _setup, workers, record, max_preemptions=max_preemptions, allowed_errors=(DEADLOCK,))
    assert report.complete
    assert not report.failures
    return outcomes


def _run_freely(connect, workers, rng, runs=40):
    control = connect()
    connections = {name: connect() for name in workers}
    for conn in connections.values():
        conn.execute("SET deadlock_timeout = '10ms'")
    outcomes = set()
    for _ in range(runs):
        _setup(control)
        results = {}

        def run(name, delay, results=results):
            time.sleep(delay)
            try:
                results[name] = workers[name](connections[name])
            except DEADLOCK:
                pass

        threads = [threading.Thread(target=run, args=(name, rng.uniform(0, 0.003))) for name in workers]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        outcomes.add(_outcome(control, results))
    return outcomes


@pytest.mark.parametrize("seed", range(15))
def test_free_running_never_finds_an_outcome_the_explorer_missed(connect, seed):
    rng = random.Random(seed)
    programs = {"A": _program(rng), "B": _program(rng)}
    workers = {"A": _worker(programs["A"], 1), "B": _worker(programs["B"], 2)}
    missed = _run_freely(connect, workers, rng) - _explored(connect, workers)
    assert not missed, f"{programs} reached {missed}"


def test_the_comparison_can_fail(connect):
    """Without preemptions the explorer misses the lost update, and the outcomes show it."""
    program = [[("read", 1), ("write", 1)]]
    workers = {"A": _worker(program, 1), "B": _worker(program, 2)}
    assert _explored(connect, workers, max_preemptions=0) < _explored(connect, workers)
