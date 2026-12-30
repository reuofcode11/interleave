"""How often does each broken version fail when both workers just start at the same moment?

With a second argument, each worker first waits a random time up to that many milliseconds:

    python examples/by_chance.py 1000 10

Uses the scenarios of tests/test_explorer.py (same setup, workers and rule) without the
explorer. Run from the repository root:  python examples/by_chance.py [runs] [max delay in ms]
The numbers depend on the machine. The tables of the test database are dropped.
"""

import random
import sys
import threading
import time
from pathlib import Path

import psycopg

root = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(root), str(root / "tests")]

import test_explorer  # noqa: E402
from conftest import DSN  # noqa: E402

RUNS = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
JITTER = float(sys.argv[2]) / 1000 if len(sys.argv) > 2 else 0.0


def connect():
    return psycopg.connect(DSN, autocommit=True)


def by_chance(connect, setup, workers, invariant):
    """Stands in for ``explore``: same arguments, but the order is left to luck."""
    control = connect()
    connections = {name: connect() for name in workers}
    for conn in connections.values():
        conn.execute("SET deadlock_timeout = '50ms'")
    failed = 0
    for _ in range(RUNS):
        setup(control)
        results, errors = {}, []
        barrier = threading.Barrier(len(workers))

        def run(name, barrier=barrier, results=results, errors=errors):
            barrier.wait()
            if JITTER:
                time.sleep(random.uniform(0, JITTER))
            try:
                results[name] = workers[name](connections[name])
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=run, args=(name,)) for name in workers]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        failed += bool(errors) or not invariant(control, results)
    for conn in [control, *connections.values()]:
        conn.close()
    return failed


test_explorer.explore = by_chance
for case in test_explorer.SCENARIOS:
    scenario, broken, fixed = case.values
    print(f"{case.id:20} broken: {scenario(connect, broken):4} of {RUNS}   fixed: {scenario(connect, fixed):4} of {RUNS}", flush=True)
