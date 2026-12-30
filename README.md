# interleave

[![tests](https://github.com/reuofcode11/interleave/actions/workflows/tests.yml/badge.svg)](https://github.com/reuofcode11/interleave/actions/workflows/tests.yml)

Deterministic reproduction of concurrency bugs on a real Postgres.

A race condition usually shows up once in a thousand runs. Here the test decides the order in
which two workers run, so each bug happens **every time**, and each fix can be shown to work.

It works two ways: you write the order by hand, or the **explorer tries every order** and
tells you which one breaks your code.

## The explorer

The code under test needs no changes. It gets a connection that stops before every statement
and every commit, and the explorer runs each possible schedule on a fresh database:

```python
report = explore(
    connect,
    setup=one_pending_job,
    workers={"A": partial(claim_naive, worker="A"), "B": partial(claim_naive, worker="B")},
    invariant=lambda conn, results: attempts(conn) == 1,  # a job is taken once
)
print(report.failures[0])  # the exact statements, in the order that broke it
```

| Scenario | Broken version: failing schedules | Fixed version: failing schedules |
|---|---|---|
| Double claim | 12 of 14 | 0 of 12 |
| Stale worker, no check | 1 of 5 | 0 of 5 |
| Stale worker, check then write | 3 of 25 | 0 of 5 |
| Verdict, row lock | 3 of 20 | 0 of 9 |
| Verdict, conditional write | 3 of 20 | 0 of 20 |

The deadlock scenario is found the same way. When a worker waits on a lock, the explorer
learns it from Postgres (`pg_blocking_pids`) instead of guessing from a timeout, and
schedules someone else.

## Writing the order by hand

The code under test calls `pause("label")` at the points that matter. A test then moves the
workers one step at a time:

```python
a.run_to("job_selected")          # A has read the job but not taken it yet
assert b.finish() == Claim(1, 1)  # B reads the same job, takes it and commits
assert a.finish() == Claim(1, 2)  # A takes it too
```

No sleeps and no retry loops. If a worker does not reach its next step in time, usually
because it waits on a database lock, the harness raises `Blocked`, so a test can also assert
that something has to wait.

The code: [`interleave/harness.py`](interleave/harness.py) and
[`interleave/explorer.py`](interleave/explorer.py).

## The four bugs

| Bug | What goes wrong | Fix | Tests |
|---|---|---|---|
| Double claim | Two workers take the same job | `FOR UPDATE SKIP LOCKED` | [test_double_claim.py](tests/test_double_claim.py) |
| Stale worker | A worker presumed dead overwrites a newer result | Fencing token, checked in the same statement as the write | [test_stale_worker.py](tests/test_stale_worker.py) |
| Overwritten verdict | A timed-out run is reported as successful | Row lock, or a conditional write | [test_overwritten_verdict.py](tests/test_overwritten_verdict.py) |
| Deadlock | Two transactions lock the same rows in opposite order | One lock order for everyone | [test_deadlock.py](tests/test_deadlock.py) |

Each broken version is kept in the code next to its fix, and its test asserts the wrong
outcome.

### Why the obvious fixes are not enough

```mermaid
sequenceDiagram
    participant A as Worker A (slow)
    participant DB as Postgres
    participant B as Worker B
    A->>DB: claim job (token 1)
    Note over A: stalls, lease expires
    A->>DB: is token 1 still current? yes
    B->>DB: claim job (token 2)
    B->>DB: complete: "from B"
    A->>DB: write "from A"
    Note over DB: B's result is lost
```

- **Checking the owner's name** fails when the same worker claims the job again.
- **Checking the token first, then writing** leaves a gap between the two.
- **Checking the token inside the `UPDATE`** closes the gap.

### Two fixes for the overwritten verdict

| Fix | Cost |
|---|---|
| Lock the run before judging it | A timeout has to wait its turn |
| Write only `WHERE status = 'running'` | No early lock, but the work of judging can be thrown away |

## Where this came from

While reviewing [apache/airflow#79497](https://github.com/apache/airflow/pull/79497), I
reported a race in which a second scheduler could mark a timed-out run as successful, and
reproduced it by forcing the order of two database connections. This project turns that
technique into a small reusable tool. `interleave/runs.py` is a simplified model of the race,
not Airflow code.

## Run it

Needs Python and Docker.

```bash
docker compose up -d --wait
pip install -r requirements.txt
pytest -v
```

Set `DATABASE_URL` to use another database. The tests drop and recreate the tables `jobs`,
`tasks` and `runs`, so point it only at a throwaway one.

## Limits

- "No failing schedule" holds for that scenario, at the level of whole statements. It is not a
  proof about other inputs, or about what Postgres does inside one statement.
- The number of schedules grows very fast, so keep scenarios to two or three short workers.
- The explorer only sees database access made through the connection it hands out, and the
  code under test must behave the same way each time it sees the same data.
- In hand-written tests, `Blocked` is detected by a timeout.
- All scenarios use Postgres's default isolation level, `READ COMMITTED`.
- The job queue is a teaching model: leases are not renewed by a heartbeat.

Systematically exploring interleavings is an established testing idea; this is a compact
implementation of it for SQL, for learning and demonstration.

_Written with help from an AI assistant._
