# interleave

[![tests](https://github.com/reuofcode11/interleave/actions/workflows/tests.yml/badge.svg)](https://github.com/reuofcode11/interleave/actions/workflows/tests.yml)

Deterministic reproduction of concurrency bugs on a real Postgres.

Whether a race condition shows up depends on timing. Here the test decides the order in which
two workers run, so each bug happens **every time**, and each fix can be checked against it.

It works two ways: you write the order by hand, or the **explorer tries every order, or every
order within a bound,** and tells you which one breaks your code.

**Used on a real pull request:** I reported a race in
[apache/airflow#79497](https://github.com/apache/airflow/pull/79497); the author added the guard I
suggested, and the explorer finds no failing schedule on that commit, within the bounds
[below](#on-apache-airflow-code).

## Why not just run it many times?

The broken versions, run 1000 times without the explorer. Each worker starts at the same moment,
or first waits a random delay of up to 3 or 10 ms (one measurement on a GitHub Codespace; the
numbers change from machine to machine and run to run):

| Bug | Same moment | Up to 3 ms | Up to 10 ms | Explorer: failing schedules, the same on every run |
|---|---|---|---|---|
| **Stale worker, check then write** | **7** | **11** | **7** | 3 of 25 |
| Stale worker, no check | 3 | 78 | 310 | 1 of 5 |
| Overwritten verdict | 13 | 71 | 37 | 3 of 20 |
| Deadlock | 753 | 202 | 64 | 4 of 12 |
| Double claim | 993 | 725 | 396 | 12 of 14 |

The first row is the case for the tool: about 1 run in 100 fails, with or without random delays,
so a test that relies on luck usually passes. Other bugs are much easier to hit once the right
delay is chosen, and some need no tool at all. The fixed versions failed 0 times in every column.
To measure on your machine: `python examples/by_chance.py 1000 10`.

## On Apache Airflow code

[apache/airflow#79497](https://github.com/apache/airflow/pull/79497) (open when this was run, at
commit `d849eabf`) fails paused Dag runs that are past their timeout. While reviewing it I reported
that two schedulers could leave such a run successful.

**I found the race while reviewing the PR, then used the tool to check my fix against 46 schedules
of the real Airflow code.** Those are not all possible schedules: only the ones with at most two
preemptions (switching away from a scheduler that could have continued), with stops only at
statements that touch `dag_run` or `task_instance` and at the commits after them.

Given the two sweeps and one rule, "this run must end up `failed`", the tool also reproduces the
failing order on the unchanged code:

```
explorer: 28 of 30 schedules leave the run not failed (preemptions <= 2)
   1. A: SELECT dag_run+task_instance
   2. A: SELECT dag_run+task_instance FOR UPDATE OF task_instance
   3. A: UPDATE dag_run
   4. A: UPDATE task_instance
   5. A: SELECT dag_run
   6. B: SELECT dag_run+task_instance
   7. B: SELECT dag_run+task_instance FOR UPDATE OF task_instance      (waits for A)
   8. A: COMMIT
   9. B: SELECT dag_run+task_instance
  10. B: SELECT task_instance
  11. B: UPDATE dag_run
  12. B: COMMIT
```

B decides from the run state it read before A committed. With the fix I suggested in the review
(read the run state again under a row lock):

| | Pull request | With the fix |
|---|---|---|
| Explorer (at most 2 preemptions, `dag_run` and `task_instance` only): run not failed | 28 of 30 | 0 of 46 |
| Both sweeps started at the same moment, 1000 times | 1000 of 1000 (`success`) | 0 of 1000 |

**Update:** the author of the pull request added this guard in commit
[`d81c46e`](https://github.com/apache/airflow/pull/79497/commits/d81c46e6fac1e837e45b3646a77a367e033192c8).
Run on that commit, unmodified, the explorer found 0 of 46 schedules leaving the run not failed
(same bounds), and 0 of 1000 simultaneous starts did. The pull request was not merged when this
was written.

This race does **not** need the explorer to be triggered: starting both sweeps together hits it
every time. What the explorer adds here is the exact order of statements, the same on every run,
and a check of the fix across many orders, not only the simultaneous start.

The run uses SQLAlchemy engine events ([`interleave/alchemy.py`](interleave/alchemy.py)), so
Airflow's code is not modified. See
[`examples/airflow_paused_timeout`](examples/airflow_paused_timeout). From the root of an Airflow
development checkout at that commit (with `psycopg2-binary` and `asyncpg` installed, and a local
PostgreSQL service):

```bash
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://USER:PASSWORD@localhost:5432/THROWAWAY_DB
bash /path/to/interleave/examples/airflow_paused_timeout/run.sh   # wipes that database
```

## The explorer

The code under test needs no changes **if it reaches the database through `execute()` and
`transaction()`** (psycopg; `cursor()` and other methods are not supported) or through a
SQLAlchemy engine. It is stopped before each statement, commit and rollback, and the explorer
runs each possible schedule on a fresh database:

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

The explorer raises an error instead of reporting success when a worker never stopped at a
statement (it used its own connection, or `tables` is wrong) or when workers wait on a lock that
nobody will release. It cannot notice a worker that sends only **some** of its statements through
another connection.

Under `SERIALIZABLE`, Postgres refusing a transaction is not a bug: pass
`allowed_errors=(psycopg.errors.SerializationFailure,)` and only other errors, or a broken
invariant, fail a schedule.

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

The review above came first: I found the race by reading the code and reproduced it by forcing
the order of two database connections. This project turns that technique into a small reusable
tool. `interleave/runs.py` is a simplified model of the race, not Airflow code.

## How do you know the explorer is right?

[`tests/test_against_free_running.py`](tests/test_against_free_running.py) generates 15 small
random programs for two workers. For each, it collects the outcomes the explorer reaches and the
outcomes of 40 free runs with random delays. A free run must never reach an outcome the explorer
missed. A second test forbids preemptions on purpose and checks that outcomes then go missing, so
the comparison is able to fail. This is evidence, not a proof.

## Related work

Other tools do this, with much more than is here:

- [PgLoom](https://github.com/Voskan/pgloom) is a proxy in front of Postgres, so it works with any
  language. It also uses `pg_blocking_pids`, skips redundant schedules (DPOR) and replays
  failures.
- [frontrun](https://github.com/lucaswiman/frontrun) is a Python concurrency testing library with
  DPOR and support for SQLAlchemy code on Postgres.

For real use, look at those first. `interleave` is a small implementation that can be read in one
sitting, built to learn how this works and to check one fix in a real pull request.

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
  `max_preemptions` bounds how often a schedule switches away from a worker that could continue
  (context bounding, as in Microsoft's CHESS); bugs that need more switches are missed.
- With SQLAlchemy, workers stop only at statements that name the watched tables and at the
  following commit or rollback. For Airflow: `dag_run` and `task_instance`, with at most 2 preemptions.
- The explorer only sees database access made through the connection it hands out, and the
  code under test must behave the same way each time it sees the same data.
- In hand-written tests, `Blocked` is detected by a timeout.
- The scenarios in the tables use Postgres's default isolation level, `READ COMMITTED`.
- `connect()` must return psycopg connections opened with `autocommit=True`.
- The job queue is a teaching model: leases are not renewed by a heartbeat.

Systematically exploring interleavings is an established testing idea; this is a compact
implementation of it for SQL, for learning and demonstration.

Built by me, with minor AI assistance. Tests and measurements run on my own Codespaces.
