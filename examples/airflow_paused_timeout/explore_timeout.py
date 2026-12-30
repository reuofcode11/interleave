"""Explore two schedulers sweeping the same paused, timed-out Dag run (apache/airflow#79497).

Copied into Airflow's test tree by run.sh, because it needs Airflow's fixtures.
"""

from __future__ import annotations

import datetime
import os
import threading
import time
from unittest import mock

import pytest
from interleave.alchemy import explore
from sqlalchemy import text, update

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.jobs.job import Job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.types import DagRunType

from tests_common.test_utils.mock_executor import MockExecutor

pytestmark = pytest.mark.db_test

SCHEDULERS = ("A", "B")


def test_explore_paused_timeout(dag_maker, session):
    with dag_maker("interleave_timeout", dagrun_timeout=datetime.timedelta(seconds=60), session=session):
        EmptyOperator(task_id="task1")
    run = dag_maker.create_dagrun(logical_date=datetime.datetime(2022, 1, 1), run_type=DagRunType.SCHEDULED)
    run_pk, dag_id, run_id = run.id, run.dag_id, run.run_id
    DagModel.get_dagmodel(dag_id, session=session).is_paused = True
    session.commit()
    runners = {}

    def setup():
        """A running run, one day old, with one running task."""
        now = timezone.utcnow()
        runs, tis = DagRun.__table__, TaskInstance.__table__
        session.execute(
            update(runs)
            .where(runs.c.id == run_pk)
            .values(
                state="running",
                start_date=now - datetime.timedelta(days=1),
                end_date=None,
                last_scheduling_decision=now - datetime.timedelta(minutes=1),
            )
        )
        session.execute(
            update(tis)
            .where(tis.c.dag_id == dag_id, tis.c.run_id == run_id)
            .values(state="running", end_date=None, updated_at=now)
        )
        session.commit()
        session.close()
        for name in SCHEDULERS:
            runners[name] = SchedulerJobRunner(job=Job(), executors=[MockExecutor(do_update=False)])
            runners[name]._send_dag_callbacks_to_processor = mock.MagicMock()

    def sweep(name):
        try:
            runners[name]._update_dag_run_state_for_paused_dags()
        finally:
            settings.Session.remove()

    def final_state():
        with settings.engine.connect() as conn:
            return conn.execute(text("SELECT state FROM dag_run WHERE id = :id"), {"id": run_pk}).scalar()

    repeat = int(os.environ.get("REPEAT", "1000"))
    bound = int(os.environ.get("PREEMPTIONS", "2"))

    started = time.monotonic()
    report = explore(
        settings.engine,
        setup=setup,
        workers={name: lambda name=name: sweep(name) for name in SCHEDULERS},
        # The run is past its timeout with an unfinished task, so it must end up failed.
        invariant=lambda results: final_state() == "failed",
        tables=("dag_run", "task_instance"),
        max_preemptions=bound,
    )
    lines = [
        f"explorer: {len(report.failures)} of {report.schedules} schedules leave the run not failed "
        f"(preemptions <= {bound}, {time.monotonic() - started:.1f}s)"
    ]
    if not report.complete:
        lines.append("INCOMPLETE: the schedule limit was reached")
    if report.failures:
        lines.append(str(report.simplest))

    # The same race left to chance: start both sweeps at once, many times.
    lost, states = 0, set()
    started = time.monotonic()
    for _ in range(repeat):
        setup()
        barrier = threading.Barrier(len(SCHEDULERS))

        def race(name, barrier=barrier):
            barrier.wait()
            sweep(name)

        threads = [threading.Thread(target=race, args=(name,)) for name in SCHEDULERS]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        state = final_state()
        states.add(state)
        lost += state != "failed"
    lines.append(
        f"by chance: {lost} of {repeat} runs not failed, final states {sorted(states)} "
        f"({time.monotonic() - started:.1f}s)"
    )

    result = "\n".join(lines)
    with open("/tmp/explore.txt", "w") as out:
        out.write(result + "\n")
    print("\n" + result)
