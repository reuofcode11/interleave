"""Add the re-read of the run state under a row lock to the pull request's timeout handler."""

from pathlib import Path

path = Path("airflow-core/src/airflow/jobs/scheduler_job_runner.py")
anchor = "        unfinished_task_instances = session.scalars(\n"
guard = """        current_state = session.scalar(
            with_row_locks(
                select(DagRun.state).where(DagRun.id == dag_run.id),
                of=DagRun,
                session=session,
                key_share=False,
                skip_locked=True,
            )
        )
        if dag_run.state == DagRunState.RUNNING and current_state != DagRunState.RUNNING:
            # Another scheduler holds the run or already decided it; do not decide from stale state.
            return True, None

"""
source = path.read_text()
assert source.count(anchor) == 1, "the pull request code is not what this script expects"
assert guard not in source, "already applied"
path.write_text(source.replace(anchor, guard + anchor))
print("guard applied")
