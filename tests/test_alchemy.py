"""The SQLAlchemy adapter finds a lost update and finds nothing once the row is locked."""

import pytest
from sqlalchemy import create_engine, text

from conftest import DSN
from interleave.alchemy import explore


@pytest.fixture
def engine():
    engine = create_engine(DSN.replace("postgresql://", "postgresql+psycopg://", 1))
    yield engine
    engine.dispose()


def _increments(engine, lock):
    def setup():
        with engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS counter"))
            conn.execute(text("CREATE TABLE counter (n int)"))
            conn.execute(text("INSERT INTO counter VALUES (0)"))

    def increment():
        with engine.begin() as conn:
            n = conn.execute(text(f"SELECT n FROM counter {lock}")).scalar()
            conn.execute(text("UPDATE counter SET n = :n"), {"n": n + 1})

    def both_counted(results):
        with engine.connect() as conn:
            return conn.execute(text("SELECT n FROM counter")).scalar() == 2

    return explore(engine, setup, {"A": increment, "B": increment}, both_counted, tables=("counter",))


def test_lost_update_is_found_and_the_row_lock_clears_it(engine):
    broken = _increments(engine, lock="")
    assert broken.failures
    assert not broken.simplest.errors
    assert [sql for _, sql in broken.simplest.steps].count("COMMIT") == 2

    fixed = _increments(engine, lock="FOR UPDATE")
    assert fixed.schedules > 1
    assert not fixed.failures, str(fixed.failures[0])


def test_a_rollback_is_its_own_step(engine):
    def setup():
        with engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS counter"))
            conn.execute(text("CREATE TABLE counter (n int)"))
            conn.execute(text("INSERT INTO counter VALUES (0)"))

    def give_up():
        with engine.begin() as conn:
            conn.execute(text("UPDATE counter SET n = n + 1"))
            raise ValueError("changed my mind")

    report = explore(engine, setup, {"A": give_up}, lambda results: True, tables=("counter",))
    assert [sql for _, sql in report.failures[0].steps] == ["UPDATE counter", "ROLLBACK"]
