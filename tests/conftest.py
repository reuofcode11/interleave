import os

import psycopg
import pytest

from interleave import jobs, runs
from interleave.harness import Harness

DSN = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/postgres")


@pytest.fixture
def connect():
    """Return a factory: every worker needs its own connection, like a separate process."""
    opened = []

    def factory():
        conn = psycopg.connect(DSN, autocommit=True)
        opened.append(conn)
        return conn

    yield factory
    for conn in opened:
        conn.close()


@pytest.fixture
def db(connect):
    conn = connect()
    conn.execute(jobs.SCHEMA)
    conn.execute(runs.SCHEMA)
    return conn


@pytest.fixture
def harness(connect):
    # Depends on connect so that workers finish before their connections close.
    with Harness() as running:
        yield running
