#!/usr/bin/env bash
# Run from the root of an Airflow checkout that has the pull request's code.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
target=airflow-core/tests/unit/jobs/test_zz_interleave.py
trap 'rm -f "$target"' EXIT
cp "$here/explore_timeout.py" "$target"

sudo service postgresql start
sudo su postgres -c "psql -qc \"ALTER ROLE postgres PASSWORD 'postgres'\""
sudo su postgres -c "createdb interleave_explore" 2>/dev/null || true

AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/interleave_explore \
PYTHONPATH="$(cd "$here/../.." && pwd)" \
  python -m pytest "$target" --with-db-init -q -p no:cacheprovider
