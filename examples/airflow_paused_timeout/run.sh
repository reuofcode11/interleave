#!/usr/bin/env bash
# Run from the root of an Airflow checkout that has the pull request's code.
# The database named by AIRFLOW__DATABASE__SQL_ALCHEMY_CONN is WIPED: use a throwaway one.
# This script changes no server settings, users or passwords.
set -euo pipefail
: "${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:?set it to an empty, throwaway PostgreSQL database}"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN
here="$(cd "$(dirname "$0")" && pwd)"
target=airflow-core/tests/unit/jobs/test_zz_interleave.py
trap 'rm -f "$target"' EXIT
cp "$here/explore_timeout.py" "$target"

PYTHONPATH="$(cd "$here/../.." && pwd)" python -m pytest "$target" --with-db-init -q -p no:cacheprovider
