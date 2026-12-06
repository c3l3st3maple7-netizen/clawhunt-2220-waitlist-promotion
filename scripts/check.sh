#!/bin/sh
# Everything the reviewer can run without a database server:
# lint, type check, tests, the self-contained demo, and the migration round trip.
set -eu
cd "$(dirname "$0")/.."

python -m ruff check .
python -m mypy
python -m pytest -q
python -m app.waitlist.cli demo > /dev/null

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export DATABASE_URL="sqlite+pysqlite:///$tmp/check.db"
python -m alembic upgrade head
python -m alembic check
python -m alembic downgrade base
python -m alembic upgrade head

echo "check.sh: OK"
