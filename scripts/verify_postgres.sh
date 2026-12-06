#!/bin/sh
# Run the suite against a real PostgreSQL 16 server (TCP + SCRAM password auth).
#
#   PG_TEST_URL='postgresql+psycopg://postgres:secret@127.0.0.1:55432/poc2220' \
#       sh scripts/verify_postgres.sh
#
# or, to boot a throwaway cluster first:
#
#   eval "$(sh scripts/pg_local.sh start)"     # prints the URL and exports nothing
#   PG_TEST_URL=... sh scripts/verify_postgres.sh
#   sh scripts/pg_local.sh stop
#
# The suite drops and recreates the tables of the target database: always point it
# at a dedicated test database.
set -eu
cd "$(dirname "$0")/.."

URL=${PG_TEST_URL:-${TEST_DATABASE_URL:-}}
if [ -z "$URL" ]; then
    echo "verify_postgres.sh: set PG_TEST_URL (postgresql+psycopg://user:pass@host:port/db)" >&2
    exit 2
fi

echo "verify_postgres.sh: running the full suite against $URL"
PG_TEST_URL="$URL" python -m pytest -q "$@"
echo "verify_postgres.sh: OK"
