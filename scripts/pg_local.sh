#!/bin/sh
# A throwaway PostgreSQL 16 cluster on TCP with SCRAM password authentication.
#
#   sh scripts/pg_local.sh start     # initdb (once), start, create the test database
#   sh scripts/pg_local.sh url       # print the SQLAlchemy URL
#   sh scripts/pg_local.sh stop      # stop the cluster
#
# Override PGPORT / PG_BIN / PGDATA_DIR / PGPASSWORD_VALUE when the defaults clash.
set -eu
BASE=$(cd "$(dirname "$0")/.." && pwd)
PGDATA_DIR=${PGDATA_DIR:-$BASE/.pg-local}
PGPORT=${PGPORT:-55432}
PGPASSWORD_VALUE=${PGPASSWORD_VALUE:-poc2220}
PGUSER_NAME=${PGUSER_NAME:-postgres}
PGDATABASE=${PGDATABASE:-poc2220}

if [ -n "${PG_BIN:-}" ]; then
    :
elif command -v initdb >/dev/null 2>&1; then
    PG_BIN=$(dirname "$(command -v initdb)")
else
    PG_BIN=$(dirname "$(ls -d /usr/lib/postgresql/*/bin/initdb 2>/dev/null | sort -V | tail -1)")
fi

url() {
    echo "postgresql+psycopg://$PGUSER_NAME:$PGPASSWORD_VALUE@127.0.0.1:$PGPORT/$PGDATABASE"
}

case "${1:-start}" in
    start)
        if [ ! -s "$PGDATA_DIR/PG_VERSION" ]; then
            mkdir -p "$PGDATA_DIR"
            pwfile=$(mktemp)
            printf '%s\n' "$PGPASSWORD_VALUE" > "$pwfile"
            "$PG_BIN/initdb" -D "$PGDATA_DIR" -U "$PGUSER_NAME" \
                --auth-local=trust --auth-host=scram-sha-256 --pwfile="$pwfile" >/dev/null
            rm -f "$pwfile"
        fi
        "$PG_BIN/pg_ctl" -D "$PGDATA_DIR" -l "$BASE/.pg-local.log" \
            -o "-p $PGPORT -c listen_addresses=127.0.0.1 -c fsync=off" -w start >/dev/null
        if ! PGPASSWORD="$PGPASSWORD_VALUE" "$PG_BIN/psql" -h 127.0.0.1 -p "$PGPORT" \
                -U "$PGUSER_NAME" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$PGDATABASE'" \
                | grep -q 1; then
            PGPASSWORD="$PGPASSWORD_VALUE" "$PG_BIN/createdb" -h 127.0.0.1 -p "$PGPORT" \
                -U "$PGUSER_NAME" "$PGDATABASE"
        fi
        PGPASSWORD="$PGPASSWORD_VALUE" "$PG_BIN/psql" -h 127.0.0.1 -p "$PGPORT" \
            -U "$PGUSER_NAME" -d "$PGDATABASE" -tAc "SELECT version()"
        echo "url: $(url)"
        ;;
    url)
        url
        ;;
    stop)
        if [ -s "$PGDATA_DIR/postmaster.pid" ]; then
            "$PG_BIN/pg_ctl" -D "$PGDATA_DIR" -m fast -w stop
        fi
        ;;
    *)
        echo "usage: sh scripts/pg_local.sh [start|url|stop]" >&2
        exit 2
        ;;
esac
