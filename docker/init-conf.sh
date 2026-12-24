#!/usr/bin/env bash
# Appends the generated pg_redis.conf include directive to $PGDATA/postgresql.conf
# during initial cluster setup (initdb).
set -euo pipefail

CONF_FILE="/run/postgresql/pg_redis.conf"
INCLUDE_LINE="include_if_exists = '${CONF_FILE}'"
PG_CONF="${PGDATA:-/var/lib/postgresql/data}/postgresql.conf"

if [ -f "$PG_CONF" ] && ! grep -Fq "$INCLUDE_LINE" "$PG_CONF"; then
    printf '\n# Managed by pg-redis-entrypoint.sh\n%s\n' "$INCLUDE_LINE" >> "$PG_CONF"
fi
