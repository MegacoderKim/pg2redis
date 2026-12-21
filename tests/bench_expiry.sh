#!/usr/bin/env bash
# Run a repeatable expiry workload inside a fresh container per case.
# SQL inserts isolate heap/index churn. GET probes measure concurrent RESP latency.
set -euo pipefail
cd "$(dirname "$0")/.."
major=${1:-16}
seconds=${2:-120}
[[ "$major" =~ ^(15|16)$ && "$seconds" =~ ^[1-9][0-9]*$ ]] || exit 2
image="pg2redis:pg$major"
docker build --build-arg "PG_MAJOR=$major" -f docker/Dockerfile --target runtime -t "$image" . >&2
run_case() (
    set -euo pipefail
    rate=$1
    burst=$2
    cid=$(docker run --rm -d --network none -e POSTGRES_PASSWORD=test "$image" postgres \
        -c shared_preload_libraries=pg_redis_core -c pg_redis.bind_address=127.0.0.1 \
        -c pg_redis.eviction_interval_ms=5000 -c "pg_redis.eviction_max_batches=$burst")
    trap 'docker rm -f "$cid" >/dev/null 2>&1 || true' EXIT
    sql() { docker exec "$cid" psql -XAtq -U postgres -v ON_ERROR_STOP=1 -F, -c "$1"; }
    for _ in {1..60}; do
        if [[ $(docker exec "$cid" redis-cli PING 2>/dev/null) == PONG ]] &&
           [[ $(sql "SELECT count(*) FROM pg_extension WHERE extname='pg_redis_core'" 2>/dev/null) == 1 ]]; then break; fi
        sleep 1
    done
    sql "CREATE SEQUENCE bench_id"
    docker exec -i "$cid" sh -c 'cat > /tmp/churn.sql' <<'SQL'
INSERT INTO pg_redis_strings (key,value,expires_at)
VALUES ('bench:' || nextval('bench_id'), repeat('x',512)::bytea, now() + interval '1 second');
SQL
    docker exec "$cid" pgbench -U postgres -n -c 1 -R "$rate" -T "$seconds" -f /tmp/churn.sql postgres >&2 &
    writer=$!
    sample() {
        local stats p99
        stats=$(sql "SELECT $rate, $burst, '$1', floor(extract(epoch FROM clock_timestamp())),
            (SELECT last_value FROM bench_id),
            (SELECT count(*) FROM pg_redis_strings WHERE expires_at <= now()),
            coalesce((SELECT floor(extract(epoch FROM now()-min(expires_at))*1000)
                FROM pg_redis_strings WHERE expires_at <= now()),0),
            n_dead_tup, pg_relation_size(relid), pg_indexes_size(relid), autovacuum_count
            FROM pg_stat_user_tables WHERE relid='pg_redis_strings'::regclass")
        p99=$(docker exec "$cid" redis-benchmark -n 5000 -c 8 -t get --csv |
            awk -F, '/^"GET"/ {gsub(/"/,"",$7); print $7}')
        [[ -n "$stats" && -n "$p99" ]]
        printf '%s,%s\n' "$stats" "$p99"
    }
    while kill -0 "$writer" 2>/dev/null; do
        sample load
        sleep 5
    done
    wait "$writer"
    sample end
    sleep 10
    sample drain
    sql 'VACUUM (ANALYZE) pg_redis_strings' >&2
    sample vacuum
)
echo 'target_writes_per_s,burst,phase,unix_s,sequence_value,overdue_rows,oldest_ms,estimated_dead_tuples,heap_bytes,index_bytes,autovacuums,get_p99_ms'
for rate in 100 250 500; do
    for burst in 1 4; do
        run_case "$rate" "$burst"
    done
done
