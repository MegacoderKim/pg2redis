#!/usr/bin/env bash
# Run a repeatable expiry workload inside a fresh container per case.
# SQL inserts isolate heap/index churn. GET probes measure concurrent RESP latency,
# worker RSS, L1 cache hit/miss rates, expiry backlog, dead tuples, autovacuum, and WAL.
set -euo pipefail
cd "$(dirname "$0")/.."
major=${1:-16}
seconds=${2:-120}
[[ "$major" =~ ^(15|16)$ && "$seconds" =~ ^[1-9][0-9]*$ ]] || exit 2
image="pg2redis:pg$major"
docker build --build-arg "PG_MAJOR=$major" -f docker/Dockerfile --target runtime -t "$image" . >&2

RATES=(${BENCH_RATES:-100 250 500})
BURSTS=(${BENCH_BURSTS:-1 4})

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
    # Seed 100 hot keys so concurrent GET probes exercise both L1 hits (~83%) and PG misses (~17%).
    docker exec "$cid" sh -c '
        for i in $(seq -w 0 99); do
            printf "SET key:0000000000%s hotval_%s\r\n" "$i" "$i"
        done | redis-cli --pipe >/dev/null
    '
    sql "CREATE SEQUENCE bench_id"
    start_lsn=$(sql "SELECT pg_current_wal_lsn()")
    start_ts=$(sql "SELECT extract(epoch FROM clock_timestamp())")
    worker_pid=$(sql "SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_redis_core RESP worker' LIMIT 1")
    docker exec -i "$cid" sh -c 'cat > /tmp/churn.sql' <<'SQL'
INSERT INTO pg_redis_strings (key,value,expires_at)
VALUES ('bench:' || nextval('bench_id'), repeat('x',512)::bytea, now() + interval '1 second');
SQL
    docker exec "$cid" pgbench -U postgres -n -c 1 -R "$rate" -T "$seconds" -f /tmp/churn.sql postgres >&2 &
    writer=$!
    sample() {
        local phase=$1
        local pg_stats info_raw bench_line rss_kib rss_anon_kib
        local ttl_sweeps ttl_exp_str ttl_last_us ttl_str_lag l1_entries l1_bytes l1_hits l1_misses l1_ratio
        local get_rps get_p50 get_p95 get_p99

        pg_stats=$(sql "SELECT $rate,
            round(((SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM bench_id)::numeric / GREATEST(extract(epoch FROM clock_timestamp()) - $start_ts, 0.001))::numeric, 2),
            $burst, '$phase', floor(extract(epoch FROM clock_timestamp())),
            (SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM bench_id),
            (SELECT count(*) FROM pg_redis_strings WHERE expires_at IS NOT NULL AND expires_at <= now()),
            coalesce((SELECT floor(extract(epoch FROM now()-min(expires_at))*1000)
                FROM pg_redis_strings WHERE expires_at IS NOT NULL AND expires_at <= now()),0),
            n_dead_tup, pg_relation_size(relid), pg_indexes_size(relid), autovacuum_count,
            pg_wal_lsn_diff(pg_current_wal_lsn(), '$start_lsn'::pg_lsn)::bigint
            FROM pg_stat_user_tables WHERE relid='pg_redis_strings'::regclass")

        bench_line=$(docker exec "$cid" redis-benchmark -n 5000 -c 8 -r 120 -t get --csv |
            awk -F, '/^"GET"/ {gsub(/"/,""); print $2","$5","$6","$7}')
        IFS=, read -r get_rps get_p50 get_p95 get_p99 <<<"$bench_line"

        info_raw=$(docker exec "$cid" redis-cli --raw INFO | tr -d '\r')
        get_info() { awk -F: -v k="$1" '$1 == k { print $2; found=1 } END { if (!found) print 0 }' <<<"$info_raw"; }
        ttl_sweeps=$(get_info ttl_sweeps)
        ttl_exp_str=$(get_info ttl_expired_strings)
        ttl_last_us=$(get_info ttl_last_sweep_us)
        ttl_str_lag=$(get_info ttl_string_backlog_ms)
        l1_entries=$(get_info l1_cache_entries)
        l1_bytes=$(get_info l1_cache_weighted_bytes)
        l1_hits=$(get_info l1_cache_hits)
        l1_misses=$(get_info l1_cache_misses)
        l1_ratio=$(awk -v h="$l1_hits" -v m="$l1_misses" 'BEGIN { tot = h + m; if (tot > 0) printf "%.4f", h / tot; else printf "0.0000" }')

        rss_kib=$(docker exec "$cid" awk '/^VmRSS:/ { print $2 }' "/proc/${worker_pid}/status" 2>/dev/null || echo 0)
        rss_anon_kib=$(docker exec "$cid" awk '/^RssAnon:/ { print $2 }' "/proc/${worker_pid}/status" 2>/dev/null || echo 0)

        [[ -n "$pg_stats" && -n "$get_p99" ]]
        printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
            "$pg_stats" "$ttl_sweeps" "$ttl_exp_str" "$ttl_last_us" "$ttl_str_lag" \
            "$rss_kib" "$rss_anon_kib" "$l1_entries" "$l1_bytes" "$l1_hits" "$l1_misses" "$l1_ratio" \
            "$get_rps" "$get_p50" "$get_p95" "$get_p99"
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

echo 'target_writes_per_s,actual_writes_per_s,burst,phase,unix_s,sequence_value,overdue_rows,oldest_ms,estimated_dead_tuples,heap_bytes,index_bytes,autovacuums,wal_bytes,ttl_sweeps,ttl_expired_strings,ttl_last_sweep_us,ttl_string_backlog_ms,worker_rss_kib,worker_rss_anon_kib,l1_entries,l1_weighted_bytes,l1_hits,l1_misses,l1_hit_ratio,get_rps,get_p50_ms,get_p95_ms,get_p99_ms'
for rate in "${RATES[@]}"; do
    for burst in "${BURSTS[@]}"; do
        run_case "$rate" "$burst"
    done
done
