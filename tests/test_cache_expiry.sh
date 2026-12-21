#!/usr/bin/env bash
# Run only in an isolated throwaway cluster. No host ports, mounts or existing DB.
set -euo pipefail
cd "$(dirname "$0")/.."
major=${1:-15}
case "$major" in 15|16) ;; *) exit 2 ;; esac
image="pg2redis:pg$major"
docker build --build-arg "PG_MAJOR=$major" -f docker/Dockerfile --target runtime -t "$image" .
cid=$(docker run --rm -d --network none -e POSTGRES_PASSWORD=test "$image" postgres \
    -c shared_preload_libraries=pg_redis_core -c pg_redis.bind_address=127.0.0.1 \
    -c pg_redis.cache_capacity=8 -c pg_redis.cache_max_bytes=4096 \
    -c pg_redis.cache_ttl_ms=60000 -c pg_redis.eviction_interval_ms=3000 \
    -c pg_redis.eviction_max_batches=4)
trap 'docker rm -f "$cid" >/dev/null 2>&1 || true' EXIT
redis() { docker exec "$cid" redis-cli --raw "$@"; }
sql() { docker exec "$cid" psql -XqAt -v ON_ERROR_STOP=1 -U postgres -c "$1"; }
metric() { redis INFO | tr -d '\r' | awk -F: -v k="$1" '$1 == k { print $2 }'; }
expect() {
    if [[ "$1" != "$2" ]]; then
        printf 'Expected <%s>, got <%s>\n' "$2" "$1" >&2
        exit 1
    fi
}
for _ in {1..60}; do
    if [[ $(redis PING 2>/dev/null) == PONG ]] && [[ $(sql "SELECT count(*) FROM pg_extension WHERE extname='pg_redis_core'" 2>/dev/null) == 1 ]]; then break; fi
    sleep 1
done
expect "$(redis PING)" PONG
expect "$(metric l1_cache_budget_bytes)" 4096
expect "$(redis SET k small)" OK
expect "$(redis GET k)" small
big=$(printf '%05000d' 1)
expect "$(redis SET k "$big")" OK
expect "$(redis GET k)" "$big"
[[ $(metric l1_cache_oversized_skips) -ge 2 ]]
expect "$(redis FLUSHALL)" OK
for i in {1..12}; do expect "$(redis SET "tiny:$i" x)" OK; done
sleep 0.5
entries=$(metric l1_cache_entries)
[[ "$entries" -gt 0 && "$entries" -le 8 ]]
expect "$(sql "SELECT count(*) FROM pg_redis_strings WHERE key LIKE 'tiny:%'")" 12
before=$(metric l1_cache_misses)
expect "$(redis GET missing)" ""
expect "$(metric l1_cache_misses)" "$((before + 1))"
for i in {1..24}; do
    expect "$(redis SET "live:$i" "$(printf '%01000d' "$i")")" OK
done
sleep 1
entries=$(metric l1_cache_entries)
[[ "$entries" -gt 0 && "$entries" -le 8 ]]
[[ $(metric l1_cache_weighted_bytes) -le 4096 ]]
expect "$(sql "SELECT count(*) FROM pg_redis_strings WHERE key LIKE 'live:%'")" 24
# Change a TTL through an overwrite. The old timer must not delete the new value.
expect "$(redis SET reset x PX 500)" OK
expect "$(redis SET reset fresh)" OK
sleep 0.6
expect "$(redis GET reset)" fresh
expect "$(redis SET short value PX 75)" OK
sleep 0.15
expect "$(redis GET short)" ""
expect "$(redis -n 1 HSET queue f keep)" 1
expect "$(redis -n 1 SET session ok EX 600)" OK

# 2,501 overdue strings and 1,501 collections require three and two batches.
# A single 3 s interval followed by quick passes should clear both within 5 s.
sql "BEGIN;
  INSERT INTO pg_redis_strings (db,key,value,expires_at)
    SELECT 0,'s:'||i,'x'::bytea,now()-interval '1 minute' FROM generate_series(1,2501) i;
  INSERT INTO pg_redis_hashes (db,key,field,value)
    SELECT 0,'h:'||i,'f','x' FROM generate_series(1,1501) i;
  INSERT INTO pg_redis_key_expiry (db,key,expires_at)
    SELECT 0,key,now()-interval '1 minute' FROM pg_redis_hashes WHERE db=0;
  COMMIT;"
expect "$(redis GET s:123)" ""
sleep 5
expect "$(sql 'SELECT count(*) FROM pg_redis_strings WHERE expires_at <= now()')" 0
expect "$(sql 'SELECT count(*) FROM pg_redis_hashes WHERE db=0')" 0
expect "$(sql 'SELECT count(*) FROM pg_redis_key_expiry WHERE db=0')" 0
expect "$(redis -n 1 HGET queue f)" keep
expect "$(redis -n 1 GET session)" ok
expect "$(metric ttl_sweep_errors)" 0
[[ $(metric ttl_expired_strings) -ge 2501 ]]
[[ $(metric ttl_expired_collections) -ge 1501 ]]
expect "$(metric ttl_string_backlog_ms)" 0
expect "$(metric ttl_collection_backlog_ms)" 0
echo "PostgreSQL $major cache and expiration checks passed"
