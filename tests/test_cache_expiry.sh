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
    -c pg_redis.disposable_db=2 -c pg_redis.disposable_prefix='cache:' \
    -c pg_redis.disposable_max_keys=2 \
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

# Verify background worker flushes pgstat tuple counters so autovacuum sees RESP & sweep churn.
sleep 1
stat_del=$(sql "SELECT n_tup_del FROM pg_stat_user_tables WHERE relname = 'pg_redis_strings'")
[[ "$stat_del" -ge 2501 ]]
stat_ins=$(sql "SELECT n_tup_ins FROM pg_stat_user_tables WHERE relname = 'pg_redis_strings'")
[[ "$stat_ins" -gt 0 ]]

# Verify expiry queries use the dedicated partial / expiry indexes once planner stats exist.
sql "ANALYZE pg_redis_strings; ANALYZE pg_redis_key_expiry;" >/dev/null
plan_str=$(sql "SET enable_seqscan = off; EXPLAIN SELECT 1 FROM pg_redis_strings WHERE expires_at IS NOT NULL AND expires_at <= now() ORDER BY expires_at LIMIT 1")
[[ "$plan_str" == *idx_redis_strings_expiry* ]]
plan_col=$(sql "SET enable_seqscan = off; EXPLAIN SELECT 1 FROM pg_redis_key_expiry WHERE expires_at <= now() ORDER BY expires_at LIMIT 1")
[[ "$plan_col" == *idx_redis_key_expiry_at* ]]

# Verify L1 cache consistency after a PostgreSQL transaction abort (MULTI/EXEC & pipelined batch).
sql "CREATE OR REPLACE FUNCTION pg_redis_fail_boom() RETURNS trigger AS \$\$
BEGIN
    IF NEW.key = 'tx_boom' THEN
        RAISE EXCEPTION 'simulated transaction failure';
    END IF;
    RETURN NEW;
END;
\$\$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS trg_pg_redis_fail_boom ON pg_redis_strings;
CREATE TRIGGER trg_pg_redis_fail_boom BEFORE INSERT OR UPDATE ON pg_redis_strings
    FOR EACH ROW EXECUTE FUNCTION pg_redis_fail_boom();" >/dev/null

# 1) MULTI/EXEC abort must roll back PG AND discard uncommitted L1 writes.
docker exec "$cid" sh -c "printf '*1\r\n\$5\r\nMULTI\r\n*3\r\n\$3\r\nSET\r\n\$10\r\ntx:aborted\r\n\$7\r\nphantom\r\n*3\r\n\$3\r\nSET\r\n\$7\r\ntx_boom\r\n\$4\r\nboom\r\n*1\r\n\$4\r\nEXEC\r\n' | nc -w 2 127.0.0.1 6379" | grep -q 'simulated transaction failure'
expect "$(redis PING)" PONG
expect "$(redis GET tx:aborted)" ""
expect "$(sql "SELECT count(*) FROM pg_redis_strings WHERE db=0 AND key='tx:aborted'")" 0

# 2) Pipelined batch abort must also roll back PG and leave L1 clean.
docker exec "$cid" sh -c "printf '*3\r\n\$3\r\nSET\r\n\$15\r\ntx:pipe_aborted\r\n\$8\r\nphantom2\r\n*3\r\n\$3\r\nSET\r\n\$7\r\ntx_boom\r\n\$4\r\nboom\r\n' | nc -w 2 127.0.0.1 6379" | grep -q 'simulated transaction failure'
expect "$(redis PING)" PONG
expect "$(redis GET tx:pipe_aborted)" ""
expect "$(sql "SELECT count(*) FROM pg_redis_strings WHERE db=0 AND key='tx:pipe_aborted'")" 0

sql "DROP TRIGGER IF EXISTS trg_pg_redis_fail_boom ON pg_redis_strings; DROP FUNCTION IF EXISTS pg_redis_fail_boom();" >/dev/null
expect "$(redis SET tx:recovered ok)" OK
expect "$(redis GET tx:recovered)" ok

# L1 stays valid for 60 s. An early eviction must invalidate that entry immediately.
expect "$(metric disposable_policy)" volatile-ttl
expect "$(redis -n 2 SET cache:permanent permanent)" OK
expect "$(redis -n 2 SET bull:lock lock EX 90)" OK
expect "$(redis -n 2 SET Cache:wrongcase preserved EX 90)" OK
expect "$(redis -n 2 HSET cache:hash field protected)" 1
expect "$(redis -n 2 EXPIRE cache:hash 90)" 1
for db in 0 1 2; do
    expect "$(redis -n "$db" SET cache:soon a EX 100)" OK
    expect "$(redis -n "$db" SET cache:later b EX 200)" OK
    expect "$(redis -n "$db" SET cache:last c EX 300)" OK
done
for _ in {1..30}; do
    if [[ $(metric disposable_evicted_keys) == 1 ]]; then break; fi
    sleep 0.2
done
expect "$(metric disposable_evicted_keys)" 1
expect "$(redis -n 2 GET cache:soon)" ""
expect "$(redis -n 2 GET cache:later)" b
expect "$(redis -n 2 GET cache:last)" c
expect "$(redis -n 2 GET cache:permanent)" permanent
expect "$(redis -n 2 HGET cache:hash field)" protected
expect "$(redis -n 2 GET bull:lock)" lock
expect "$(redis -n 2 GET Cache:wrongcase)" preserved
expect "$(redis GET cache:soon)" a
expect "$(redis -n 1 GET cache:soon)" a
expect "$(sql "SELECT count(*) FROM pg_redis_strings WHERE db=2 AND key='cache:soon'")" 0
echo "PostgreSQL $major cache and expiration checks passed"
