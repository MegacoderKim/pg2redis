#!/usr/bin/env bash
# End-to-end verification for Docker PG_REDIS_* and PG_REDIS_*_FILE env config bridge.
# Runs only in isolated throwaway containers (no host ports or existing DBs).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PG_MAJOR="${1:-15}"
case "$PG_MAJOR" in 15|16) ;; *) echo "Usage: $0 [15|16]" >&2; exit 2 ;; esac

IMAGE="pg2redis:pg${PG_MAJOR}"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/pg2redis-env-test.XXXXXX")"
chmod 755 "$TMP_DIR"
VOL_NAME="pg2redis-env-persist-pg${PG_MAJOR}-$$"
CONTAINERS=()

cleanup() {
    for cid in "${CONTAINERS[@]:-}"; do
        [ -n "$cid" ] && docker rm -f "$cid" >/dev/null 2>&1 || true
    done
    docker volume rm -f "$VOL_NAME" >/dev/null 2>&1 || true
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT

expect() {
    local actual="$1"
    local expected="$2"
    local label="${3:-value}"
    if [[ "$actual" != "$expected" ]]; then
        printf 'FAIL [%s]: expected <%s>, got <%s>\n' "$label" "$expected" "$actual" >&2
        exit 1
    fi
}

wait_ready() {
    local cid="$1"
    local port="${2:-6379}"
    local pass="${3:-}"
    local ready=0
    for _ in $(seq 1 60); do
        if docker exec "$cid" pg_isready -U postgres -d postgres >/dev/null 2>&1; then
            if [ -n "$pass" ]; then
                if docker exec "$cid" redis-cli -h 127.0.0.1 -p "$port" -a "$pass" --no-auth-warning PING 2>/dev/null | grep -qx PONG; then
                    ready=1
                    break
                fi
            else
                if docker exec "$cid" redis-cli -h 127.0.0.1 -p "$port" PING 2>/dev/null | grep -qx PONG; then
                    ready=1
                    break
                fi
            fi
        fi
        sleep 1
    done
    if [ "$ready" -ne 1 ]; then
        echo "ERROR: Container ${cid} failed to become ready. Logs:" >&2
        docker logs "$cid" >&2 || true
        exit 1
    fi
}

sql() {
    local cid="$1"
    local query="$2"
    docker exec "$cid" psql -XqAt -v ON_ERROR_STOP=1 -U postgres -d postgres -c "$query"
}

echo "============================================================"
echo " 0. Checking GUC parity between src/config.rs and entrypoint"
echo "============================================================"
RUST_GUCS="$(awk -F'"' '/"pg_redis\./ { print $2 }' src/config.rs | sort -u)"
ENTRY_GUCS="$(awk -F':' '/"PG_REDIS_/ { print $2 }' docker/pg-redis-entrypoint.sh | sort -u)"
expect "$ENTRY_GUCS" "$RUST_GUCS" "entrypoint GUC allowlist parity with src/config.rs"
echo "  [PASS] All $(printf '%s\n' "$RUST_GUCS" | wc -l | tr -d ' ') pg_redis.* GUCs match 1-to-1."

echo "==> Building runtime image for PostgreSQL ${PG_MAJOR}..."
docker build --build-arg "PG_MAJOR=${PG_MAJOR}" -f docker/Dockerfile --target runtime -t "$IMAGE" .

echo "============================================================"
echo " 1. Zero-config default startup (no -c flags, no PG_REDIS_*)"
echo "============================================================"
cid1="$(docker run -d --network none -e POSTGRES_PASSWORD=test "$IMAGE")"
CONTAINERS+=("$cid1")
wait_ready "$cid1" 6379

expect "$(sql "$cid1" "SHOW pg_redis.bind_address;")" "0.0.0.0" "default bind_address"
expect "$(sql "$cid1" "SHOW pg_redis.port;")" "6379" "default port"
expect "$(sql "$cid1" "SHOW pg_redis.database;")" "postgres" "default database"
expect "$(sql "$cid1" "SHOW pg_redis.cache_max_bytes;")" "67108864" "default cache_max_bytes"
expect "$(sql "$cid1" "SHOW shared_preload_libraries;")" "pg_redis_core" "default shared_preload_libraries"
expect "$(docker exec "$cid1" stat -c '%a' /run/postgresql/pg_redis.conf)" "600" "pg_redis.conf mode"
CMDLINE1="$(docker exec "$cid1" sh -ec 'tr "\0" " " < /proc/1/cmdline')"
[[ "$CMDLINE1" == *postgres* ]] || { echo "FAIL: could not read /proc/1/cmdline: ${CMDLINE1}" >&2; exit 1; }
if grep -q 'pg_redis\.' <<< "$CMDLINE1"; then
    echo "FAIL: expected no pg_redis.* CLI flags in /proc/1/cmdline: ${CMDLINE1}" >&2
    exit 1
fi
docker rm -f "$cid1" >/dev/null 2>&1 || true
echo "  [PASS] Default startup verified."

echo "============================================================"
echo " 2. Comprehensive PG_REDIS_* env vars + string escaping"
echo "============================================================"
SPECIAL_PREFIX=$'cache:it\'s\\ok\\n:'
cid2="$(docker run -d --network none \
    -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_BIND_ADDRESS=127.0.0.1 \
    -e PG_REDIS_PORT=6399 \
    -e PG_REDIS_DATABASES=8 \
    -e PG_REDIS_UNLOGGED=on \
    -e PG_REDIS_CACHE_ENABLED=true \
    -e PG_REDIS_CACHE_CAPACITY=2048 \
    -e PG_REDIS_CACHE_MAX_BYTES=8388608 \
    -e PG_REDIS_CACHE_TTL_MS=750 \
    -e PG_REDIS_EVICTION_INTERVAL_MS=2500 \
    -e PG_REDIS_EVICTION_MAX_BATCHES=6 \
    -e PG_REDIS_DISPOSABLE_DB=2 \
    -e "PG_REDIS_DISPOSABLE_PREFIX=${SPECIAL_PREFIX}" \
    -e PG_REDIS_DISPOSABLE_MAX_KEYS=100 \
    -e PG_REDIS_LUA_TIME_LIMIT_MS=1500 \
    -e PG_REDIS_MAX_CLIENTS=250 \
    -e PG_REDIS_MAX_FRAME_BYTES=1048576 \
    -e PG_REDIS_PUBSUB_QUEUE_SIZE=512 \
    -e PG_REDIS_TLS_PORT=0 \
    -e PG_REDIS_TLS_CERT_FILE=/etc/pg_redis/not-read-by-entrypoint.crt \
    -e PG_REDIS_TLS_AUTH_CLIENTS=no \
    "$IMAGE")"
CONTAINERS+=("$cid2")
wait_ready "$cid2" 6399

expect "$(sql "$cid2" "SHOW pg_redis.bind_address;")" "127.0.0.1" "bind_address"
expect "$(sql "$cid2" "SHOW pg_redis.port;")" "6399" "port"
expect "$(sql "$cid2" "SHOW pg_redis.databases;")" "8" "databases"
expect "$(sql "$cid2" "SHOW pg_redis.unlogged;")" "on" "unlogged"
expect "$(sql "$cid2" "SHOW pg_redis.cache_enabled;")" "on" "cache_enabled"
expect "$(sql "$cid2" "SHOW pg_redis.cache_capacity;")" "2048" "cache_capacity"
expect "$(sql "$cid2" "SHOW pg_redis.cache_max_bytes;")" "8388608" "cache_max_bytes"
expect "$(sql "$cid2" "SHOW pg_redis.cache_ttl_ms;")" "750" "cache_ttl_ms"
expect "$(sql "$cid2" "SHOW pg_redis.eviction_interval_ms;")" "2500" "eviction_interval_ms"
expect "$(sql "$cid2" "SHOW pg_redis.eviction_max_batches;")" "6" "eviction_max_batches"
expect "$(sql "$cid2" "SHOW pg_redis.disposable_db;")" "2" "disposable_db"
expect "$(sql "$cid2" "SHOW pg_redis.disposable_prefix;")" "$SPECIAL_PREFIX" "disposable_prefix escaping"
expect "$(sql "$cid2" "SHOW pg_redis.disposable_max_keys;")" "100" "disposable_max_keys"
expect "$(sql "$cid2" "SHOW pg_redis.lua_time_limit_ms;")" "1500" "lua_time_limit_ms"
expect "$(sql "$cid2" "SHOW pg_redis.max_clients;")" "250" "max_clients"
expect "$(sql "$cid2" "SHOW pg_redis.max_frame_bytes;")" "1048576" "max_frame_bytes"
expect "$(sql "$cid2" "SHOW pg_redis.pubsub_queue_size;")" "512" "pubsub_queue_size"
expect "$(sql "$cid2" "SHOW pg_redis.tls_cert_file;")" "/etc/pg_redis/not-read-by-entrypoint.crt" "tls_cert_file direct path"
expect "$(sql "$cid2" "SHOW pg_redis.tls_auth_clients;")" "no" "tls_auth_clients"

INFO_OUT="$(docker exec "$cid2" redis-cli -h 127.0.0.1 -p 6399 INFO | tr -d '\r')"
grep -qx "l1_cache_budget_bytes:8388608" <<< "$INFO_OUT"
grep -qx "disposable_policy:volatile-ttl" <<< "$INFO_OUT"
grep -qx "disposable_db:2" <<< "$INFO_OUT"
grep -qx "disposable_max_keys:100" <<< "$INFO_OUT"

# Verify PG_REDIS_* env vars were scrubbed before exec postgres.
ENV2="$(docker exec -u postgres "$cid2" sh -ec 'tr "\0" "\n" < /proc/1/environ')"
[[ "$ENV2" == *PGDATA=* ]] || { echo "FAIL: could not read postgres /proc/1/environ" >&2; exit 1; }
if grep -q '^PG_REDIS_' <<< "$ENV2"; then
    echo "FAIL: PG_REDIS_* environment variables leaked into postgres /proc/1/environ" >&2
    exit 1
fi
docker rm -f "$cid2" >/dev/null 2>&1 || true
echo "  [PASS] All PG_REDIS_* GUCs, special-char escaping, tls_cert_file path, and env scrubbing verified."

echo "============================================================"
echo " 3. PG_REDIS_REQUIREPASS_FILE secret handling (CRLF + quotes)"
echo "============================================================"
SECRET_PASS=$'p@ss\'w\\ord\\n#1'
printf '%s\r\n' "$SECRET_PASS" > "$TMP_DIR/requirepass.secret"
chmod 644 "$TMP_DIR/requirepass.secret"

cid3="$(docker run -d --network none \
    -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_REQUIREPASS_FILE=/run/secrets/requirepass \
    -v "${TMP_DIR}/requirepass.secret:/run/secrets/requirepass:ro" \
    "$IMAGE")"
CONTAINERS+=("$cid3")
wait_ready "$cid3" 6379 "$SECRET_PASS"

NOAUTH_OUT="$(docker exec "$cid3" redis-cli -h 127.0.0.1 -p 6379 PING 2>&1 || true)"
if [[ "$NOAUTH_OUT" != *"NOAUTH"* ]]; then
    echo "FAIL: Expected NOAUTH without password, got: ${NOAUTH_OUT}" >&2
    exit 1
fi
expect "$(docker exec "$cid3" redis-cli -h 127.0.0.1 -p 6379 -a "$SECRET_PASS" --no-auth-warning PING)" "PONG" "AUTH via REQUIREPASS_FILE"
expect "$(docker exec "$cid3" stat -c '%a' /run/postgresql/pg_redis.conf)" "600" "secret pg_redis.conf mode"

CMDLINE3="$(docker exec "$cid3" sh -ec 'tr "\0" " " < /proc/1/cmdline')"
[[ "$CMDLINE3" == *postgres* ]] || { echo "FAIL: could not read /proc/1/cmdline" >&2; exit 1; }
if grep -Fq "p@ss" <<< "$CMDLINE3"; then
    echo "FAIL: requirepass secret appeared in /proc/1/cmdline!" >&2
    exit 1
fi
ENV3="$(docker exec -u postgres "$cid3" sh -ec 'tr "\0" "\n" < /proc/1/environ')"
[[ "$ENV3" == *PGDATA=* ]] || { echo "FAIL: could not read postgres /proc/1/environ" >&2; exit 1; }
if grep -Fq "p@ss" <<< "$ENV3"; then
    echo "FAIL: requirepass secret appeared in /proc/1/environ!" >&2
    exit 1
fi
docker rm -f "$cid3" >/dev/null 2>&1 || true
echo "  [PASS] PG_REDIS_REQUIREPASS_FILE auth, 0600 permissions, and zero env/ps leakage verified."

echo "============================================================"
echo " 4. Precedence: CLI -c flags override PG_REDIS_* env vars"
echo "============================================================"
cid4="$(docker run -d --network none \
    -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_PORT=6399 \
    -e PG_REDIS_DATABASES=8 \
    "$IMAGE" \
    postgres -c pg_redis.port=6401)"
CONTAINERS+=("$cid4")
wait_ready "$cid4" 6401

expect "$(sql "$cid4" "SHOW pg_redis.port;")" "6401" "CLI -c overrides PG_REDIS_PORT"
expect "$(sql "$cid4" "SHOW pg_redis.databases;")" "8" "non-overridden PG_REDIS_DATABASES preserved"
expect "$(sql "$cid4" "SHOW shared_preload_libraries;")" "pg_redis_core" "preload preserved without explicit -c"
docker rm -f "$cid4" >/dev/null 2>&1 || true
echo "  [PASS] CLI -c precedence over PG_REDIS_* verified."

echo "============================================================"
echo " 5. Persisted PGDATA restart + ALTER SYSTEM precedence"
echo "============================================================"
docker volume create "$VOL_NAME" >/dev/null

cid5a="$(docker run -d --network none \
    -v "${VOL_NAME}:/var/lib/postgresql/data" \
    -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_PORT=6391 \
    -e PG_REDIS_CACHE_TTL_MS=900 \
    "$IMAGE")"
CONTAINERS+=("$cid5a")
wait_ready "$cid5a" 6391

expect "$(sql "$cid5a" "SHOW pg_redis.port;")" "6391" "initial persisted port"
expect "$(sql "$cid5a" "SHOW pg_redis.cache_ttl_ms;")" "900" "initial persisted cache_ttl_ms"
expect "$(docker exec "$cid5a" redis-cli -h 127.0.0.1 -p 6391 SET persisted hello)" "OK" "write persisted key"
sql "$cid5a" "ALTER SYSTEM SET pg_redis.cache_ttl_ms = 1234;" >/dev/null
docker stop "$cid5a" >/dev/null
docker rm -f "$cid5a" >/dev/null

cid5b="$(docker run -d --network none \
    -v "${VOL_NAME}:/var/lib/postgresql/data" \
    -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_PORT=6392 \
    -e PG_REDIS_CACHE_TTL_MS=777 \
    "$IMAGE")"
CONTAINERS+=("$cid5b")
wait_ready "$cid5b" 6392

expect "$(sql "$cid5b" "SHOW pg_redis.port;")" "6392" "updated PG_REDIS_PORT after restart"
expect "$(docker exec "$cid5b" redis-cli -h 127.0.0.1 -p 6392 GET persisted)" "hello" "persisted key intact"
expect "$(sql "$cid5b" "SHOW pg_redis.cache_ttl_ms;")" "1234" "ALTER SYSTEM beats PG_REDIS_* env"
expect "$(docker exec "$cid5b" grep -Fc "include_if_exists = '/run/postgresql/pg_redis.conf'" /var/lib/postgresql/data/postgresql.conf)" "1" "idempotent include_if_exists line"
docker rm -f "$cid5b" >/dev/null 2>&1 || true
echo "  [PASS] Persisted PGDATA restart & ALTER SYSTEM precedence verified."

echo "============================================================"
echo " 6. Fail-fast validation on typos, conflicts, and bad inputs"
echo "============================================================"
assert_fails_with() {
    local desc="$1"
    local pattern="$2"
    shift 2
    local out rc=0
    out="$("$@" 2>&1)" || rc=$?
    if [ "$rc" -eq 0 ]; then
        echo "FAIL [${desc}]: expected non-zero exit, got 0. Output: ${out}" >&2
        exit 1
    fi
    if ! grep -Fq "$pattern" <<< "$out"; then
        echo "FAIL [${desc}]: expected output to contain <${pattern}>, got: ${out}" >&2
        exit 1
    fi
    echo "  [PASS] ${desc}"
}

assert_fails_with "unknown PG_REDIS_* typo" "unknown environment variable 'PG_REDIS_CHACE_CAPACITY'" \
    docker run --rm --network none -e POSTGRES_PASSWORD=test -e PG_REDIS_CHACE_CAPACITY=5000 "$IMAGE"

assert_fails_with "mutually exclusive VAR and VAR_FILE" "mutually exclusive" \
    docker run --rm --network none -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_REQUIREPASS=inline \
    -e PG_REDIS_REQUIREPASS_FILE=/run/secrets/requirepass \
    -v "${TMP_DIR}/requirepass.secret:/run/secrets/requirepass:ro" \
    "$IMAGE"

assert_fails_with "missing *_FILE path" "does not exist" \
    docker run --rm --network none -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_REQUIREPASS_FILE=/does/not/exist "$IMAGE"

printf 'line1\nline2\n' > "$TMP_DIR/multiline.secret"
chmod 644 "$TMP_DIR/multiline.secret"
assert_fails_with "multi-line *_FILE rejected" "multiple lines" \
    docker run --rm --network none -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_REQUIREPASS_FILE=/run/secrets/multi \
    -v "${TMP_DIR}/multiline.secret:/run/secrets/multi:ro" \
    "$IMAGE"

printf 'line1\nline2' > "$TMP_DIR/embedded_nl.secret"
chmod 644 "$TMP_DIR/embedded_nl.secret"
assert_fails_with "embedded newline *_FILE rejected" "embedded newline" \
    docker run --rm --network none -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_REQUIREPASS_FILE=/run/secrets/emb \
    -v "${TMP_DIR}/embedded_nl.secret:/run/secrets/emb:ro" \
    "$IMAGE"

printf 'abc\0def' > "$TMP_DIR/nul.secret"
chmod 644 "$TMP_DIR/nul.secret"
assert_fails_with "NUL byte *_FILE rejected" "NUL bytes" \
    docker run --rm --network none -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_REQUIREPASS_FILE=/run/secrets/nul \
    -v "${TMP_DIR}/nul.secret:/run/secrets/nul:ro" \
    "$IMAGE"

assert_fails_with "embedded newline in direct env rejected" "newline or carriage return" \
    docker run --rm --network none -e POSTGRES_PASSWORD=test \
    -e $'PG_REDIS_DISPOSABLE_PREFIX=foo\nbar' "$IMAGE"

assert_fails_with "invalid integer rejected" "must be an integer" \
    docker run --rm --network none -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_PORT=notanumber "$IMAGE"

assert_fails_with "invalid boolean rejected" "must be a boolean" \
    docker run --rm --network none -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_UNLOGGED=maybe "$IMAGE"

echo "============================================================"
echo " 7. Non-root (--user postgres) startup with PG_REDIS_* env"
echo "============================================================"
cid7="$(docker run -d --network none --user postgres \
    -e POSTGRES_PASSWORD=test \
    -e PG_REDIS_PORT=6397 \
    "$IMAGE")"
CONTAINERS+=("$cid7")
wait_ready "$cid7" 6397
expect "$(sql "$cid7" "SHOW pg_redis.port;")" "6397" "non-root PG_REDIS_PORT"
expect "$(docker exec "$cid7" stat -c '%a' /run/postgresql/pg_redis.conf)" "600" "non-root pg_redis.conf mode"
docker rm -f "$cid7" >/dev/null 2>&1 || true
echo "  [PASS] Non-root (--user postgres) startup verified."

echo "============================================================"
echo " 8. Non-server & --version command passthrough"
echo "============================================================"
docker run --rm --network none "$IMAGE" psql --version | grep -q "psql (PostgreSQL) ${PG_MAJOR}\."
docker run --rm --network none "$IMAGE" postgres --version | grep -q "postgres (PostgreSQL) ${PG_MAJOR}\."
docker run --rm --network none "$IMAGE" --version | grep -q "postgres (PostgreSQL) ${PG_MAJOR}\."
echo "  [PASS] Non-server & --version passthrough verified."

echo "============================================================"
echo " ALL POSTGRESQL ${PG_MAJOR} DOCKER ENV CONFIG TESTS PASSED!"
echo "============================================================"
