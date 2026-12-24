# Changelog

All notable changes to `pg_redis_core` are documented in this file.

## [0.7.0] - 2026-12-24

### Added
- **Weighted L1 Cache Byte Budget & Automatic Expiration (`src/cache.rs`, `src/cache/budget.rs`):**
  - Added `pg_redis.cache_max_bytes` (default `67108864` / 64 MiB; `0` disables L1) enforced alongside `pg_redis.cache_capacity` (`10000`) via a Moka weigher that accounts for key/value bytes, inline Rust structs, and approximate 160-byte per-entry Moka overhead.
  - Skips oversized values (invalidating stale entries when an existing key is overwritten with an oversized value), copies cached payloads into standalone `Bytes` buffers so cached entries cannot pin larger RESP read frames, and implements custom Moka `Expiry` (`Deadline`) + periodic `run_pending_tasks()` reclamation.
  - Exposed L1 memory and expiration telemetry in `INFO`: `l1_cache_budget_bytes`, `l1_cache_weighted_bytes`, `l1_cache_oversized_skips`, `ttl_sweeps`, `ttl_sweep_errors`, `ttl_last_sweep_us`, `ttl_expired_strings`, `ttl_expired_collections`, `ttl_string_backlog_ms`, and `ttl_collection_backlog_ms`.
- **Adaptive Bounded TTL Cleanup (`src/maintenance.rs`, `src/storage.rs`, `src/worker.rs`):**
  - Added `pg_redis.eviction_max_batches` (default `4`, range `1`–`16`, `SIGHUP`) to run bounded catch-up expiry passes spaced `100 ms` apart whenever `expiry_lag()` detects remaining overdue rows (raising sustained cleanup from `200 keys/s` to `800 keys/s` while yielding cooperatively to RESP traffic).
- **Opt-In Volatile-TTL Quota for Disposable Strings (`pg_redis.disposable_*`):**
  - Added strictly opt-in early eviction requiring all three Postmaster GUCs together: `pg_redis.disposable_db` (nonzero DB `1..databases-1`), `pg_redis.disposable_prefix` (non-blank literal case-sensitive prefix), and `pg_redis.disposable_max_keys` (`> 0`).
  - Trims up to `1,000` excess live expiring strings per regular sweep (shortest remaining TTL first via `FOR UPDATE SKIP LOCKED`), invalidates trimmed L1 entries only after PostgreSQL commit succeeds, preserves `noeviction` as the global default (protecting BullMQ queues, locks, DB 0, non-expiring strings, and collections), and reports `disposable_policy`, `disposable_db`, `disposable_max_keys`, and `disposable_evicted_keys` in `INFO`.
- **Docker Environment Variable & Secret File Configuration (`docker/pg-redis-entrypoint.sh`, `docker/init-conf.sh`, `docker/Dockerfile`):**
  - Added a Docker entrypoint bridge translating all 24 `pg_redis.*` GUCs (`PG_REDIS_<UPPER_NAME>` and `<VAR>_FILE`, such as `PG_REDIS_REQUIREPASS_FILE`) into a mode-`0600` `/run/postgresql/pg_redis.conf` included from `$PGDATA/postgresql.conf` while keeping PostgreSQL GUCs as the single source of truth (`CLI -c` > `ALTER SYSTEM` > `PG_REDIS_*` > defaults).
  - Fails fast on unknown `PG_REDIS_*` typos, conflicting `VAR`/`VAR_FILE` pairs, unreadable/multi-line/NUL secret files, and invalid types; properly escapes PostgreSQL `guc-file.l` string literals; works across persisted `$PGDATA` restarts and `--user postgres`; and scrubs `PG_REDIS_*` from the `postgres` process environment before `exec`.
- **Tests, Churn Benchmark & Upgrade Script:**
  - Added `sql/pg_redis_core--0.6.0--0.7.0.sql`.
  - Added `tests/test_cache_expiry.sh`, `tests/test_docker_env_config.sh` (both wired into `tests/run_all_tests.sh` for PG 15 & PG 16), and `tests/bench_expiry.sh` with measured PG 16 baseline-vs-adaptive churn benchmarks documented in `docs/architecture/performance.md`.

### Fixed
- **Read-Only `CONFIG` Correctness (`src/commands/server.rs`):** Rejected unsupported `CONFIG` writes (`CONFIG SET`, `CONFIG RESETSTAT`, etc.) with `-ERR only CONFIG GET is supported; configure pg_redis via PostgreSQL` instead of silently returning `+OK`, enforced arity checks, and supported multiple deduplicated glob patterns in `CONFIG GET`.
- **Transaction-Safe L1 Cache Consistency (`src/storage.rs`, `src/commands/mod.rs`, `src/worker.rs`):** Added `storage::run_worker_transaction` (`PgTryBuilder::catch_others` + `AbortCurrentTransaction()`) so PostgreSQL errors cleanly abort without killing the worker or housekeeping loop and immediately clear L1 so uncommitted writes from aborted `MULTI`/`EXEC` or pipelined batches are never served.
- **Autovacuum & Autoanalyze Visibility (`src/worker.rs`):** Periodically calls `pgstat_report_stat(false)` in the background worker so PostgreSQL `autovacuum` and `autoanalyze` track `n_tup_ins`/`n_tup_upd`/`n_tup_del`/`n_dead_tup` from RESP traffic and TTL sweeps.
- **L1 Miss & TTL Accounting (`src/cache.rs`, `src/commands/strings.rs`):** Fixed double-counting of L1 cache misses on the in-memory `GET` fast path, handled `ttl_secs <= 0` safely in `get_from_db`, and subtracted SPI elapsed time from cached TTLs.

## [0.6.0] - 2026-11-24

### Added
- **Multiple Logical Redis Databases (`SELECT 0..N-1`, `pg_redis.databases`):**
  - Added `pg_redis.databases` GUC (default `16`, range `1`–`1024`, `SIGHUP`) matching standard Redis behavior so clients like `ioredis`, `BullMQ`, `redis-py`, `go-redis/v9`, and `Jedis` can connect to numbered databases (`redis://host:6379/1`, `SELECT 2`, etc.).
  - Added `db SMALLINT NOT NULL DEFAULT 0` column and composite `(db, ...)` primary keys/indexes across all 7 catalog tables (`pg_redis_strings`, `pg_redis_key_expiry`, `pg_redis_hashes`, `pg_redis_lists`, `pg_redis_zsets`, `pg_redis_sets`, `pg_redis_streams`) while keeping SQL inspection clean (`WHERE db = 0`) and preserving all existing DB `0` rows.
  - Scoped L1 hot-key cache (`L1Cache`), blocking `KeyNotifier` wakeups (`BZPOPMIN`, `BLPOP`, `XREAD BLOCK`), Lua 5.1 `EVAL`/`EVALSHA`, universal TTL eviction, `DBSIZE`, `KEYS`, `SCAN`, and all 6 data types per `(db, key)`. Pub/Sub remains global across databases (matching real Redis).
  - Updated `FLUSHDB [ASYNC|SYNC]` to clear only the currently selected database while `FLUSHALL [ASYNC|SYNC]` clears all databases.
  - Added `MOVE key db` (atomically moving keys + TTL without overwriting destination keys) and `SWAPDB index1 index2` (atomically swapping two databases).
  - Exposed `databases` in `INFO # Server` and dynamic `CONFIG GET databases`.
- **Upgrade Script & Tests:**
  - Added `sql/pg_redis_core--0.5.0--0.6.0.sql` (plus startup `ensure_schema()` safety-net migration) to cleanly migrate pre-0.6.0 tables with zero data loss.
  - Added `tests/clients/pubsub/test_multidb.mjs` (wired into `tests/run_all_tests.sh`) and `pg_test_multi_database_isolation_and_ops` in `src/lib.rs`.

## [0.5.0] - 2026-11-24

### Added
- **Optional Native TLS (`rediss://`) & mTLS (`src/tls.rs`, `src/worker.rs`, `src/config.rs`):**
  - Strictly **opt-in** via `pg_redis.tls_port` (default `0`, disabled) so plain non-TLS TCP on port `6379` continues working unchanged by default.
  - Supports all three deployment modes:
    1. **Plain TCP only (default):** `pg_redis.port = 6379`, `pg_redis.tls_port = 0`.
    2. **Dual-port (Plain TCP + TLS simultaneously):** `pg_redis.port = 6379`, `pg_redis.tls_port = 6380` with `pg_redis.tls_cert_file` and `pg_redis.tls_key_file`.
    3. **TLS-only (Encrypted only):** `pg_redis.port = 0`, `pg_redis.tls_port = 6380` (mirrors Redis `port 0` + `tls-port`).
  - Optional **mutual TLS (mTLS)** client certificate authentication via `pg_redis.tls_ca_cert_file` and `pg_redis.tls_auth_clients` (`no` | `optional` | `yes`).
  - Built on pure-Rust `tokio-rustls` + `ring` (TLS 1.2 & TLS 1.3) to avoid OpenSSL/`libssl` symbol conflicts with PostgreSQL, with non-blocking 10-second handshake timeouts so stalled handshakes never affect other clients.
  - **Live Certificate Hot-Reload on `SIGHUP`:** `SELECT pg_reload_conf();` reloads `pg_redis.tls_cert_file`, `pg_redis.tls_key_file`, `pg_redis.tls_ca_cert_file`, and `pg_redis.tls_auth_clients` without restarting PostgreSQL (keeping the previous working configuration on reload error).
  - Exposed `tls_port` in `INFO # Server` and `tls-port` / `tls-auth-clients` in `CONFIG GET`.
- **Upgrade Script & E2E Tests:**
  - Added `sql/pg_redis_core--0.4.1--0.5.0.sql`.
  - Added `tests/test_v050_tls.sh` and `tests/clients/pubsub/test_tls.mjs` verifying dual-port mode (`ioredis` + `redis-cli --tls`, cross-transport Pub/Sub, `BZPOPMIN` over TLS, plaintext rejection on TLS port), TLS-only + mTLS enforcement, and live `SIGHUP` certificate hot-reload, plus `#[pg_test]` opt-in default checks.

## [0.4.1] - 2026-11-23

### Fixed
- **CI / Pub/Sub Test Reliability:** Awaited `ioredis` `ready` state on all Pub/Sub subscriber clients in `tests/clients/pubsub/test_pubsub.mjs` before calling `subscribe()` / `psubscribe()`, eliminating an intermittent `ioredis@5.11.1` `readyCheck` (`INFO`) vs. RESP2 subscribed-mode race.
- **Upgrade Script:** Added `sql/pg_redis_core--0.4.0--0.4.1.sql`.

## [0.4.0] - 2026-11-23

### Security & Stability
- **Sandboxed Lua 5.1 VM (`src/lua.rs`):** Restricted `mlua` to safe standard libraries (`table`, `string`, `math`) and stripped `os`, `io`, `package`, `debug`, `dofile`, `loadfile`, `collectgarbage`, `module`, and `require`. Added configurable instruction-hook execution timeout (`pg_redis.lua_time_limit_ms`, default `5000` ms) to prevent runaway scripts from stalling the background worker.
- **Real `AUTH` & `HELLO ... AUTH` Enforcement (`pg_redis.requirepass`):** Added `SUPERUSER_ONLY` GUC `pg_redis.requirepass` with constant-time password verification supporting both `AUTH <pass>` and `AUTH default <pass>` as well as `HELLO <proto> AUTH default <pass>`, returning `NOAUTH` / `WRONGPASS` when configured.
- **Connection & Memory Safeguards:** Added `pg_redis.max_clients` (default `1000`), `pg_redis.max_frame_bytes` (default `64 MiB`), and bounded per-subscriber Pub/Sub queues (`pg_redis.pubsub_queue_size`, default `4096`) with automatic slow-consumer eviction.

### Added
- **Universal Key Expiration (`pg_redis_key_expiry`):** Extended `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST`, and background TTL eviction to work across **all 6 data types** (Strings, Hashes, Lists, Sorted Sets, Sets, and Streams), added Redis 7 `NX` / `XX` / `GT` / `LT` flags, and added `EXPIRETIME` / `PEXPIRETIME`.
- **Collection Scans & Session Helpers:** Added `HSCAN` (including `MATCH`, `COUNT`, `NOVALUES`), `SSCAN`, `ZSCAN`, fixed `SCAN ... TYPE <type>` filtering, and added `GETEX` (`EX`, `PX`, `EXAT`, `PXAT`, `PERSIST`) for rolling session TTLs (`connect-redis`) and BullMQ `FlowProducer` / dependency pagination.
- **Multi-Client Registry (`src/clients.rs`):** Upgraded `CLIENT LIST` (with `TYPE` / `ID` filters), `CLIENT INFO`, `CLIENT KILL` (`ID` / `ADDR`), and `INFO` `# Clients` (`connected_clients`, `maxclients`) across all active TCP connections so BullMQ `queue.getWorkers()` and `queue.getQueueEvents()` report live workers.
- **Pattern Pub/Sub (`src/pubsub.rs`):** Added `PSUBSCRIBE`, `PUNSUBSCRIBE`, `pmessage` push delivery, and live `PUBSUB NUMPAT` counts over the in-process `PubSubHub`.
- **Upgrade Script:** Added `sql/pg_redis_core--0.3.0--0.4.0.sql` creating `pg_redis_key_expiry`.

## [0.3.0] - 2026-11-22

### Added
- **Redis Pub/Sub (`src/pubsub.rs`) for Medusa 2.22.7 workflow notifications (`ioredis 5.11.1`):**
  - Named-channel `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBSUB CHANNELS [pattern]`, `PUBSUB NUMSUB [ch ...]`, `PUBSUB NUMPAT`, and `RESET`.
  - Exact Redis wire acknowledgements (`["subscribe", ch, count]`, `["unsubscribe", ch, remaining]`, `["unsubscribe", null, 0]`, `["message", ch, payload]`), RESP3 Push frames (`>N`), idempotent duplicate subscriptions, multi-channel subscriptions, single-channel and zero-arg unsubscribe-all, and exact `PUBLISH` live recipient counts.
  - Strict RESP2 subscribed-mode enforcement (allowing `SUBSCRIBE`, `UNSUBSCRIBE`, `PING` returning `["pong", msg]`, `QUIT`, and `RESET`) while permitting concurrent commands in RESP3.
  - Zero-copy in-process `PubSubHub` over per-connection Tokio `mpsc::unbounded_channel` on the single-threaded background worker `LocalSet`: zero PostgreSQL SPI overhead, arbitrary binary-safe payloads exceeding PostgreSQL's 8 KB `NOTIFY` limit (verified at 32 KB+), strict FIFO ordering, idle subscribers never block other clients or BullMQ workers, and RAII `PubSubClientGuard` cleanup on disconnect.
  - Support for `redis.call('PUBLISH', ...)` inside Lua 5.1 scripts and `PUBLISH` inside `MULTI`/`EXEC` transactions.
- **PostgreSQL 16 Build & Release Matrix:**
  - Parameterized `docker/Dockerfile` with `ARG PG_MAJOR=15` supporting both PostgreSQL 15 and PostgreSQL 16 (`cargo pgrx package --features pg15|pg16`).
  - Expanded `.github/workflows/release.yml` to build, smoke-test, and publish prebuilt extension binaries and multi-arch GHCR images for `pg15-linux-amd64`, `pg15-linux-arm64`, `pg16-linux-amd64`, and `pg16-linux-arm64`.
  - Added PostgreSQL extension upgrade script `sql/pg_redis_core--0.2.0--0.3.0.sql`.
- **End-to-End Test Suites:**
  - Added `tests/clients/pubsub/` pinning `ioredis@5.11.1` and `bullmq@5.13.0` covering all Pub/Sub edge cases, idle concurrency, disconnect/reconnect/resubscribe, 100-message FIFO ordering, binary safety, and 32 KB+ payloads.
  - Added `tests/test_solar_nest_isolation.sh` verifying `pg_redis.database=solar_nest_redis` isolation from application database `solar_nest` alongside Pub/Sub + BullMQ 5.13.0 on both PostgreSQL 15 and PostgreSQL 16.

## [0.2.0] - 2026-11-22

### Added
- **Embedded Lua 5.1 Scripting (`mlua` vendored Lua 5.1):**
  - `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`, `SCRIPT LOAD`, `SCRIPT EXISTS`, `SCRIPT FLUSH` with SHA1-cached compiled Lua functions and exact `NOSCRIPT` errors for `ioredis`.
  - Full Redis Lua sandbox globals: binary-safe `KEYS`/`ARGV`, `redis.call`, `redis.pcall`, `redis.status_reply`, `redis.error_reply`, `redis.sha1hex`, `redis.log`, `cjson`, `cmsgpack` (`rmpv`), and `bit`.
  - Exact Redis Lua ↔ RESP conversions executing atomically inside the active PostgreSQL SPI transaction.
- **Redis Streams (`pg_redis_streams`):**
  - `XADD` (monotonic `*`, `<ms>-*`, `<ms>-<seq>`, `NOMKSTREAM`, `MAXLEN [~|=]`, `MINID`), `XTRIM`, `XLEN`, `XRANGE`, `XREVRANGE`, `XDEL`, and `XREAD [COUNT] [BLOCK] STREAMS` (including `$` cursors).
- **Cooperative Blocking Operations (`KeyNotifier`):**
  - Async non-polling `BZPOPMIN`, `BZPOPMAX`, `BLPOP`, `BRPOP`, and `XREAD BLOCK` woken immediately after PostgreSQL transaction commits.
- **Redis Sets (`pg_redis_sets`):**
  - `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SPOP`.
- **BullMQ 5.13.0 / Medusa Command Parity:**
  - Added `ZPOPMIN`, `ZPOPMAX`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `LTRIM`, `LPOS`, `RPOPLPUSH`, `LMOVE`, `RENAME`, and `maxmemory_policy:noeviction` in `INFO` and `CONFIG GET`.
  - Added PostgreSQL extension upgrade script `sql/pg_redis_core--0.1.0--0.2.0.sql`.
  - Added end-to-end Dockerized `bullmq@5.13.0` integration suite (`tests/clients/bullmq`).

## [0.1.0] - 2026-11-22

### Added
- Initial `pgrx` 0.11 PostgreSQL 15+ extension embedding a single-threaded Tokio RESP2/RESP3 TCP listener (`0.0.0.0:6379`).
- Catalog tables with `fillfactor = 80`: `pg_redis_strings`, `pg_redis_hashes`, `pg_redis_lists`, `pg_redis_zsets`.
- `SPI_keepplan` prepared statement cache, pipelined transaction batching, `MULTI`/`EXEC`/`DISCARD`, in-process `moka` L1 hot-key cache, optional `UNLOGGED` WAL bypass, and `ctid`-batched TTL eviction.
- Multi-language Dockerized verification suites (Python `FastAPI` + `redis-py`, Kotlin `Jedis`, Go `go-redis/v9`, raw TCP RESP, and `cargo pgrx test`/`run pg15`) plus MkDocs Material documentation.
