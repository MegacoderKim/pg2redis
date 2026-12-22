# Performance & Benchmarks

`pg_redis_core` implements all six architectural optimizations specified in the RFC to close the gap between disk-backed relational storage and in-memory Redis.

## Optimization Layers

### 1. In-Process L1 Hot-Key Cache (`moka`)
Hot string keys are cached directly inside the background worker process using `moka::sync::Cache`:

- **Sub-Millisecond Hot Reads:** L1 hits return straight from worker memory without opening a PostgreSQL transaction or invoking SPI.
- **Exact TTL Tracking:** Each entry expires at the earlier of its key deadline and the `pg_redis.cache_ttl_ms` revalidation deadline.
- **Write-Through Consistency:** All RESP writes (`SET`, `INCR`, `DECR`, `APPEND`, `EXPIRE`, `PERSIST`, `DEL`, `FLUSHDB`) persist to PostgreSQL first and immediately update or invalidate the L1 entry.

### 2. SPI Prepared Statement Caching (`SPI_keepplan`)
On startup, the background worker pre-prepares high-frequency statements (`GET`, `SET`, `SET` with TTL, `SET KEEPTTL`, `HGET`, `HGETALL`, `HSET`, `ZSCORE`, and TTL eviction) via `SpiClient::prepare(...).keep()`. Retaining plans across transactions eliminates repeated SQL parsing, analysis, and planning overhead.

### 3. Pipelining & Frame Batching
When a client pipelines bursts of commands over a single socket, the Tokio connection handler drains all complete frames currently buffered in `BytesMut` and executes the entire DB-touching batch inside **one** `BackgroundWorker::transaction` block, amortizing transaction commit overhead across the batch.

### 4. Heap-Only Tuple (HOT) Updates
A fillfactor of 80 leaves room for HOT updates when the new row fits on the same page and indexed values stay unchanged. Refreshing an indexed expiration timestamp still requires index work. Vacuum can make dead space reusable after cleanup commits. It cannot remove overdue rows that the worker has yet to delete.

### 5. Optional WAL Bypass (`UNLOGGED` Tables)
For pure caching workloads where crash-recovery durability is unnecessary, flip all seven tables to `UNLOGGED` to bypass PostgreSQL Write-Ahead Logging (WAL):

```sql
SELECT pg_redis_set_unlogged(true);
```

Or configure `pg_redis.unlogged = on` in `postgresql.conf`.

### 6. Automated `ctid`-Batched Universal TTL Eviction
One transaction selects up to 1,000 overdue strings and 1,000 collection keys, oldest first across databases. A collection can have many members. The worker skips locked expiry rows and samples the age of the oldest remaining overdue key in each table. A positive age triggers another pass after 100 ms, up to `pg_redis.eviction_max_batches` transactions per burst. The normal interval resumes after a burst, an empty backlog or an error. The SQL helper always runs one pass.

The L1 budget is separate. The worker charges each item for at least one slot (byte budget divided by entry count, rounded down), or the size of its key, value, inline Rust structs, and an approximate 160-byte Moka per-entry metadata overhead if larger. Moka enforces this asynchronously (`INFO` runs pending tasks before reporting counts). The weighted size can temporarily exceed the effective budget between maintenance ticks and excludes allocator fragmentation, PostgreSQL shared buffers, and client connection memory. Oversized values remain readable from PostgreSQL. Reloading configuration or rolling back an aborted PostgreSQL transaction clears L1 immediately so uncommitted writes are never served.

Inspect `l1_cache_weighted_bytes`, `l1_cache_budget_bytes`, `l1_cache_oversized_skips`, `ttl_sweeps`, `ttl_sweep_errors`, `ttl_last_sweep_us`, `ttl_expired_strings`, `ttl_expired_collections`, `ttl_string_backlog_ms` and `ttl_collection_backlog_ms` with RESP `INFO`. Ages refer to the last successful sample. Check the sweep counter before interpreting zero. Manual SQL cleanup does not update worker counters.

Run `bash tests/bench_expiry.sh 16 120 > churn.csv` on an idle machine with Docker. Each isolated case inserts 512-byte values with one-second lifetimes at a target 100, 250 or 500 writes/s while probing concurrent `GET` requests (seeded hot + cold keys) across bursts of 1 and 4. The CSV records actual write throughput, expiration backlog (`overdue_rows`, `oldest_ms`), sweep telemetry, dead tuples, heap and index sizes, autovacuum count, cumulative WAL bytes, worker RSS (`worker_rss_kib`), L1 cache hit/miss ratios, and concurrent `GET` throughput plus `p50`/`p95`/`p99` latency. Compare repeated samples after vacuum before diagnosing bloat.

A simplified manual pass follows.

```sql
-- 1. Evict expired string keys
DELETE FROM pg_redis_strings
WHERE ctid IN (
    SELECT ctid FROM pg_redis_strings
    WHERE expires_at IS NOT NULL AND expires_at <= NOW()
    ORDER BY expires_at LIMIT 1000 FOR UPDATE SKIP LOCKED
);

-- 2. Evict expired non-string keys (hashes, lists, zsets, sets, streams)
--    using pg_redis_key_expiry (LIMIT 1000) and cascade deletes to data tables.
```

### 7. Zero-SPI Pub/Sub & Cooperative Blocking
- **Pub/Sub (`src/pubsub.rs`):** Named-channel and pattern-based Pub/Sub messages are fanned out strictly in worker memory over bounded Tokio channels (`pg_redis.pubsub_queue_size`), avoiding PostgreSQL SPI transactions and bypassing the 8 KB `LISTEN`/`NOTIFY` payload limit.
- **Async Blocking (`src/notify.rs`):** `BZPOPMIN`, `BZPOPMAX`, `BLPOP`, `BRPOP`, and `XREAD BLOCK` suspend cooperatively on per-key `tokio::sync::Notify` handles instead of polling PostgreSQL.

## Measured Docker Benchmark Results

Measured inside the `pg_redis_core:latest` Docker container (`postgres:15-bookworm`, Apple Silicon arm64) using `redis-benchmark -t set,get -n 1000 -c 10 -P 16 -q`:

| Workload | Mode | Throughput | Median Latency (`p50`) |
| --- | --- | --- | --- |
| Pipelined `SET` (`-P 16`, 10 clients) | Logged (ACID durable) | **8,000 req/s** | `17.18 ms` |
| Pipelined `SET` (`-P 16`, 10 clients) | `UNLOGGED` (WAL bypass) | **8,542 req/s** | `9.22 ms` |
| Hot-key `GET` (`-P 16`, 10 clients) | In-process L1 `moka` cache | **504,000 req/s** | `0.27 ms` |

Inspect live client counts and L1 cache hit/miss counters anytime via `redis-cli INFO`:

```text
# Clients
connected_clients:3
maxclients:1000

# Stats
l1_cache_enabled:1
l1_cache_hits:1028
l1_cache_misses:10
l1_cache_invalidations:26
l1_cache_entries:34
```
