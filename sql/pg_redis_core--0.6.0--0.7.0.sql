-- Upgrade script from pg_redis_core 0.6.0 to 0.7.0
-- Cache management improvements: read-only CONFIG enforcement, weighted L1 byte budget,
-- adaptive TTL cleanup bursts, transaction-safe L1 rollback, pgstat autovacuum flushing,
-- and opt-in volatile-TTL disposable string quotas. No catalog table schema changes required.
SELECT 1;
