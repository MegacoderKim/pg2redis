mod budget;

use budget::Budget;
use bytes::Bytes;
use moka::policy::Expiry;
use moka::sync::Cache;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::config;

type CacheKey = (i16, String);

#[derive(Clone, Debug)]
struct CachedString {
    value: Bytes,
    expires_at: Instant,
}

struct Deadline;

impl Expiry<CacheKey, CachedString> for Deadline {
    fn expire_after_create(
        &self,
        _: &CacheKey,
        value: &CachedString,
        now: Instant,
    ) -> Option<Duration> {
        Some(value.expires_at.saturating_duration_since(now))
    }

    fn expire_after_update(
        &self,
        _: &CacheKey,
        value: &CachedString,
        now: Instant,
        _: Option<Duration>,
    ) -> Option<Duration> {
        Some(value.expires_at.saturating_duration_since(now))
    }
}

#[derive(Debug)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub invalidations: u64,
    pub entry_count: u64,
}

pub struct L1Cache {
    inner: Cache<CacheKey, CachedString>,
    budget: Budget,
    oversized: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    invalidations: AtomicU64,
}

// Approximate per-entry overhead inside Moka (`ValueEntry`, Arcs, hash bucket, timer wheel).
const MOKA_ENTRY_OVERHEAD: usize = 160;

fn charge(key: &str, value: &Bytes) -> u64 {
    key.len()
        .saturating_add(value.len())
        .saturating_add(std::mem::size_of::<(CacheKey, CachedString)>())
        .saturating_add(MOKA_ENTRY_OVERHEAD) as u64
}

impl L1Cache {
    pub fn new(max_capacity: u64) -> Self {
        Self::with_limits(max_capacity, config::cache_max_bytes())
    }

    fn with_limits(entries: u64, bytes: u64) -> Self {
        let budget = Budget::new(entries, bytes);
        let inner = Cache::builder()
            .max_capacity(budget.capacity)
            .weigher(move |k: &CacheKey, v: &CachedString| budget.weight(charge(&k.1, &v.value)))
            .expire_after(Deadline)
            .build();
        Self {
            inner,
            budget,
            oversized: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            invalidations: AtomicU64::new(0),
        }
    }

    pub fn probe(&self, db: i16, key: &str) -> Option<Bytes> {
        if !config::cache_enabled() {
            return None;
        }
        let cache_key = (db, key.to_owned());
        let entry = self.inner.get(&cache_key)?;
        if Instant::now() >= entry.expires_at {
            self.inner.invalidate(&cache_key);
            return None;
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(entry.value)
    }

    pub fn get(&self, db: i16, key: &str) -> Option<Bytes> {
        let value = self.probe(db, key);
        if value.is_none() && config::cache_enabled() {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        value
    }

    pub fn insert(&self, db: i16, key: String, value: Bytes, remaining_ttl: Option<Duration>) {
        if !config::cache_enabled() {
            return;
        }
        let window = Duration::from_millis(config::cache_ttl_ms());
        let lifetime = remaining_ttl.unwrap_or(window).min(window);
        if lifetime.is_zero() || charge(&key, &value) > self.budget.capacity {
            // An oversized replacement must never leave the previous value visible.
            self.invalidate(db, &key);
            if !lifetime.is_zero() {
                self.oversized.fetch_add(1, Ordering::Relaxed);
            }
            return;
        }
        self.inner.insert(
            (db, key),
            CachedString {
                expires_at: Instant::now() + lifetime,
                // A sliced Bytes may otherwise pin a much larger RESP frame.
                value: Bytes::copy_from_slice(&value),
            },
        );
    }

    pub fn maintain(&self) {
        self.inner.run_pending_tasks();
    }

    pub fn memory_info(&self) -> String {
        format!(
            "l1_cache_budget_bytes:{}\r\nl1_cache_weighted_bytes:{}\r\nl1_cache_oversized_skips:{}\r\n",
            self.budget.capacity,
            self.inner.weighted_size(),
            self.oversized.load(Ordering::Relaxed)
        )
    }

    pub fn invalidate(&self, db: i16, key: &str) {
        let cache_key = (db, key.to_string());
        self.inner.invalidate(&cache_key);
        self.invalidations.fetch_add(1, Ordering::Relaxed);
    }

    pub fn clear(&self) {
        self.inner.invalidate_all();
        self.invalidations.fetch_add(1, Ordering::Relaxed);
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            invalidations: self.invalidations.load(Ordering::Relaxed),
            entry_count: self.inner.entry_count(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_replacement_invalidates_only_the_matching_db() {
        let l1 = L1Cache::with_limits(4, 4096);
        for db in [0, 1] {
            l1.insert(db, "key".into(), Bytes::from_static(b"first"), None);
        }
        assert!(l1.get(0, "key").is_some());
        l1.insert(0, "key".into(), Bytes::from(vec![0; 4096]), None);
        assert!(l1.get(0, "key").is_none());
        assert_eq!(l1.get(1, "key").unwrap().as_ref(), b"first");
        assert_eq!(l1.oversized.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn expired_replacement_and_fast_path_do_not_double_count_misses() {
        let l1 = L1Cache::with_limits(8, 4096);
        l1.insert(0, "key".into(), Bytes::from_static(b"old"), None);
        l1.insert(0, "key".into(), Bytes::new(), Some(Duration::ZERO));
        assert!(l1.probe(0, "key").is_none());
        assert!(l1.get(0, "key").is_none());
        assert_eq!(l1.stats().misses, 1);
        assert_eq!(l1.oversized.load(Ordering::Relaxed), 0);
    }
}
