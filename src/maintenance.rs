//! The single RESP worker owns all automatic expiry passes. INFO never issues SQL.
use std::cell::Cell;
use std::time::Duration;

/// Early deletion needs an explicit, bounded scope. DB 0 is never eligible.
#[derive(Debug)]
pub struct Disposable {
    pub db: i16,
    pub prefix: String,
    pub max_keys: i64,
}

impl Disposable {
    pub fn new(db: i32, databases: i64, prefix: &str, max_keys: i32) -> Option<Self> {
        if db <= 0 || i64::from(db) >= databases || max_keys <= 0 || prefix.trim().is_empty() {
            return None;
        }
        Some(Self {
            db: i16::try_from(db).ok()?,
            prefix: prefix.to_owned(),
            max_keys: i64::from(max_keys),
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Batch {
    pub strings: usize,
    pub collections: usize,
}

#[derive(Clone, Copy, Default)]
struct Metrics {
    trimmed: u64,
    passes: u64,
    errors: u64,
    strings: u64,
    collections: u64,
    lag_ms: (i64, i64),
    duration_us: u64,
}

thread_local! {
    static METRICS: Cell<Metrics> = Cell::new(Metrics::default());
}

pub fn record(result: Option<(Batch, (i64, i64))>, duration: Duration) {
    METRICS.with(|slot| {
        let mut m = slot.get();
        m.duration_us = duration.as_micros() as u64;
        if let Some((batch, lag)) = result {
            m.passes += 1;
            m.strings += batch.strings as u64;
            m.collections += batch.collections as u64;
            m.lag_ms = lag;
        } else {
            m.errors += 1;
        }
        slot.set(m);
    });
}

pub fn record_trimmed(count: usize) {
    METRICS.with(|slot| {
        let mut m = slot.get();
        m.trimmed += count as u64;
        slot.set(m);
    });
}

pub fn info() -> String {
    let m = METRICS.with(Cell::get);
    format!(
        "ttl_sweeps:{}\r\nttl_sweep_errors:{}\r\nttl_last_sweep_us:{}\r\n\
         ttl_expired_strings:{}\r\nttl_expired_collections:{}\r\n\
         ttl_string_backlog_ms:{}\r\nttl_collection_backlog_ms:{}\r\n\
         disposable_evicted_keys:{}\r\n",
        m.passes,
        m.errors,
        m.duration_us,
        m.strings,
        m.collections,
        m.lag_ms.0,
        m.lag_ms.1,
        m.trimmed
    )
}

#[derive(Default)]
pub struct Schedule {
    in_burst: u32,
}

impl Schedule {
    pub fn is_regular_pass(&self) -> bool {
        self.in_burst == 0
    }

    pub fn delay(&self, normal: Duration, limit: u32) -> Duration {
        if self.in_burst > 0 && self.in_burst < limit {
            normal.min(Duration::from_millis(100))
        } else {
            normal
        }
    }

    pub fn finish(&mut self, lag: (i64, i64), limit: u32) {
        self.in_burst = if lag.0.max(lag.1) > 0 && self.in_burst + 1 < limit {
            self.in_burst + 1
        } else {
            0
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trimming_requires_all_three_opt_ins() {
        for (db, prefix, quota) in [
            (0, "cache:", 10),
            (-1, "cache:", 10),
            (16, "cache:", 10),
            (2, "cache:", 0),
            (2, "cache:", -1),
            (2, "", 10),
            (2, "   ", 10),
        ] {
            assert!(Disposable::new(db, 16, prefix, quota).is_none());
        }
        let scope = Disposable::new(15, 16, "app:%_*", 42).unwrap();
        assert_eq!((scope.db, scope.max_keys), (15, 42));
        assert_eq!(scope.prefix, "app:%_*");
    }

    #[test]
    fn never_trim_on_catch_up_and_keep_expired_and_trimmed_totals_separate() {
        let mut s = Schedule::default();
        assert!(s.is_regular_pass());
        s.finish((10, 0), 4);
        assert!(!s.is_regular_pass());
        s.finish((0, 0), 4);
        assert!(s.is_regular_pass());
        METRICS.with(|slot| slot.set(Metrics::default()));
        record_trimmed(15);
        assert!(info().lines().any(|l| l == "disposable_evicted_keys:15"));
        assert!(info().lines().any(|l| l == "ttl_expired_strings:0"));
    }

    #[test]
    fn limits_work_and_resets_after_catch_up() {
        let normal = Duration::from_secs(5);
        let mut s = Schedule::default();
        assert_eq!(s.delay(normal, 4), normal);
        for _ in 0..3 {
            s.finish((0, 1), 4);
            assert_eq!(s.delay(normal, 4), Duration::from_millis(100));
        }
        s.finish((1, 0), 4);
        assert_eq!(s.delay(normal, 4), normal);
        s.finish((1, 0), 4);
        assert_eq!(s.delay(normal, 1), normal);
        s.finish((0, 0), 4);
        assert_eq!(s.delay(normal, 4), normal);
        s.finish((1000, 0), 1);
        assert_eq!(s.delay(normal, 1), normal);
    }

    #[test]
    fn errors_preserve_the_last_successful_backlog_sample() {
        METRICS.with(|slot| slot.set(Metrics::default()));
        let batch = Batch {
            strings: 12,
            collections: 3,
        };
        record(Some((batch, (42, 0))), Duration::from_micros(10));
        record(None, Duration::from_micros(20));
        let stats = info();
        for expected in [
            "ttl_sweeps:1",
            "ttl_sweep_errors:1",
            "ttl_expired_strings:12",
            "ttl_expired_collections:3",
            "ttl_string_backlog_ms:42",
            "ttl_last_sweep_us:20",
        ] {
            assert!(stats.lines().any(|line| line == expected), "{stats}");
        }
    }
}
