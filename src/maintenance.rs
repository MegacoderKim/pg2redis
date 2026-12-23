//! The single RESP worker owns all automatic expiry passes. INFO never issues SQL.
use std::cell::Cell;
use std::time::Duration;

#[derive(Clone, Copy, Debug, Default)]
pub struct Batch {
    pub strings: usize,
    pub collections: usize,
}

#[derive(Clone, Copy, Default)]
struct Metrics {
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

pub fn info() -> String {
    let m = METRICS.with(Cell::get);
    format!(
        "ttl_sweeps:{}\r\nttl_sweep_errors:{}\r\nttl_last_sweep_us:{}\r\n\
         ttl_expired_strings:{}\r\nttl_expired_collections:{}\r\n\
         ttl_string_backlog_ms:{}\r\nttl_collection_backlog_ms:{}\r\n",
        m.passes, m.errors, m.duration_us, m.strings, m.collections, m.lag_ms.0, m.lag_ms.1
    )
}

#[derive(Default)]
pub struct Schedule {
    in_burst: u32,
}

impl Schedule {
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
