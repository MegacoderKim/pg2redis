//! One Moka weigher enforces a byte cap and the historical entry cap together.
#[derive(Clone, Copy, Debug)]
pub(super) struct Budget {
    pub capacity: u64,
    min_charge: u64,
}

impl Budget {
    pub fn new(entries: u64, bytes: u64) -> Self {
        // Both parameters come from nonnegative i32 settings. Round down to
        // whole slots so a full cache of small keys still fits its byte cap.
        let min_charge = (bytes / entries.max(1)).max(1);
        Self {
            capacity: bytes.min(min_charge * entries),
            min_charge,
        }
    }

    pub fn weight(self, size: u64) -> u32 {
        self.min_charge.max(size).min(u32::MAX as u64) as u32
    }
}

#[cfg(test)]
mod tests {
    use super::Budget;

    #[test]
    fn whole_slots_enforce_both_limits() {
        for (entries, bytes) in [(10_000, 67_108_864), (7, 128), (8, 2), (1, 1)] {
            let budget = Budget::new(entries, bytes);
            assert!(budget.capacity <= bytes);
            assert!(budget.capacity / u64::from(budget.weight(0)) <= entries);
            assert_eq!(
                budget.capacity / u64::from(budget.weight(0)),
                entries.min(bytes)
            );
        }
    }

    #[test]
    fn zero_disables_admission_and_large_values_never_wrap() {
        assert_eq!(Budget::new(0, 1000).capacity, 0);
        assert_eq!(Budget::new(1000, 0).capacity, 0);
        let budget = Budget::new(8, 4096);
        assert_eq!(budget.weight(1), 512);
        assert_eq!(budget.weight(700), 700);
        assert_eq!(budget.weight(u64::MAX), u32::MAX);
    }
}
