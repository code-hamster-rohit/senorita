//! Latency histograms: a fixed size, no locks, and at most 1/8 off.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Each power of two is divided into this many equal buckets.
const STEPS: usize = 8;
const STEP_BITS: u32 = STEPS.trailing_zeros();
/// Values below `STEPS` have a bucket each; then come 61 powers of two.
const BUCKETS: usize = STEPS * 62;

/// How often each duration came, in nanoseconds.
pub struct Histogram {
    buckets: [AtomicU64; BUCKETS],
    count: AtomicU64,
    sum: AtomicU64,
    max: AtomicU64,
}

/// What a [`Histogram`] holds, in nanoseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub count: u64,
    pub sum: u64,
    pub max: u64,
    pub p50: u64,
    pub p95: u64,
    pub p99: u64,
    pub p999: u64,
}

fn bucket(value: u64) -> usize {
    if value < STEPS as u64 {
        return usize::try_from(value).expect("small");
    }
    let power = value.ilog2() - STEP_BITS;
    let step = usize::try_from(value >> power).expect("below 16") - STEPS;
    (power as usize + 1) * STEPS + step
}

/// The largest value of a bucket.
fn upper(bucket: usize) -> u64 {
    if bucket < STEPS {
        return bucket as u64;
    }
    let power = bucket / STEPS - 1;
    let next = (STEPS + bucket % STEPS + 1) as u128;
    u64::try_from((next << power) - 1).unwrap_or(u64::MAX)
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: [const { AtomicU64::new(0) }; BUCKETS],
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0),
            max: AtomicU64::new(0),
        }
    }
}

impl std::fmt::Debug for Histogram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Histogram").field(&self.summary()).finish()
    }
}

impl Histogram {
    pub fn record(&self, nanoseconds: u64) {
        self.buckets[bucket(nanoseconds)].fetch_add(1, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(nanoseconds, Ordering::Relaxed);
        self.max.fetch_max(nanoseconds, Ordering::Relaxed);
    }

    /// Record the time since `start`, and return it.
    pub fn since(&self, start: Instant) -> Duration {
        let elapsed = start.elapsed();
        self.record(u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX));
        elapsed
    }

    /// The quantiles are the upper ends of their buckets. Values recorded
    /// meanwhile may be counted in part.
    #[must_use]
    pub fn summary(&self) -> Summary {
        let counts: Vec<u64> = self
            .buckets
            .iter()
            .map(|b| b.load(Ordering::Relaxed))
            .collect();
        let total: u64 = counts.iter().sum();
        let max = self.max.load(Ordering::Relaxed);
        let quantile = |thousandths: u64| {
            let rank = (total * thousandths).div_ceil(1000).max(1);
            let mut seen = 0;
            for (bucket, count) in counts.iter().enumerate() {
                seen += count;
                if seen >= rank {
                    return upper(bucket).min(max);
                }
            }
            0
        };
        Summary {
            count: self.count.load(Ordering::Relaxed),
            sum: self.sum.load(Ordering::Relaxed),
            max,
            p50: quantile(500),
            p95: quantile(950),
            p99: quantile(990),
            p999: quantile(999),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_cover_every_value_in_order() {
        // Every small value; above them, in each power of two, both ends of its
        // first bucket, a value further in, and its last value. In order.
        let mut values: Vec<u64> = (0..4096).collect();
        for power in 12..64 {
            let base = 1u64 << power;
            let eighth = base >> 3;
            let last = base.saturating_mul(2) - 1;
            values.extend([base, base + 1, base + eighth - 1, base + 3 * eighth, last]);
        }
        values.push(u64::MAX);
        values.sort_unstable();
        values.dedup();
        let mut last = 0;
        for value in values {
            let at = bucket(value);
            assert!(at < BUCKETS && value <= upper(at), "{value}");
            assert!(upper(at) - value <= value / 8, "{value}: {}", upper(at));
            assert!(at == 0 || value > upper(at - 1), "{value}");
            assert!(at >= last, "{value}");
            last = at;
        }
        assert_eq!(upper(bucket(u64::MAX)), u64::MAX);
    }

    #[test]
    fn quantiles_are_close_to_the_real_ones() {
        let histogram = Histogram::default();
        assert_eq!(histogram.summary(), Summary::default());
        for value in 1..=10_000u64 {
            histogram.record(value * 1000);
        }
        let s = histogram.summary();
        assert_eq!((s.count, s.max), (10_000, 10_000_000));
        assert_eq!(s.sum, 10_000 * 10_001 / 2 * 1000);
        for (got, real) in [
            (s.p50, 5_000_000),
            (s.p95, 9_500_000),
            (s.p99, 9_900_000),
            (s.p999, 9_990_000),
        ] {
            assert!(got >= real && got <= real + real / 8, "{got} for {real}");
        }
    }
}
