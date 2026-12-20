//! Timing the structure latch: how long it is held alone, and waited for, by
//! whom (M7 design, step 1). A pause of reads and commits shows here first:
//! [`EngineStats::latch`](super::EngineStats::latch) reports it.
//!
//! Reads that find the latch free cost nothing extra: only those that wait
//! are timed.

use std::sync::RwLockWriteGuard;
use std::time::{Duration, Instant};

use crate::metrics::{Histogram, Summary};

/// Who holds the structure latch alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holder {
    /// A commit: its checks, its changes and its log record. The wait for
    /// the sync comes after the latch.
    Commit,
    /// A checkpoint of its own: after a commit, from the maintenance job, or
    /// asked for. Vacuum, compaction and re-encryption also checkpoint when
    /// one is due, inside their own hold.
    Checkpoint,
    /// A step of vacuum.
    Vacuum,
    /// A step of a compaction.
    Compaction,
    /// A step of writing pages again with a new data key.
    Encryption,
    /// The rest, all short: the end of a backup, a repair of a page found
    /// damaged, giving up a damaged free list.
    Other,
}

/// Number of [`Holder`]s.
pub const HOLDERS: usize = Holder::ALL.len();

impl Holder {
    /// Every holder, in the order of [`LatchStats`]' arrays.
    pub const ALL: [Self; 6] = [
        Self::Commit,
        Self::Checkpoint,
        Self::Vacuum,
        Self::Compaction,
        Self::Encryption,
        Self::Other,
    ];

    /// Its name in metrics.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Commit => "commit",
            Self::Checkpoint => "checkpoint",
            Self::Vacuum => "vacuum",
            Self::Compaction => "compaction",
            Self::Encryption => "encryption",
            Self::Other => "other",
        }
    }

    const fn index(self) -> usize {
        self as usize
    }
}

/// How the latch went since the engine opened, in nanoseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LatchStats {
    /// How long each holder held it alone, in the order of [`Holder::ALL`].
    pub held: [Summary; HOLDERS],
    /// How long each holder waited for it, in the same order.
    pub waited: [Summary; HOLDERS],
    /// How long reads waited, of those that found it taken.
    pub read_waited: Summary,
}

/// The histograms behind [`LatchStats`].
#[derive(Debug, Default)]
pub(super) struct LatchTimes {
    held: [Histogram; HOLDERS],
    waited: [Histogram; HOLDERS],
    read_waited: Histogram,
}

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

impl LatchTimes {
    pub(super) fn read_waited(&self, since: Instant) {
        self.read_waited.since(since);
    }

    pub(super) fn summary(&self) -> LatchStats {
        LatchStats {
            held: std::array::from_fn(|i| self.held[i].summary()),
            waited: std::array::from_fn(|i| self.waited[i].summary()),
            read_waited: self.read_waited.summary(),
        }
    }
}

/// The structure latch, held alone. Dropping it releases the latch and
/// counts how long it was held.
pub(super) struct Exclusive<'a> {
    times: &'a LatchTimes,
    holder: Holder,
    since: Instant,
    _guard: RwLockWriteGuard<'a, ()>,
}

impl<'a> Exclusive<'a> {
    /// The latch was just taken by `holder`, which asked for it at `asked`.
    pub(super) fn taken(
        times: &'a LatchTimes,
        holder: Holder,
        asked: Instant,
        guard: RwLockWriteGuard<'a, ()>,
    ) -> Self {
        let since = Instant::now();
        times.waited[holder.index()].record(nanos(since - asked));
        Self {
            times,
            holder,
            since,
            _guard: guard,
        }
    }
}

impl Drop for Exclusive<'_> {
    fn drop(&mut self) {
        // Before the guard goes: the latch is still held while this counts.
        self.times.held[self.holder.index()].since(self.since);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::RwLock;

    #[test]
    fn holders_have_their_place() {
        for (i, holder) in Holder::ALL.iter().enumerate() {
            assert_eq!(holder.index(), i, "{holder:?}");
        }
        let names: std::collections::HashSet<_> = Holder::ALL.iter().map(|h| h.name()).collect();
        assert_eq!(names.len(), HOLDERS);
    }

    #[test]
    fn a_wait_and_a_hold_count_for_their_holder() {
        let times = LatchTimes::default();
        let latch = RwLock::new(());
        let asked = Instant::now();
        std::thread::sleep(Duration::from_millis(1));
        {
            let _held = Exclusive::taken(&times, Holder::Vacuum, asked, latch.write().unwrap());
            std::thread::sleep(Duration::from_millis(2));
        }
        times.read_waited(Instant::now());
        let stats = times.summary();
        let vacuum = Holder::Vacuum.index();
        assert_eq!(stats.held[vacuum].count, 1);
        assert!(
            stats.held[vacuum].max >= 2_000_000,
            "{:?}",
            stats.held[vacuum]
        );
        assert_eq!(stats.waited[vacuum].count, 1);
        assert!(
            stats.waited[vacuum].max >= 1_000_000,
            "{:?}",
            stats.waited[vacuum]
        );
        for (i, (held, waited)) in stats.held.iter().zip(&stats.waited).enumerate() {
            if i != vacuum {
                assert_eq!((held.count, waited.count), (0, 0), "{:?}", Holder::ALL[i]);
            }
        }
        assert_eq!(stats.read_waited.count, 1);
        assert!(latch.try_write().is_ok(), "the latch was released");
    }
}
