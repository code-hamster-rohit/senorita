//! Ids for new records: a UUID of version 7 (RFC 9562) for `_id`, and a text of
//! 16 letters and digits for `id` (M7 design, step 7b).
//!
//! Both begin with the time, so new records go to the right edge of their tree,
//! where inserting costs the least, as if they were numbered. And both end at
//! random, so nobody can guess an id from another one, or tell from it how many
//! records there are.
//!
//! The ids of a process are in the order in which it made them, also within a
//! step of the clock and when it goes back. A UUID then counts on from the one
//! before, and a text follows it at a random distance.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pyo3::prelude::*;
use pyo3::types::PyString;

use senorita_core::crypto;

use crate::errors::to_py;
use crate::objects;

fn since_1970() -> Duration {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap_or_default()
}

fn lock<T>(last: &Mutex<T>) -> MutexGuard<'_, T> {
    last.lock().unwrap_or_else(PoisonError::into_inner)
}

// --- UUIDs ------------------------------------------------------------------------------

/// What the last UUID had: the time in milliseconds, and a counter of 12 bits.
struct LastUuid {
    ms: u64,
    count: u16,
}

static LAST_UUID: Mutex<LastUuid> = Mutex::new(LastUuid { ms: 0, count: 0 });

impl LastUuid {
    /// The next one, at the time `now`, from random bytes.
    fn next(&mut self, now: u64, random: [u8; 10]) -> [u8; 16] {
        let [end @ .., a, b] = random;
        if now <= self.ms && self.count < 0xFFF {
            self.count += 1;
        } else {
            self.ms = now.max(self.ms + 1);
            // In the lower half: that leaves room for those that follow.
            self.count = u16::from_be_bytes([a, b]) & 0x7FF;
        }
        let mut id = [0; 16];
        id[..6].copy_from_slice(&self.ms.to_be_bytes()[2..]);
        id[6..8].copy_from_slice(&(0x7000 | self.count).to_be_bytes()); // version 7
        id[8..].copy_from_slice(&end);
        id[8] = 0x80 | id[8] & 0x3F; // the variant of RFC 9562
        id
    }
}

/// A new UUID, greater than all that this process made before.
#[pyfunction]
pub fn uuid7(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    let random = crypto::random().map_err(to_py)?;
    let now = since_1970().as_millis() as u64;
    let id = lock(&LAST_UUID).next(now, random);
    objects::uuid(py, id)
}

// --- texts ------------------------------------------------------------------------------

/// In the order of their codes, so that ids sort by their time. The four that
/// are left out look like others: `0`, `O`, `I` and `l`.
const LETTERS: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const BASE: u64 = LETTERS.len() as u64;
const LENGTH: usize = 16;
const TIME_LENGTH: usize = 7;
const STEP_MS: u128 = 4;
/// How many times and how many random parts there are. The times last until
/// 2249. Then they start again: the ids stay unique, but lose their order.
const TIMES: u64 = BASE.pow(TIME_LENGTH as u32);
const PARTS: u64 = BASE.pow((LENGTH - TIME_LENGTH) as u32);
/// The greatest distance between two ids of the same step.
const DISTANCE: u64 = 1 << 38;

struct LastText {
    time: u64,
    part: u64,
}

static LAST_TEXT: Mutex<LastText> = Mutex::new(LastText { time: 0, part: 0 });

impl LastText {
    /// The next one, at the time `now`, from a random number.
    fn next(&mut self, now: u64, random: u64) -> [u8; LENGTH] {
        let after = self.part + 1 + random % DISTANCE;
        if now <= self.time && after < PARTS {
            self.part = after;
        } else {
            self.time = now.max(self.time + 1);
            self.part = random % (PARTS / 2); // leaves room for those that follow
        }
        let mut id = [0; LENGTH];
        write(&mut id[..TIME_LENGTH], self.time % TIMES);
        write(&mut id[TIME_LENGTH..], self.part);
        id
    }
}

fn write(place: &mut [u8], mut number: u64) {
    for byte in place.iter_mut().rev() {
        *byte = LETTERS[(number % BASE) as usize];
        number /= BASE;
    }
}

/// A new id for a record: 16 letters and digits, greater than all that this
/// process made before.
#[pyfunction]
pub fn new_id(py: Python<'_>) -> PyResult<Bound<'_, PyString>> {
    let random = u64::from_le_bytes(crypto::random().map_err(to_py)?);
    let now = (since_1970().as_millis() / STEP_MS) as u64;
    let id = lock(&LAST_TEXT).next(now, random);
    Ok(PyString::new(py, &String::from_utf8_lossy(&id)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn new() -> LastText {
        LastText { time: 0, part: 0 }
    }

    #[test]
    fn uuids_are_in_the_order_in_which_they_were_made() {
        let mut last = LastUuid { ms: 0, count: 0 };
        let mut before = [0; 16];
        // The clock stands still, goes on, goes back and jumps.
        let now = 1_766_000_000_000;
        for (now, random) in [
            (now, 255),
            (now, 0),
            (now + 1, 0),
            (now - 9, 255),
            (1 << 47, 1),
        ] {
            for _ in 0..3 {
                let id = last.next(now, [random; 10]);
                assert!(id > before, "{id:?} after {before:?}");
                before = id;
            }
        }
        // A full counter goes on in the next millisecond.
        let mut last = LastUuid {
            ms: 10,
            count: 0xFFE,
        };
        for expected in [(10, 0xFFF), (11, 0x7FF), (11, 0x800)] {
            last.next(10, [255; 10]);
            assert_eq!((last.ms, last.count), expected);
        }
    }

    /// The example of RFC 9562, appendix A.6.
    #[test]
    fn a_uuid_is_its_time_a_counter_and_random_bits() {
        let mut last = LastUuid {
            ms: 0x017F_22E2_79B0,
            count: 0xCC2,
        };
        let random = [0x18, 0xC4, 0xDC, 0x0C, 0x0C, 0x07, 0x39, 0x8F, 0, 0];
        let id = u128::from_be_bytes(last.next(0x017F_22E2_79B0, random));
        assert_eq!(id, 0x017F22E2_79B0_7CC3_98C4_DC0C0C07398F);
    }

    #[test]
    fn letters_are_in_order() {
        assert!(LETTERS.is_sorted_by(|a, b| a < b));
    }

    #[test]
    fn ids_are_in_the_order_in_which_they_were_made() {
        let mut last = new();
        let mut before = [0; LENGTH];
        // The clock stands still, goes on, goes back and jumps.
        for (now, random) in [
            (441_600_000_000, 5),
            (441_600_000_000, 0),
            (441_600_000_000, u64::MAX),
            (441_600_000_001, 0),
            (441_500_000_000, u64::MAX),
            (441_600_000_001, 7),
            (900_000_000_000, 0),
        ] {
            let id = last.next(now, random);
            assert!(id > before, "{id:?} after {before:?}");
            before = id;
        }
    }

    #[test]
    fn a_full_step_goes_on_in_the_next_one() {
        let mut last = LastText {
            time: 10,
            part: PARTS - 1,
        };
        let before = last.next(10, 0);
        assert_eq!((last.time, last.part), (11, 0));
        assert!(last.next(10, 0) > before);
        assert_eq!((last.time, last.part), (11, 1));
        const { assert!(DISTANCE * 10_000 < PARTS / 2) };
    }

    #[test]
    fn an_id_is_its_time_and_then_its_random_part() {
        assert_eq!(&new().next(1, 57), b"111111211111111z");
        assert_eq!(&new().next(58, PARTS / 2 + 58), b"1111121111111121");
        assert_eq!(&new().next(TIMES + 57, 0), b"111111z111111111");
    }
}
