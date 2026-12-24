//! Ids for new records (M7 design, step 7b): 16 letters and digits.
//!
//! The first 7 are the time, in steps of 4 ms, and the other 9 are random. So
//! new records go to the right edge of their tree, where inserting costs the
//! least, as if they were numbered. But nobody can guess an id from another
//! one, or tell from it how many records there are.
//!
//! Within a step, and when the clock goes back, an id follows the one before at
//! a random distance: the ids of a process are in the order in which it made
//! them.

use std::sync::{Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use pyo3::prelude::*;
use pyo3::types::PyString;

use senorita_core::crypto;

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

struct Last {
    time: u64,
    part: u64,
}

static LAST: Mutex<Last> = Mutex::new(Last { time: 0, part: 0 });

impl Last {
    /// The next id, at the time `now`, from a random number.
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
    let random = u64::from_le_bytes(crypto::random().map_err(crate::to_py)?);
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let now = (since.as_millis() / STEP_MS) as u64;
    let id = LAST
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .next(now, random);
    Ok(PyString::new(py, &String::from_utf8_lossy(&id)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn new() -> Last {
        Last { time: 0, part: 0 }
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
        let mut last = Last {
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
