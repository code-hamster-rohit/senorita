//! Room for what reads find.
//!
//! A read copies its entries into one buffer ([`Rows`]), of a megabyte for a part of a long
//! list. The buffers come back here after a read, and a few are kept for all threads. If
//! each read made its own, a list would take up to 5% longer, and the allocator would keep
//! 2 to 3 MiB for each thread that has ever read a long one, for as long as it lives.

use std::mem;
use std::ops::{Deref, DerefMut};
use std::sync::{Mutex, MutexGuard, PoisonError};

use senorita_core::engine::{Found, Rows};

/// So many buffers are kept at most: about as many as reads run side by side.
const KEPT: usize = 8;

/// A larger one is not kept. A part of a list stops once it has 512 KiB
/// (`senorita.storage.DOCUMENTS_BYTES`), and has room for a megabyte then, or for more only
/// if single records are large.
const LARGEST: usize = 2 << 20;

/// Those that nobody uses right now.
static IDLE: Mutex<Vec<Rows>> = Mutex::new(Vec::new());

fn idle() -> MutexGuard<'static, Vec<Rows>> {
    IDLE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a read finds, in a buffer that is only lent.
pub(crate) struct Finds(Found);

impl Finds {
    pub(crate) fn new() -> Self {
        let rows = idle().pop().unwrap_or_default();
        Self(Found {
            rows,
            ..Found::default()
        })
    }
}

impl Deref for Finds {
    type Target = Found;

    fn deref(&self) -> &Found {
        &self.0
    }
}

impl DerefMut for Finds {
    fn deref_mut(&mut self) -> &mut Found {
        &mut self.0
    }
}

impl Drop for Finds {
    fn drop(&mut self) {
        let mut rows = mem::take(&mut self.0.rows);
        if rows.room() > LARGEST {
            return;
        }
        rows.clear();
        let mut idle = idle();
        if idle.len() < KEPT {
            idle.push(rows);
        }
    }
}

#[cfg(test)]
mod tests {
    use senorita_core::engine::Key;

    use super::*;

    /// A buffer with so many bytes in it, as after a read.
    fn filled(bytes: usize) -> Finds {
        let mut found = Finds::new();
        found
            .rows
            .push(Key::Plain(b"key"), &vec![7; bytes])
            .unwrap();
        found.wanted = 1;
        found.looked = 9;
        found
    }

    /// One test, because the buffers are the same for all of them.
    #[test]
    fn buffers_are_kept_for_the_next_reads_and_come_back_empty() {
        let room = || idle().iter().map(Rows::room).collect::<Vec<_>>();
        idle().clear();

        drop(filled(500_000));
        assert_eq!(room().len(), 1);
        assert!(room()[0] >= 500_000);

        let found = Finds::new();
        assert!(found.rows.is_empty() && found.rows.size() == 0);
        assert!(found.rows.room() >= 500_000, "it still has its room");
        assert_eq!((found.wanted, found.looked), (0, 0));
        assert!(room().is_empty(), "nobody else can get it now");
        assert_eq!(Finds::new().rows.room(), 0, "a second read makes its own");
        drop(found);

        idle().clear();
        drop(filled(LARGEST + 1));
        assert!(room().is_empty(), "this one is too large");

        let many: Vec<_> = (0..KEPT + 3).map(|_| filled(100)).collect();
        drop(many);
        assert_eq!(room().len(), KEPT);
        idle().clear();
    }
}
