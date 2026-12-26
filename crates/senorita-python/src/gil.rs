//! When a read holds the GIL.
//!
//! What is in the cache takes microseconds to read, so such a read keeps the
//! GIL: giving it up costs more than the read (point reads run twice as fast
//! without). And doing so over and over can starve other threads: each release
//! wakes a thread waiting for the GIL, which restarts that thread's
//! switch-interval timer, and if the releasing thread takes the GIL back before
//! the woken one runs, the waiter never asks for a switch. (That stalled a CI
//! run of M3 step 3 for over an hour.) Holding the GIL leaves the switching to
//! the interpreter, as for any Python code.
//!
//! A read gives the GIL up where it has to wait: for a commit, vacuum or
//! checkpoint, and for a page that is not in the cache (M7 design, step 8). So
//! does one that has much to read.
//!
//! Beside a thread that only computes, that has a price: Python lets such a
//! thread go on for a whole switch interval, 5 ms or more, before this one gets
//! the GIL back. The system may have had the page within 10 microseconds. So
//! who had to wait that long may keep the GIL for its next pages, for as long
//! as it has waited: both threads get their share then, as two do that compute.
//!
//! The thread of an event loop must not wait at all, or every task of the loop
//! waits with it. For such a thread, a read is `at_once`: it stops with
//! [`Error::NotInCache`] where another one would give up the GIL, and also if it
//! finds so much that Python would take long with it.

use std::cell::Cell;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use pyo3::prelude::*;

use senorita_core::engine::{Engine, Found, HOLD, Key, Limits, Reader, Span, TreeId, Ts, Want};
use senorita_core::{Error, Result};

/// Reads of at most this many entries are small: they keep the GIL if they can.
pub(crate) const SMALL_READ: usize = 256;

/// So does a search that looks at up to this many versions: that takes about 100
/// microseconds.
pub(crate) const SMALL_SEARCH: usize = 1024;

/// A read that is `at_once` finds at most this many bytes.
pub(crate) const AT_ONCE_BYTES: usize = 64 << 10;

/// How long a call goes on reading without the GIL before it returns to Python,
/// which may want to stop: the operation's time can be up.
pub(crate) const LONGEST: Duration = Duration::from_millis(20);

/// Who waits this long for the GIL waits for a thread that does not give it up
/// by itself.
const LONG_WAIT: Duration = Duration::from_millis(4);

thread_local! {
    /// Until when this thread keeps the GIL.
    static KEEPS: Cell<Option<Instant>> = const { Cell::new(None) };
}

/// Until when some thread keeps it, or the last one did.
static KEPT: Mutex<Option<Instant>> = Mutex::new(None);

/// Until when a thread may keep the GIL that was `ready` to go on, but got it
/// only `now`. `None`: it did not wait long, or another thread was keeping it
/// meanwhile (until `kept`). If such a wait counted, threads that read at the
/// same time would make each other wait, and keep it in turn, for ever.
fn may_keep(ready: Instant, now: Instant, kept: Option<Instant>) -> Option<Instant> {
    let waited = now.saturating_duration_since(ready);
    let counts = waited >= LONG_WAIT && kept.is_none_or(|kept| kept <= ready);
    counts.then(|| now + waited.min(LONGEST))
}

/// Run `read` without the GIL, or not at all if it has to be `at_once`.
pub(crate) fn without_gil<T: Send>(
    py: Python<'_>,
    at_once: bool,
    read: impl FnOnce() -> Result<T> + Send,
) -> Result<T> {
    if at_once {
        return Err(Error::NotInCache(None));
    }
    let (result, ready) = py.detach(|| (read(), Instant::now()));
    let now = Instant::now();
    if now.saturating_duration_since(ready) >= LONG_WAIT {
        let mut kept = KEPT.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(until) = may_keep(ready, now, *kept) {
            *kept = Some(until);
            KEEPS.set(Some(until));
        }
    }
    result
}

/// Run `read` with the GIL held, as far as it need not wait. `None`: it had to
/// before it got anywhere. (It can also stop with [`Error::NotInCache`] later.)
fn with_gil<T>(
    engine: &Engine,
    at_once: bool,
    read: impl FnOnce(&Reader<'_>) -> Result<T>,
) -> Option<Result<T>> {
    let disk = !at_once && KEEPS.get().is_some_and(|until| Instant::now() < until);
    match read(&engine.try_reader(disk)?) {
        Err(Error::NotInCache(None)) => None,
        done => Some(done),
    }
}

/// Run `read`: with the GIL held if it is `small` and need not wait, otherwise
/// without. It can run twice then.
pub(crate) fn read<T: Send>(
    py: Python<'_>,
    engine: &Engine,
    at_once: bool,
    small: bool,
    read: impl Fn(&Reader<'_>) -> Result<T> + Sync,
) -> Result<T> {
    let done = small.then(|| with_gil(engine, at_once, &read)).flatten();
    match done {
        None | Some(Err(Error::NotInCache(_))) => {
            without_gil(py, at_once, || read(&engine.reader()))
        }
        Some(done) => done,
    }
}

/// Go through the entries of `span`: with the GIL held if that is `small`, as
/// long as it need not wait, and not for long; then without the GIL, in parts
/// between which commits get in. `span.ts` is a snapshot's, so that all parts
/// read the same.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_span(
    py: Python<'_>,
    engine: &Engine,
    at_once: bool,
    small: bool,
    span: &Span<'_>,
    limits: Limits,
    found: &mut Found,
    mut want: impl FnMut(Key<'_>, &[u8]) -> Want + Send,
) -> Result<Option<Vec<u8>>> {
    let quick = Limits {
        time: HOLD,
        bytes: limits
            .bytes
            .min(if at_once { AT_ONCE_BYTES } else { usize::MAX }),
        ..limits
    };
    let quickly = |r: &Reader<'_>| r.read(span, &quick, found, &mut want);
    let done = small.then(|| with_gil(engine, at_once, quickly));
    let rest = match done.flatten() {
        None => None,
        Some(Err(Error::NotInCache(rest))) => rest,
        Some(done) if at_once => return done.and_then(|rest| if_small(found.rows.size(), rest)),
        Some(done) => return done,
    };
    let left = span.rest_from(rest.as_deref());
    without_gil(py, at_once, || engine.read_on(&left, &limits, found, want))
}

/// What a read `at_once` returns that found so many `bytes`.
pub(crate) fn if_small<T>(bytes: usize, found: T) -> Result<T> {
    if bytes < AT_ONCE_BYTES {
        Ok(found)
    } else {
        Err(Error::NotInCache(None))
    }
}

/// The values of the first `keys`, at least one: it stops once they hold
/// `max_bytes`, or takes too long. Those in the cache come with the GIL held, if
/// the keys are few, and the others without.
pub(crate) fn get_many(
    py: Python<'_>,
    engine: &Engine,
    at_once: bool,
    tree: TreeId,
    keys: &[Vec<u8>],
    max_bytes: usize,
    ts: Option<Ts>,
) -> Result<Vec<Option<Vec<u8>>>> {
    let small = keys.len() <= SMALL_READ;
    let max_bytes = if at_once {
        max_bytes.min(AT_ONCE_BYTES)
    } else {
        max_bytes
    };
    let quickly = |r: &Reader<'_>| r.get_many(tree, keys, max_bytes, HOLD, ts);
    let done = small.then(|| with_gil(engine, at_once, quickly));
    let mut values = done.flatten().transpose()?.unwrap_or_default();
    let bytes: usize = values.iter().flatten().map(Vec::len).sum();
    if values.len() < keys.len() && (values.is_empty() || bytes < max_bytes) {
        let (keys, left) = (&keys[values.len()..], max_bytes - bytes);
        values.extend(without_gil(py, at_once, || {
            engine.get_many(tree, keys, left, LONGEST, ts)
        })?);
    }
    if at_once {
        return if_small(bytes, values);
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn who_waited_long_may_keep_the_gil_as_long() {
        let ms = Duration::from_millis;
        let ready = Instant::now();
        let may = |waited, kept| may_keep(ready, ready + waited, kept);
        assert_eq!(may(ms(0), None), None);
        assert_eq!(may(LONG_WAIT - Duration::from_nanos(1), None), None);
        assert_eq!(may(ms(5), None), Some(ready + ms(10)));
        assert_eq!(may(ms(16), Some(ready)), Some(ready + ms(32)));
        // Once, somebody held it for a second. That is no reason to do so, too.
        assert_eq!(may(ms(1000), None), Some(ready + ms(1000) + LONGEST));
        // Another one kept it, at least at first.
        assert_eq!(may(ms(5), Some(ready + Duration::from_nanos(1))), None);
        assert_eq!(may(ms(5), Some(ready + ms(100))), None);
    }
}
