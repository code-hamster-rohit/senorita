//! The background log sync behind relaxed commits (design doc section 5.7).
//!
//! A relaxed commit returns once its WAL record is written to the operating
//! system. This thread then syncs the log at least every `interval`, so a
//! power loss can lose only about the last interval of commits. It syncs
//! only after relaxed commits: durable ones make themselves durable.
//!
//! It also makes the next log segment ahead ([`Wal::prepare_segment`]), so
//! that a commit that starts it does not hold the engine's latch through the
//! syncs of a new file (M7 design, step 1).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use super::lock;
use crate::error::Result;
use crate::wal::Wal;

/// Owns the thread; dropping it stops and joins the thread.
pub(super) struct Flusher {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

struct Shared {
    stopping: Mutex<bool>,
    wake: Condvar,
    /// A relaxed commit was appended since the last background sync.
    wanted: AtomicBool,
}

impl Flusher {
    pub(super) fn start(wal: Arc<Wal>, interval: Duration) -> Result<Self> {
        let shared = Arc::new(Shared {
            stopping: Mutex::new(false),
            wake: Condvar::new(),
            wanted: AtomicBool::new(false),
        });
        let state = Arc::clone(&shared);
        let thread = std::thread::Builder::new()
            .name("senorita-wal-flusher".to_owned())
            .spawn(move || state.run(&wal, interval))?;
        Ok(Self {
            shared,
            thread: Some(thread),
        })
    }

    /// A relaxed commit was just appended: sync it within the interval.
    pub(super) fn wanted(&self) {
        self.shared.wanted.store(true, Ordering::Release);
    }
}

impl Shared {
    fn run(&self, wal: &Wal, interval: Duration) {
        let mut stopping = lock(&self.stopping);
        loop {
            // Looks before it waits: the engine may have been dropped before
            // this thread got here, or during a sync, when nobody was waiting
            // to be woken. Closing would then take a whole interval.
            stopping = self
                .wake
                .wait_timeout_while(stopping, interval, |stopping| !*stopping)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
            if *stopping {
                return;
            }
            drop(stopping);
            if self.wanted.swap(false, Ordering::AcqRel) && wal.sync(wal.next_lsn()).is_err() {
                // The WAL is failed for good now; the next commit reports it.
                return;
            }
            // If this fails, the segment is made when it is needed.
            let _ = wal.prepare_segment();
            stopping = lock(&self.stopping);
        }
    }
}

impl Drop for Flusher {
    fn drop(&mut self) {
        *lock(&self.shared.stopping) = true;
        self.shared.wake.notify_all();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::mpsc;

    use super::*;
    use crate::crypto::KeyRing;
    use crate::vfs::MemVfs;
    use crate::wal::WalOptions;

    #[test]
    fn it_stops_at_once_even_if_told_before_it_waits() {
        let vfs = Arc::new(MemVfs::new());
        let keys = KeyRing::new(None);
        let wal = Wal::create(vfs, Path::new("wal"), WalOptions::default(), 0, keys).unwrap();
        let shared = Shared {
            stopping: Mutex::new(true), // nobody was waiting when this was set
            wake: Condvar::new(),
            wanted: AtomicBool::new(false),
        };
        let (stopped, wait) = mpsc::channel();
        std::thread::spawn(move || {
            shared.run(&wal, Duration::from_secs(3600));
            stopped.send(()).unwrap();
        });
        wait.recv_timeout(Duration::from_secs(60)).unwrap();
    }
}
