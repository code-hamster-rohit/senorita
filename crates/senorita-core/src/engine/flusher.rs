//! The background log sync behind relaxed commits (design doc section 5.7).
//!
//! A relaxed commit returns once its WAL record is written to the operating
//! system. This thread then syncs the log at least every `interval`, so a
//! power loss can lose only about the last interval of commits. It syncs
//! only after relaxed commits: durable ones make themselves durable.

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
            stopping = self
                .wake
                .wait_timeout(stopping, interval)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
            if *stopping {
                return;
            }
            if self.wanted.swap(false, Ordering::AcqRel) {
                drop(stopping);
                if wal.sync(wal.next_lsn()).is_err() {
                    // The WAL is failed for good now; the next commit
                    // reports it.
                    return;
                }
                stopping = lock(&self.stopping);
            }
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
