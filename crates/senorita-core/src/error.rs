//! Engine errors. The Python bindings map each kind to the matching
//! `senorita` exception (readme, "Errors").

use std::fmt;
use std::io;

#[derive(Debug)]
pub enum Error {
    /// The operating system reported an I/O error.
    Io(io::Error),
    /// Stored bytes failed validation (bad checksum, impossible value).
    /// Never ignored: the caller must stop and repair.
    Corruption(String),
    /// The file is not a Senorita file, or uses an unknown format version.
    Format(String),
    /// The caller passed something invalid, such as a page id out of range.
    InvalidArgument(String),
    /// Every buffer-pool frame is pinned, so no page can be loaded.
    PoolExhausted,
    /// Another commit wrote a key of this batch after the batch's snapshot
    /// was taken (first committer wins). Retryable: run the work again on a
    /// new snapshot.
    WriteConflict(String),
    /// The key given does not open the cluster, or none was given. The
    /// files may be fine: never reported as corruption.
    Key(String),
    /// A read or commit used a timestamp that vacuum may already have
    /// cleaned up: its snapshot was released, or never registered.
    SnapshotTooOld(String),
    /// A page is not in the cache, and this reader does not wait for the disk
    /// ([`Engine::try_reader`](crate::engine::Engine::try_reader)). That is no
    /// failure: another reader can go on. Where the rest begins, if it got
    /// anywhere, says [`Reader::read`](crate::engine::Reader::read).
    NotInCache(Option<Vec<u8>>),
}

pub type Result<T> = std::result::Result<T, Error>;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Corruption(msg) => write!(f, "corruption detected: {msg}"),
            Self::Format(msg) => write!(f, "incompatible file: {msg}"),
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::PoolExhausted => write!(
                f,
                "buffer pool exhausted: every frame is pinned; increase cache_size"
            ),
            Self::WriteConflict(msg) => write!(f, "write conflict: {msg}"),
            Self::Key(msg) => f.write_str(msg),
            Self::SnapshotTooOld(msg) => write!(f, "snapshot too old: {msg}"),
            Self::NotInCache(_) => f.write_str("a page is not in the cache"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
