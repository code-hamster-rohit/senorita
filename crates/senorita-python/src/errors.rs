//! The exceptions of `senorita.errors`, for the code of the extension.

use std::io::ErrorKind;

use pyo3::prelude::*;
use senorita_core::Error;

/// Build a `senorita.errors.<class>(message)` exception.
pub(crate) fn senorita_error(class: &str, message: String) -> PyErr {
    Python::attach(|py| {
        match py
            .import("senorita.errors")
            .and_then(|m| m.getattr(class))
            .and_then(|cls| cls.call1((message,)))
        {
            Ok(exc) => PyErr::from_value(exc),
            Err(e) => e,
        }
    })
}

/// The matching exception of `senorita.errors` (readme, "Errors"), and what it
/// says.
fn class_of(e: &Error) -> (&'static str, String) {
    match e {
        Error::Corruption(_) => ("CorruptionError", e.to_string()),
        Error::Format(_) => ("IncompatibleFormatError", e.to_string()),
        Error::InvalidArgument(m) => ("ValidationError", m.clone()),
        Error::PoolExhausted => (
            "ResourceLimitExceeded",
            "the transaction touches more pages than the cache holds; raise cache_size \
             or split the batch"
                .to_string(),
        ),
        Error::WriteConflict(m) => ("WriteConflict", m.clone()),
        Error::Key(m) => ("EncryptionKeyError", m.clone()),
        Error::SnapshotTooOld(_) => ("InvalidOperation", e.to_string()),
        Error::Io(io) => match io.kind() {
            ErrorKind::WouldBlock => ("ClusterLockedError", io.to_string()),
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => ("DiskFullError", io.to_string()),
            _ => ("StorageError", e.to_string()),
        },
        // Never: `lib.rs` raises another one for it.
        Error::NotInCache(_) => ("StorageError", e.to_string()),
    }
}

pub(crate) fn to_py(e: Error) -> PyErr {
    let (class, message) = class_of(&e);
    senorita_error(class, message)
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    /// As the system reports them.
    #[test]
    fn a_full_disk_is_told_apart_from_other_failures() {
        let class = |code| class_of(&Error::Io(io::Error::from_raw_os_error(code))).0;
        assert_eq!(class(39), "DiskFullError"); // ERROR_HANDLE_DISK_FULL
        assert_eq!(class(112), "DiskFullError"); // ERROR_DISK_FULL
        assert_eq!(class(1295), "DiskFullError"); // ERROR_DISK_QUOTA_EXCEEDED
        assert_eq!(class(5), "StorageError"); // ERROR_ACCESS_DENIED
        assert_eq!(class(1117), "StorageError"); // ERROR_IO_DEVICE
    }
}
