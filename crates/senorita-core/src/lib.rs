//! Senorita storage engine core (readme section 8).
//!
//! Pure Rust with no Python dependency, so `cargo test` runs anywhere. The
//! Python bindings live in the `senorita-python` crate.
//!
//! Layers, bottom up: checksums, the VFS, the pager, the B+tree, the WAL and
//! recovery (M1), multi-version keys (M3) and the engine on top.

pub mod btree;
pub mod checksum;
pub mod crypto;
pub mod engine;
pub mod error;
pub mod mvcc;
pub mod pager;
pub mod store;
pub mod vfs;
pub mod wal;

pub use error::{Error, Result};

/// Version of the engine crate.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
