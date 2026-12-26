//! Senorita storage engine core (plan section 8).
//!
//! Pure Rust with no Python dependency, so `cargo test` runs anywhere. The
//! Python bindings live in the `senorita-python` crate.
//!
//! Layers, bottom up: checksums, the VFS, the pager, the B+tree, the WAL and
//! recovery (M1), multi-version keys (M3) and the engine on top. Encryption
//! (M4) sits between the pager and the WAL and their files.

// Some test files run twice: on plain files and on encrypted ones.
#![cfg_attr(test, allow(clippy::duplicate_mod))]

pub mod btree;
pub mod checksum;
pub mod crypto;
pub mod engine;
pub mod error;
pub mod metrics;
pub mod mvcc;
pub mod pager;
pub mod restore;
pub mod room;
pub mod salvage;
pub mod store;
pub mod vfs;
pub mod wal;

pub use error::{Error, Result};

/// Version of the engine crate.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
