//! Senorita storage engine core (readme section 8).
//!
//! Pure Rust with no Python dependency, so `cargo test` runs anywhere. The
//! Python bindings live in the `senorita-python` crate.
//!
//! M1 builds this crate up layer by layer: checksums, the VFS, the pager,
//! the B+tree, the WAL and recovery.

pub mod checksum;
pub mod vfs;

/// Version of the engine crate.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
