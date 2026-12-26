//! The harnesses of Senorita's fuzz targets (M7 design, step 6).
//!
//! Each target in `fuzz_targets/` hands libFuzzer's input to one function
//! here. A harness may end in two ways: it returns, or it panics. It panics
//! only for a finding: a panic of the code under test, an error that the
//! input must not cause, or a broken property (a round trip that does not
//! hold, two decoders that disagree). Every documented refusal of a bad input
//! is a normal return.
//!
//! [`engine`] holds the targets of the engine (`senorita-core`), which it
//! reaches through its public entry points, with files on the in-memory file
//! system. [`extension`] holds those of the extension's byte-level code: its
//! files are compiled into this crate as they are, below, and run in an
//! interpreter that the targets start. [`init`] runs once before all of them.

pub mod engine;
pub mod extension;
mod input;
mod windows;

pub use windows::init;

// Whatever of the extension reads the bytes of records, and what that needs
// (`crates/senorita-python`), as its build compiles it: these files name each other as
// `crate::codec` and so on, so they sit at the root here too.
#[path = "../../crates/senorita-python/src/codec.rs"]
#[allow(dead_code, clippy::all)]
mod codec;
#[path = "../../crates/senorita-python/src/entries.rs"]
#[allow(dead_code, clippy::all)]
mod entries;
#[path = "../../crates/senorita-python/src/errors.rs"]
#[allow(dead_code, clippy::all)]
mod errors;
#[path = "../../crates/senorita-python/src/gil.rs"]
#[allow(dead_code, clippy::all)]
mod gil;
#[path = "../../crates/senorita-python/src/group.rs"]
#[allow(dead_code, clippy::all)]
mod group;
#[path = "../../crates/senorita-python/src/ids.rs"]
#[allow(dead_code, clippy::all)]
mod ids;
#[path = "../../crates/senorita-python/src/keys.rs"]
#[allow(dead_code, clippy::all)]
mod keys;
#[path = "../../crates/senorita-python/src/matcher.rs"]
#[allow(dead_code, clippy::all)]
mod matcher;
#[path = "../../crates/senorita-python/src/objects.rs"]
#[allow(dead_code, clippy::all)]
mod objects;
#[path = "../../crates/senorita-python/src/pattern.rs"]
#[allow(dead_code, clippy::all)]
mod pattern;
#[path = "../../crates/senorita-python/src/shelf.rs"]
#[allow(dead_code, clippy::all)]
mod shelf;
#[path = "../../crates/senorita-python/src/sort.rs"]
#[allow(dead_code, clippy::all)]
mod sort;
