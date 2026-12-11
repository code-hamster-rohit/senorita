//! `senorita._core`: the compiled extension module.
//!
//! Only thin bindings live here; the engine itself is in `senorita-core`.
//! Rules (readme section 8.1): release the GIL during real work, cross the
//! boundary rarely, and never let a Rust panic reach Python.

use std::borrow::Cow;

use pyo3::prelude::*;

/// Inputs at least this large are checksummed with the GIL released, so other
/// Python threads keep running.
const DETACH_THRESHOLD: usize = 64 * 1024;

/// CRC32C (Castagnoli) of `data`, optionally continuing from a previous value.
///
/// `bytes` is borrowed without copying. `bytearray` is copied first, so another
/// thread cannot change it while the checksum runs with the GIL released.
#[pyfunction]
#[pyo3(signature = (data, crc = 0))]
fn crc32c(py: Python<'_>, data: Cow<'_, [u8]>, crc: u32) -> u32 {
    let data: &[u8] = &data;
    if data.len() >= DETACH_THRESHOLD {
        py.detach(|| senorita_core::checksum::crc32c_append(crc, data))
    } else {
        senorita_core::checksum::crc32c_append(crc, data)
    }
}

#[pymodule(gil_used = false)]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", senorita_core::VERSION)?;
    m.add_function(wrap_pyfunction!(crc32c, m)?)?;
    Ok(())
}
