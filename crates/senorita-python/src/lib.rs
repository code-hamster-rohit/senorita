//! `senorita._core`: the compiled extension module.
//!
//! Only thin bindings live here; the engine itself is in `senorita-core`.
//! Rules (readme section 8.1): release the GIL during real work, cross the
//! boundary rarely, and never let a Rust panic reach Python.

use std::borrow::Cow;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};

use senorita_core::Error;
use senorita_core::engine::{Engine, EngineOptions, KeyRange, Op};
use senorita_core::pager::PagerOptions;
use senorita_core::store::StoreOptions;
use senorita_core::vfs::OsVfs;
use senorita_core::wal::WalOptions;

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

/// Raise the matching `senorita.errors` exception (readme section 15).
fn to_py(e: Error) -> PyErr {
    let (class, message) = match &e {
        Error::Corruption(_) => ("CorruptionError", e.to_string()),
        Error::Format(_) => ("IncompatibleFormatError", e.to_string()),
        Error::InvalidArgument(m) => ("ValidationError", m.clone()),
        Error::PoolExhausted => (
            "ResourceLimitExceeded",
            "the transaction touches more pages than the cache holds; raise cache_size \
             or split the batch"
                .to_string(),
        ),
        Error::Io(io) => match io.kind() {
            ErrorKind::WouldBlock => ("ClusterLockedError", io.to_string()),
            ErrorKind::StorageFull => ("DiskFullError", io.to_string()),
            _ => ("StorageError", e.to_string()),
        },
    };
    Python::attach(|py| {
        let built = py
            .import("senorita.errors")
            .and_then(|m| m.getattr(class))
            .and_then(|cls| cls.call1((message.clone(),)));
        match built {
            Ok(exc) => PyErr::from_value(exc),
            Err(import_error) => import_error,
        }
    })
}

fn closed_error() -> PyErr {
    Python::attach(|py| {
        match py
            .import("senorita.errors")
            .and_then(|m| m.getattr("InvalidOperation"))
            .and_then(|cls| cls.call1(("storage engine is closed",)))
        {
            Ok(exc) => PyErr::from_value(exc),
            Err(e) => e,
        }
    })
}

/// An operation as Python sends it: (kind, tree, key, value).
type RawOp = (u8, u64, Option<Vec<u8>>, Option<Vec<u8>>);

/// The durable `btree` storage engine.
#[pyclass(frozen, name = "BTreeEngine", module = "senorita._core")]
struct PyEngine {
    inner: RwLock<Option<Arc<Engine>>>,
}

impl PyEngine {
    fn engine(&self) -> PyResult<Arc<Engine>> {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(closed_error)
    }
}

fn bytes_list<'py>(py: Python<'py>, rows: Vec<(Vec<u8>, Vec<u8>)>) -> PyResult<Bound<'py, PyList>> {
    let items = rows
        .into_iter()
        .map(|(k, v)| PyTuple::new(py, [PyBytes::new(py, &k), PyBytes::new(py, &v)]))
        .collect::<PyResult<Vec<_>>>()?;
    PyList::new(py, items)
}

#[pymethods]
impl PyEngine {
    #[new]
    #[pyo3(signature = (path, *, create, page_size, cache_pages, wal_segment_size, checkpoint_wal_size, owner))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        create: bool,
        page_size: usize,
        cache_pages: usize,
        wal_segment_size: u64,
        checkpoint_wal_size: u64,
        owner: String,
    ) -> PyResult<Self> {
        let options = EngineOptions {
            store: StoreOptions {
                pager: PagerOptions {
                    page_size,
                    cache_pages,
                },
                wal: WalOptions {
                    segment_size: wal_segment_size,
                },
            },
            checkpoint_wal_size,
        };
        let engine = py
            .detach(|| Engine::open(Arc::new(OsVfs::new()), &path, options, create, &owner))
            .map_err(to_py)?;
        Ok(Self {
            inner: RwLock::new(Some(Arc::new(engine))),
        })
    }

    #[getter]
    fn closed(&self) -> bool {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none()
    }

    fn get<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        key: &[u8],
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let engine = self.engine()?;
        let value = py.detach(|| engine.get(tree, key)).map_err(to_py)?;
        Ok(value.map(|v| PyBytes::new(py, &v)))
    }

    /// Entries with lo <= key < hi (at most `limit`), as a list of (key, value) tuples.
    #[pyo3(signature = (tree, lo = None, hi = None, reverse = false, limit = None))]
    fn scan<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        limit: Option<usize>,
    ) -> PyResult<Bound<'py, PyList>> {
        let engine = self.engine()?;
        let rows = py
            .detach(|| engine.scan(tree, lo, hi, reverse, limit))
            .map_err(to_py)?;
        bytes_list(py, rows)
    }

    /// Several point reads in one consistent read; missing keys give None.
    fn get_many<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        keys: Vec<Vec<u8>>,
    ) -> PyResult<Vec<Option<Bound<'py, PyBytes>>>> {
        let engine = self.engine()?;
        let values = py.detach(|| engine.get_many(tree, &keys)).map_err(to_py)?;
        Ok(values
            .into_iter()
            .map(|v| v.map(|v| PyBytes::new(py, &v)))
            .collect())
    }

    /// Index ranges plus the records they point to, in one consistent read.
    /// Returns ([(primary key, record)], index entries examined).
    fn index_fetch<'py>(
        &self,
        py: Python<'py>,
        index: u64,
        primary: u64,
        ranges: Vec<KeyRange>,
        reverse: bool,
        dedupe: bool,
    ) -> PyResult<(Bound<'py, PyList>, u64)> {
        let engine = self.engine()?;
        let (rows, examined) = py
            .detach(|| engine.index_fetch(index, primary, &ranges, reverse, dedupe))
            .map_err(to_py)?;
        Ok((bytes_list(py, rows)?, examined))
    }

    fn count(&self, py: Python<'_>, tree: u64) -> PyResult<u64> {
        let engine = self.engine()?;
        py.detach(|| engine.count(tree)).map_err(to_py)
    }

    /// Apply a batch atomically. Each op is (0, tree, key, value) for put,
    /// (1, tree, key, None) for delete or (2, tree, None, None) for drop.
    fn apply(&self, py: Python<'_>, ops: Vec<RawOp>) -> PyResult<u64> {
        let engine = self.engine()?;
        let ops = ops
            .into_iter()
            .map(|(kind, tree, key, value)| match (kind, key, value) {
                (0, Some(key), Some(value)) => Ok(Op::Put { tree, key, value }),
                (1, Some(key), None) => Ok(Op::Delete { tree, key }),
                (2, None, None) => Ok(Op::DropTree { tree }),
                _ => Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "malformed operation of kind {kind}"
                ))),
            })
            .collect::<PyResult<Vec<_>>>()?;
        py.detach(|| engine.apply(&ops)).map_err(to_py)
    }

    fn checkpoint(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.checkpoint()).map_err(to_py)
    }

    /// Verify every tree; returns {tree: entry count}.
    fn check<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let engine = self.engine()?;
        let trees = py.detach(|| engine.check()).map_err(to_py)?;
        let out = PyDict::new(py);
        for (tree, entries) in trees {
            out.set_item(tree, entries)?;
        }
        Ok(out)
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let engine = self.engine()?;
        let s = engine.stats();
        let out = PyDict::new(py);
        out.set_item("page_size", s.page_size)?;
        out.set_item("page_count", s.page_count)?;
        out.set_item("free_pages", s.free_pages)?;
        out.set_item("trees", s.trees)?;
        out.set_item("wal_lsn", s.wal_lsn)?;
        out.set_item("checkpoint_lsn", s.checkpoint_lsn)?;
        out.set_item("wal_segments", s.wal_segments)?;
        out.set_item("cache_hits", s.cache.hits)?;
        out.set_item("cache_misses", s.cache.misses)?;
        out.set_item("cache_evictions", s.cache.evictions)?;
        out.set_item("recovered_records", s.recovery.records)?;
        out.set_item("recovered_torn_bytes", s.recovery.trailing_garbage)?;
        Ok(out)
    }

    /// Checkpoint and release the cluster lock. Idempotent.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let taken = self
            .inner
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(engine) = taken else {
            return Ok(());
        };
        py.detach(|| match Arc::try_unwrap(engine) {
            Ok(engine) => engine.close(),
            // Another thread is mid-call; checkpoint now, release when it ends.
            Err(shared) => shared.checkpoint(),
        })
        .map_err(to_py)
    }
}

#[pymodule(gil_used = false)]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", senorita_core::VERSION)?;
    m.add_function(wrap_pyfunction!(crc32c, m)?)?;
    m.add_class::<PyEngine>()?;
    Ok(())
}
