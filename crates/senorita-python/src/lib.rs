//! `senorita._core`: the compiled extension module.
//!
//! Only thin bindings live here; the engine itself is in `senorita-core`.
//! Rules (plan section 8.1): release the GIL during real work, and to wait
//! for the disk or for a lock that another thread may hold through real work
//! (and only then: see [`gil`]), hold no lock while Python code can run, cross
//! the boundary rarely, and never let a Rust panic reach Python.

use std::borrow::Cow;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::Duration;

mod buffers;
mod codec;
mod entries;
mod errors;
mod gil;
mod group;
mod ids;
mod keys;
mod matcher;
mod objects;
mod pattern;
mod shelf;
mod sort;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};

use senorita_core::Error;
use senorita_core::crypto::{Cipher, Cost, KeySource, Secret, Zeroizing};
use senorita_core::engine::{
    ArchiveStart, Durability, Engine, EngineOptions, Holder, Key, KeyOptions, Limits, Op, Reader,
    Span, Trouble, Want, hex,
};
use senorita_core::metrics::{Histogram, Summary};
use senorita_core::pager::PagerOptions;
use senorita_core::restore::{Plan, Until};
use senorita_core::room::reserve;
use senorita_core::salvage::Salvage;
use senorita_core::store::StoreOptions;
use senorita_core::vfs::{OsVfs, Vfs};
use senorita_core::wal::WalOptions;

use crate::buffers::Finds;
use crate::errors::{senorita_error, to_py};
use crate::gil::{LONGEST, SMALL_READ, SMALL_SEARCH, if_small, read, read_span, without_gil};
use crate::group::Grouper;
use crate::matcher::{Matcher, Scratch, Truth};
use crate::shelf::Lent;
use crate::sort::Sorter;

/// mimalloc serves the allocations of the Rust code (M6 design, step 3): pages,
/// keys, records and log records. Python's objects keep Python's allocator.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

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

pyo3::create_exception!(
    senorita._core,
    NotAtOnce,
    pyo3::exceptions::PyException,
    "A read for the thread of an event loop would have to wait, or would take long."
);

/// Raise `e`. The engine remembers damage, because the cluster goes read-only
/// over it.
fn raise(engine: &Engine, e: Error) -> PyErr {
    match e {
        // Only from a read that is `at_once`: the others wait for the page.
        Error::NotInCache(_) => return NotAtOnce::new_err(()),
        Error::Corruption(_) => engine.report_damage(&e.to_string()),
        _ => {}
    }
    to_py(e)
}

fn closed_error() -> PyErr {
    senorita_error("InvalidOperation", "storage engine is closed".to_string())
}

/// Who gets the records that a `select` finds, in place of Python.
enum Taker<'a> {
    Grouper(&'a Grouper, Lent<'a, group::State>),
    Sorter(&'a Sorter, Lent<'a, sort::State>),
}

impl<'a> Taker<'a> {
    fn of(taker: &'a Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(grouper) = taker.cast::<Grouper>() {
            let grouper = grouper.get();
            return Ok(Self::Grouper(grouper, grouper.lend()?));
        }
        let sorter = taker.cast::<Sorter>()?.get();
        Ok(Self::Sorter(sorter, sorter.open()?))
    }

    /// Whether it needs the records in the order in which they come.
    fn in_order(&self) -> bool {
        matches!(self, Self::Grouper(..))
    }

    /// Gives it a record that matches. `false`: this one is for Python.
    fn take(&mut self, key: Key<'_>, record: &[u8], checked: bool) -> bool {
        match self {
            Self::Grouper(grouper, state) => grouper.give(state, record, checked),
            Self::Sorter(sorter, state) => sorter.take(state, key, record, checked),
        }
    }
}

/// The operations of a batch, as Python sends them: each is (kind, tree, key, value).
fn read_ops(ops: &Bound<'_, PyList>) -> PyResult<Vec<Op>> {
    let bytes = |value: &Bound<'_, PyAny>| -> PyResult<Vec<u8>> {
        Ok(value.cast::<PyBytes>()?.as_bytes().to_vec())
    };
    let mut read = Vec::new();
    let mut ops = ops.iter();
    reserve(&mut read, ops.len());
    while let Some(op) = ops.next() {
        let (kind, tree, key, value): (u8, u64, Bound<'_, PyAny>, Bound<'_, PyAny>) =
            op.extract()?;
        read.push(match (kind, key.is_none(), value.is_none()) {
            (0, false, false) => Op::Put {
                tree,
                key: bytes(&key)?,
                value: bytes(&value)?,
            },
            (1, false, true) => Op::Delete {
                tree,
                key: bytes(&key)?,
            },
            (2, true, true) => Op::DropTree { tree },
            (3, false, true) => Op::Check {
                tree,
                key: bytes(&key)?,
            },
            (4, true, true) => Op::CreateTree { tree },
            (5, false, false) => {
                let (keys, values) = (key.cast::<PyList>()?, value.cast::<PyList>()?);
                if keys.len() != values.len() {
                    return Err(PyValueError::new_err("each key needs one value"));
                }
                reserve(&mut read, keys.len() + ops.len());
                for (key, value) in keys.iter().zip(values.iter()) {
                    let (key, value) = (bytes(&key)?, bytes(&value)?);
                    read.push(Op::Put { tree, key, value });
                }
                continue;
            }
            (6, false, true) => {
                let keys = key.cast::<PyList>()?;
                reserve(&mut read, keys.len() + ops.len());
                for key in keys.iter() {
                    let key = bytes(&key)?;
                    read.push(Op::Check { tree, key });
                }
                continue;
            }
            _ => {
                return Err(PyValueError::new_err(format!(
                    "malformed operation of kind {kind}"
                )));
            }
        });
    }
    Ok(read)
}

/// The durable `btree` storage engine.
#[pyclass(frozen, name = "BTreeEngine", module = "senorita._core")]
struct PyEngine {
    inner: Arc<RwLock<Option<Arc<Engine>>>>,
    /// Its reads do not wait (see `at_once()`).
    at_once: bool,
}

impl PyEngine {
    /// The engine, or `None` once it is closed.
    fn open(&self) -> Option<Arc<Engine>> {
        let inner = self.inner.read().unwrap_or_else(PoisonError::into_inner);
        inner.clone()
    }

    /// The engine, or the error that it is closed. That is made without the
    /// lock: it runs Python code, which can let another thread run, and that one
    /// may want to close the engine, too.
    fn engine(&self) -> PyResult<Arc<Engine>> {
        self.open().ok_or_else(closed_error)
    }
}

fn parse_durability(name: &str) -> PyResult<Durability> {
    match name {
        "group" => Ok(Durability::Group),
        "relaxed" => Ok(Durability::Relaxed),
        other => Err(PyValueError::new_err(format!(
            "unknown durability {other:?}; use \"group\" or \"relaxed\""
        ))),
    }
}

/// What opens a cluster, as Python sends it: the provider's name, and the
/// passphrase or the key if it has one.
fn key_source(provider: &str, secret: Option<&[u8]>) -> PyResult<KeySource> {
    let missing = || senorita_error("EncryptionKeyError", format!("{provider} needs a secret"));
    Ok(match provider {
        "keyring" => KeySource::Account,
        "passphrase" => KeySource::Passphrase {
            text: secret.ok_or_else(missing)?.to_vec().into(),
            cost: Cost::default(),
        },
        "env" => KeySource::Key(Secret::new(
            secret.and_then(|s| s.try_into().ok()).ok_or_else(missing)?,
        )),
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown key provider {other:?}"
            )));
        }
    })
}

fn parse_cipher(name: &str) -> PyResult<Cipher> {
    match name {
        "auto" => Ok(Cipher::best()),
        "aes-256-gcm" => Ok(Cipher::Aes256Gcm),
        "xchacha20-poly1305" => Ok(Cipher::XChaCha20Poly1305),
        other => Err(PyValueError::new_err(format!("unknown cipher {other:?}"))),
    }
}

/// (provider, secret, recovery key, cipher).
type RawKey = (String, Option<PyBackedBytes>, Option<String>, String);

/// What a step of [`BTreeEngine::scrub`] found.
type Scrub = (u64, Vec<u64>, Vec<u64>, Option<u64>);

fn key_options((provider, secret, recovery, cipher): RawKey) -> PyResult<KeyOptions> {
    Ok(KeyOptions {
        source: key_source(&provider, secret.as_deref())?,
        recovery: recovery.map(Zeroizing::new),
        cipher: parse_cipher(&cipher)?,
    })
}

/// A latency summary, in seconds.
fn summary_dict<'py>(py: Python<'py>, s: &Summary) -> PyResult<Bound<'py, PyDict>> {
    let seconds = |ns: u64| ns as f64 / 1e9;
    let out = PyDict::new(py);
    out.set_item("count", s.count)?;
    out.set_item("sum", seconds(s.sum))?;
    out.set_item("max", seconds(s.max))?;
    for (name, value) in [
        ("p50", s.p50),
        ("p95", s.p95),
        ("p99", s.p99),
        ("p999", s.p999),
    ] {
        out.set_item(name, seconds(value))?;
    }
    Ok(out)
}

fn small_limit(limit: Option<usize>) -> bool {
    limit.is_some_and(|n| n <= SMALL_READ)
}

fn bytes_list<'py, 'a>(
    py: Python<'py>,
    rows: impl Iterator<Item = (&'a [u8], &'a [u8])>,
) -> PyResult<Bound<'py, PyList>> {
    let items = rows
        .map(|(k, v)| PyTuple::new(py, [PyBytes::new(py, k), PyBytes::new(py, v)]))
        .collect::<PyResult<Vec<_>>>()?;
    PyList::new(py, items)
}

/// What `BTreeEngine.documents` returns.
type Documents<'py> = (
    Bound<'py, PyList>,
    Option<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)>,
    u64,
    Option<Bound<'py, PyBytes>>,
);

/// What `BTreeEngine.select` returns.
type Selected<'py> = (
    Bound<'py, PyList>,
    Option<Bound<'py, PyList>>,
    usize,
    i64,
    Option<Bound<'py, PyBytes>>,
);

#[pymethods]
impl PyEngine {
    #[new]
    #[pyo3(signature = (
        path, *, create, page_size, cache_pages, wal_segment_size, checkpoint_wal_size, owner,
        durability = "group", sync_interval = 0.1, encryption = None, keep_log = false,
    ))]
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
        durability: &str,
        sync_interval: f64,
        encryption: Option<RawKey>,
        keep_log: bool,
    ) -> PyResult<Self> {
        let durability = parse_durability(durability)?;
        let sync_interval = std::time::Duration::try_from_secs_f64(sync_interval)
            .ok()
            .filter(|d| !d.is_zero())
            .ok_or_else(|| {
                PyValueError::new_err(format!(
                    "sync_interval must be a positive number of seconds, got {sync_interval}"
                ))
            })?;
        let options = EngineOptions {
            store: StoreOptions {
                pager: PagerOptions {
                    page_size,
                    cache_pages,
                },
                wal: WalOptions {
                    segment_size: wal_segment_size,
                },
                keep_log,
            },
            checkpoint_wal_size,
            durability,
            sync_interval,
            ..EngineOptions::default()
        };
        let key = encryption.map(key_options).transpose()?;
        let engine = py
            .detach(|| {
                let vfs = Arc::new(OsVfs::new());
                Engine::open(vfs, &path, options, create, &owner, key.as_ref())
            })
            .map_err(to_py)?;
        Ok(Self {
            inner: Arc::new(RwLock::new(Some(Arc::new(engine)))),
            at_once: false,
        })
    }

    #[getter]
    fn closed(&self) -> bool {
        self.open().is_none()
    }

    /// The same engine for the thread of an event loop: a read raises `NotAtOnce`
    /// where it would have to wait for a commit or for the disk, or if it is not
    /// small, or finds much.
    fn at_once(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            at_once: true,
        }
    }

    // Reads take `ts`: read as of that timestamp (from `snapshot()`), or as
    // of the newest visible commit when None.

    #[pyo3(signature = (tree, key, ts = None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        key: &[u8],
        ts: Option<u64>,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let engine = self.engine()?;
        let value = read(py, &engine, self.at_once, true, |r| {
            let value = r.get(tree, key, ts)?;
            match value.as_ref().map(Vec::len) {
                Some(size) if self.at_once => if_small(size, value),
                _ => Ok(value),
            }
        })
        .map_err(|e| raise(&engine, e))?;
        Ok(value.map(|v| PyBytes::new(py, &v)))
    }

    /// Entries with lo <= key < hi (at most `limit`), as a list of (key, value) tuples.
    #[pyo3(signature = (tree, lo = None, hi = None, reverse = false, limit = None, ts = None))]
    #[allow(clippy::too_many_arguments)]
    fn scan<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        limit: Option<usize>,
        ts: Option<u64>,
    ) -> PyResult<Bound<'py, PyList>> {
        let engine = self.engine()?;
        let rows = read(py, &engine, self.at_once, small_limit(limit), |r| {
            r.scan(tree, lo, hi, reverse, limit, ts)
        })
        .map_err(|e| raise(&engine, e))?;
        bytes_list(py, rows.iter())
    }

    /// The first entries with lo <= key < hi, up to `limit` of them: fewer if
    /// they hold `max_bytes` (the last one can be larger), or take too long to
    /// find. Returns (entries, where the rest begins, or None at the end).
    #[pyo3(signature = (tree, lo, hi, reverse, limit, max_bytes, ts))]
    #[allow(clippy::too_many_arguments)]
    fn chunk<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        limit: usize,
        max_bytes: usize,
        ts: u64,
    ) -> PyResult<(Bound<'py, PyList>, Option<Bound<'py, PyBytes>>)> {
        let engine = self.engine()?;
        let span = Span {
            tree,
            lo,
            hi,
            reverse,
            records: None,
            ts: Some(ts),
        };
        let limits = Limits {
            rows: limit,
            bytes: max_bytes,
            // It can meet many versions that nobody sees any more.
            versions: limit.max(SMALL_READ).saturating_mul(16),
            time: LONGEST,
        };
        let mut found = Finds::new();
        let small = limit <= SMALL_READ;
        let want = |_: Key<'_>, _: &[u8]| Want::Copy;
        let at_once = self.at_once;
        let rest = read_span(py, &engine, at_once, small, &span, limits, &mut found, want)
            .map_err(|e| raise(&engine, e))?;
        let rest = rest.map(|key| PyBytes::new(py, &key));
        Ok((bytes_list(py, found.rows.iter())?, rest))
    }

    /// A `chunk` without the entries that `matcher` rules out, which are not
    /// even copied. With `records`, `tree` is an index, and what counts are not
    /// its entries but the records that they lead to, in that tree. Looks at
    /// about `looks` versions.
    ///
    /// Returns (entries, picks, sure, examined, where the rest begins or None).
    /// `examined` entries were looked at. `picks` says for each one returned
    /// which of them it is: `i` if it matches, `~i` if the Python predicate has
    /// to decide; it is None without a matcher, when that decides them all.
    /// Without `docs`, those that match are only counted (`sure`).
    ///
    /// `into` gets those that match (without a matcher: all of them), and they are
    /// only counted, too. Those that it cannot take, or that the Python predicate has
    /// to decide, are for Python; if it is a `Grouper`, all others after the first one
    /// of them, too, because their order can make a difference.
    #[pyo3(signature = (
        tree, lo, hi, reverse, limit, max_bytes, looks, matcher, docs, records, ts, into = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn select<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        limit: usize,
        max_bytes: usize,
        looks: usize,
        matcher: Option<&Bound<'py, Matcher>>,
        docs: bool,
        records: Option<u64>,
        ts: u64,
        into: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Selected<'py>> {
        let engine = self.engine()?;
        let span = Span {
            tree,
            lo,
            hi,
            reverse,
            records,
            ts: Some(ts),
        };
        let limits = Limits {
            rows: limit,
            bytes: max_bytes,
            versions: looks,
            time: LONGEST,
        };
        let matcher = matcher.map(Bound::get);
        let mut into = into.map(Taker::of).transpose()?;
        let picking = matcher.is_some() || into.is_some();
        let mut scratch = Scratch::default();
        let (mut found, mut picks, mut examined) = (Finds::new(), Vec::new(), 0i64);
        let want = |key: Key<'_>, value: &[u8]| {
            let this = examined;
            examined += 1;
            let verdict = match matcher {
                Some(matcher) => matcher.verdict(value, &mut scratch),
                None if picking => Truth::Yes,
                None => return Want::Copy,
            };
            match verdict {
                Truth::No => return Want::No,
                Truth::Yes => {
                    if let Some(taker) = &mut into {
                        if taker.take(key, value, matcher.is_some()) {
                            return Want::Count;
                        }
                    } else if !docs {
                        return Want::Count;
                    }
                    picks.push(this);
                }
                Truth::Unknown => {
                    into = into.take().filter(|taker| !taker.in_order());
                    picks.push(!this);
                }
            }
            Want::Copy
        };
        let small = looks <= SMALL_SEARCH;
        let at_once = self.at_once;
        let rest = read_span(py, &engine, at_once, small, &span, limits, &mut found, want)
            .map_err(|e| raise(&engine, e))?;
        Ok((
            bytes_list(py, found.rows.iter())?,
            picking.then(|| PyList::new(py, picks)).transpose()?,
            found.wanted - found.rows.len(),
            examined,
            rest.map(|key| PyBytes::new(py, &key)),
        ))
    }

    /// A `select` whose records come decoded, for somebody who wants them all: what
    /// `decoder` makes of each one that matches, the key and the bytes of the last one,
    /// how many entries were examined, and where the rest begins.
    ///
    /// `None` if the Python predicate has to decide on one of them, or if one is
    /// damaged: then `select` goes through that part, and Python takes one after the
    /// other.
    #[allow(clippy::too_many_arguments)]
    fn documents<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        limit: usize,
        max_bytes: usize,
        looks: usize,
        matcher: Option<&Bound<'py, Matcher>>,
        records: Option<u64>,
        ts: u64,
        decoder: &Bound<'py, codec::Decoder>,
    ) -> PyResult<Option<Documents<'py>>> {
        let engine = self.engine()?;
        let span = Span {
            tree,
            lo,
            hi,
            reverse,
            records,
            ts: Some(ts),
        };
        let limits = Limits {
            rows: limit,
            bytes: max_bytes,
            versions: looks,
            time: LONGEST,
        };
        let matcher = matcher.map(Bound::get);
        let mut scratch = Scratch::default();
        let (mut found, mut examined, mut sure) = (Finds::new(), 0u64, true);
        let want = |_: Key<'_>, value: &[u8]| {
            examined += 1;
            match matcher.map_or(Truth::Yes, |m| m.verdict(value, &mut scratch)) {
                Truth::Yes if sure => Want::Copy,
                Truth::Unknown => {
                    sure = false;
                    Want::No
                }
                _ => Want::No,
            }
        };
        let small = looks <= SMALL_SEARCH;
        let rest = read_span(
            py,
            &engine,
            self.at_once,
            small,
            &span,
            limits,
            &mut found,
            want,
        )
        .map_err(|e| raise(&engine, e))?;
        if !sure {
            return Ok(None);
        }
        let decoder = decoder.get();
        let mut records = Vec::with_capacity(found.rows.len());
        let mut last = None;
        for (key, value) in found.rows.iter() {
            let Some(record) = decoder.usual(py, value) else {
                return Ok(None);
            };
            records.push(record);
            last = Some((key, value));
        }
        Ok(Some((
            PyList::new(py, records)?,
            last.map(|(key, value)| (PyBytes::new(py, key), PyBytes::new(py, value))),
            examined,
            rest.map(|key| PyBytes::new(py, &key)),
        )))
    }

    /// Several point reads at one timestamp; missing keys give None. Stops
    /// once the values hold `max_bytes`, or takes too long, after at least one
    /// key: the list is then shorter than `keys`.
    #[pyo3(signature = (tree, keys, ts = None, max_bytes = None))]
    fn get_many<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        keys: Vec<Vec<u8>>,
        ts: Option<u64>,
        max_bytes: Option<usize>,
    ) -> PyResult<Vec<Option<Bound<'py, PyBytes>>>> {
        let engine = self.engine()?;
        let max_bytes = max_bytes.unwrap_or(usize::MAX);
        let values = gil::get_many(py, &engine, self.at_once, tree, &keys, max_bytes, ts)
            .map_err(|e| raise(&engine, e))?;
        Ok(values
            .into_iter()
            .map(|v| v.map(|v| PyBytes::new(py, &v)))
            .collect())
    }

    #[pyo3(signature = (tree, ts = None))]
    fn count(&self, py: Python<'_>, tree: u64, ts: Option<u64>) -> PyResult<u64> {
        let engine = self.engine()?;
        without_gil(py, self.at_once, || engine.count(tree, ts)).map_err(|e| raise(&engine, e))
    }

    /// Part of `count`: the keys from `start` on, and before `end`, until about
    /// `budget` versions were examined. Returns (count, key to go on from, or
    /// None at the end). Commits get their turn between two calls.
    #[pyo3(signature = (tree, start, budget, ts = None, end = None))]
    fn count_from<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        start: Option<&[u8]>,
        budget: usize,
        ts: Option<u64>,
        end: Option<&[u8]>,
    ) -> PyResult<(u64, Option<Bound<'py, PyBytes>>)> {
        let engine = self.engine()?;
        let count = |r: &Reader<'_>| r.count_from(tree, start, end, budget, ts);
        let (count, next) = if budget <= SMALL_SEARCH {
            read(py, &engine, self.at_once, true, count)
        } else {
            without_gil(py, self.at_once, || count(&engine.next_reader()))
        }
        .map_err(|e| raise(&engine, e))?;
        Ok((count, next.map(|key| PyBytes::new(py, &key))))
    }

    /// Register a snapshot at the newest visible commit: returns
    /// (snapshot id, timestamp). Vacuum keeps what it reads until `release`.
    fn snapshot(&self) -> PyResult<(u64, u64)> {
        let snapshot = self.engine()?.snapshot();
        Ok((snapshot.id, snapshot.ts))
    }

    /// Release a snapshot; False if it was not registered. Works after close.
    fn release(&self, snapshot_id: u64) -> bool {
        self.open()
            .is_some_and(|engine| engine.release(snapshot_id))
    }

    /// Commit a batch atomically; returns its commit timestamp. Each op is
    /// (0, tree, key, value) for put, (1, tree, key, None) for delete,
    /// (2, tree, None, None) for drop, (3, tree, key, None) for a check
    /// (validated, never written), (4, tree, None, None) to create an empty
    /// tree if there is none, (5, tree, keys, values) for many puts, as two
    /// lists, or (6, tree, keys, None) for many checks. With `read_ts` (the
    /// batch's snapshot), raises WriteConflict if a later commit wrote one of
    /// its keys; None skips that check. `durability` ("group": return once durable, or
    /// "relaxed": once written) overrides the engine's mode for this commit.
    #[pyo3(signature = (ops, read_ts = None, durability = None))]
    fn commit(
        &self,
        py: Python<'_>,
        ops: &Bound<'_, PyList>,
        read_ts: Option<u64>,
        durability: Option<&str>,
    ) -> PyResult<u64> {
        let engine = self.engine()?;
        let durability = durability.map(parse_durability).transpose()?;
        let ops = read_ops(ops)?;
        py.detach(|| match durability {
            Some(durability) => engine.commit_with(&ops, read_ts, durability),
            None => engine.commit(&ops, read_ts),
        })
        .map_err(|e| raise(&engine, e))
    }

    /// Remove versions no snapshot can read, looking at about `budget` of
    /// them; call again until "finished" is True for a whole pass.
    #[pyo3(signature = (budget = 10_000))]
    fn vacuum<'py>(&self, py: Python<'py>, budget: usize) -> PyResult<Bound<'py, PyDict>> {
        let engine = self.engine()?;
        let report = py
            .detach(|| engine.vacuum(budget))
            .map_err(|e| raise(&engine, e))?;
        let out = PyDict::new(py);
        out.set_item("examined", report.examined)?;
        out.set_item("removed", report.removed)?;
        out.set_item("trees_freed", report.trees_freed)?;
        out.set_item("abandoned", report.abandoned)?;
        out.set_item("finished", report.finished)?;
        Ok(out)
    }

    fn checkpoint(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.checkpoint())
            .map_err(|e| raise(&engine, e))
    }

    /// How the cluster is encrypted, or None if it is not.
    fn encryption<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let engine = self.engine()?;
        let Some(info) = py.detach(|| engine.encryption()) else {
            return Ok(None);
        };
        let out = PyDict::new(py);
        let cipher = match info.cipher {
            Cipher::Aes256Gcm => "aes-256-gcm",
            Cipher::XChaCha20Poly1305 => "xchacha20-poly1305",
        };
        out.set_item("cipher", cipher)?;
        out.set_item("key_provider", info.provider)?;
        out.set_item("recovery_key", info.has_recovery_key)?;
        out.set_item("data_key", info.data_key)?;
        out.set_item("rotating", info.rotating)?;
        Ok(Some(out))
    }

    /// Open the cluster with this provider from now on.
    #[pyo3(signature = (provider, secret))]
    fn set_key_source(
        &self,
        py: Python<'_>,
        provider: &str,
        secret: Option<&[u8]>,
    ) -> PyResult<()> {
        let (engine, source) = (self.engine()?, key_source(provider, secret)?);
        py.detach(|| engine.set_key_source(&source))
            .map_err(|e| raise(&engine, e))
    }

    /// A new recovery key, as text.
    fn create_recovery_key<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>> {
        let engine = self.engine()?;
        let key = py
            .detach(|| engine.create_recovery_key())
            .map_err(|e| raise(&engine, e))?;
        Ok(PyString::new(py, &key))
    }

    /// Replace the master key; returns a new recovery key if there was one.
    #[pyo3(signature = (provider, secret))]
    fn rotate_master_key<'py>(
        &self,
        py: Python<'py>,
        provider: &str,
        secret: Option<&[u8]>,
    ) -> PyResult<Option<Bound<'py, PyString>>> {
        let (engine, source) = (self.engine()?, key_source(provider, secret)?);
        let key = py
            .detach(|| engine.rotate_master_key(&source))
            .map_err(|e| raise(&engine, e))?;
        Ok(key.map(|key| PyString::new(py, &key)))
    }

    /// Write with a new data key from now on; `reencrypt_step` does the rest.
    fn rotate_data_key(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.rotate_data_key())
            .map_err(|e| raise(&engine, e))
    }

    /// Start to encrypt a plain cluster; `reencrypt_step` does the rest.
    #[pyo3(signature = (provider, secret, cipher))]
    fn enable_encryption(
        &self,
        py: Python<'_>,
        provider: &str,
        secret: Option<&[u8]>,
        cipher: &str,
    ) -> PyResult<()> {
        let engine = self.engine()?;
        let key = KeyOptions {
            source: key_source(provider, secret)?,
            recovery: None,
            cipher: parse_cipher(cipher)?,
        };
        py.detach(|| engine.enable_encryption(&key))
            .map_err(|e| raise(&engine, e))
    }

    /// Write up to `budget` more pages with the active data key. Returns
    /// (pages looked at, all pages, whether nothing needs an older key now,
    /// whether all that is left is old log that a backup or the archive needs).
    fn reencrypt_step(&self, py: Python<'_>, budget: usize) -> PyResult<(u64, u64, bool, bool)> {
        let engine = self.engine()?;
        let step = py
            .detach(|| engine.reencrypt_step(budget))
            .map_err(|e| raise(&engine, e))?;
        Ok((step.done, step.total, step.finished, step.waiting))
    }

    // --- looking after the cluster ---------------------------------------------------

    /// Why the cluster should not be written to: ("damage" or "failed sync",
    /// message), or None.
    fn trouble(&self) -> PyResult<Option<(&'static str, String)>> {
        Ok(self.engine()?.trouble().map(|trouble| match trouble {
            Trouble::Damage(why) => ("damage", why),
            Trouble::FailedSync(why) => ("failed sync", why),
        }))
    }

    /// Damage found outside the engine, such as a record that does not decode.
    fn report_damage(&self, what: &str) -> PyResult<()> {
        self.engine()?.report_damage(what);
        Ok(())
    }

    fn forget_damage(&self) -> PyResult<()> {
        self.engine()?.forget_damage();
        Ok(())
    }

    /// Checkpoint if the last one is `seconds` ago and something was written
    /// since. Returns whether it did.
    fn checkpoint_if_older_than(&self, py: Python<'_>, seconds: f64) -> PyResult<bool> {
        let engine = self.engine()?;
        let age = Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX);
        py.detach(|| engine.checkpoint_if_older_than(age))
            .map_err(|e| raise(&engine, e))
    }

    /// Checkpoint if the log has grown past `checkpoint_wal_size` since the
    /// last one, and none is running. Returns whether it did.
    fn checkpoint_if_due(&self, py: Python<'_>) -> PyResult<bool> {
        let engine = self.engine()?;
        py.detach(|| engine.checkpoint_if_due())
            .map_err(|e| raise(&engine, e))
    }

    fn checkpoints<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let state = self.engine()?.checkpoints();
        let out = PyDict::new(py);
        out.set_item("done", state.done)?;
        out.set_item("failed", state.failed)?;
        out.set_item("failure", state.failure)?;
        out.set_item("age", state.last.elapsed().as_secs_f64())?;
        out.set_item("took", state.took.as_secs_f64())?;
        Ok(out)
    }

    /// Keep a copy of the log in `dir`. `archive_step` brings it up to date.
    /// Returns how it goes on from what was there: "continued", "gap" or "new
    /// history".
    fn start_archive(&self, py: Python<'_>, dir: PathBuf) -> PyResult<&'static str> {
        let engine = self.engine()?;
        let start = py.detach(|| engine.start_archive(&dir)).map_err(to_py)?;
        Ok(match start {
            ArchiveStart::Continued => "continued",
            ArchiveStart::Gap => "gap",
            ArchiveStart::NewHistory => "new history",
        })
    }

    fn archive_step(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.archive_step()).map_err(to_py)
    }

    /// Bytes of log that the archive does not have yet, or None without one.
    fn archive_behind(&self, py: Python<'_>) -> PyResult<Option<u64>> {
        let engine = self.engine()?;
        Ok(py.detach(|| engine.archive_behind()))
    }

    /// Where the log that the archive does not have yet begins (everything
    /// before is archived, the rest is kept until it is), or None without one.
    fn archive_upto(&self, py: Python<'_>) -> PyResult<Option<u64>> {
        let engine = self.engine()?;
        Ok(py.detach(|| engine.archive_upto()))
    }

    fn start_compaction(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.start_compaction());
        Ok(())
    }

    fn is_compacting(&self, py: Python<'_>) -> PyResult<bool> {
        let engine = self.engine()?;
        Ok(py.detach(|| engine.is_compacting()))
    }

    /// Move about `budget` pages. Returns (finished, pages moved so far,
    /// pages looked at so far, pages of the file).
    fn compact_step(&self, py: Python<'_>, budget: usize) -> PyResult<(bool, u64, u64, u64)> {
        let engine = self.engine()?;
        let step = py
            .detach(|| engine.compact_step(budget))
            .map_err(|e| raise(&engine, e))?;
        Ok((step.finished, step.moved, step.looked, step.pages))
    }

    /// The trees that exist as of `ts`.
    #[pyo3(signature = (ts = None))]
    fn trees(&self, py: Python<'_>, ts: Option<u64>) -> PyResult<Vec<u64>> {
        let engine = self.engine()?;
        py.detach(|| engine.trees(ts))
            .map_err(|e| raise(&engine, e))
    }

    /// Verify one tree as of `ts`.
    #[pyo3(signature = (tree, ts = None))]
    fn check_one(&self, py: Python<'_>, tree: u64, ts: Option<u64>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.check_one(tree, ts))
            .map_err(|e| raise(&engine, e))
    }

    /// Do without the damaged free list until a compaction makes a new one.
    fn give_up_free_list(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.give_up_free_list())
            .map_err(|e| raise(&engine, e))
    }

    /// Account for every page: (used, free, lost).
    fn check_space(&self, py: Python<'_>) -> PyResult<(u64, u64, u64)> {
        let engine = self.engine()?;
        let space = py
            .detach(|| engine.check_space())
            .map_err(|e| raise(&engine, e))?;
        Ok((space.used, space.free, space.lost))
    }

    /// Verify the free list alone, if a damaged tree keeps `check_space` from it.
    fn check_free_list(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.check_free_list())
            .map_err(|e| raise(&engine, e))
    }

    /// Check up to `pages` pages on the disk, beginning with page `at`. Returns
    /// (pages checked, pages healed, pages damaged, where to go on). At the end of
    /// the file, there is nothing to go on with: `None`.
    fn scrub(&self, py: Python<'_>, at: u64, pages: u64) -> PyResult<Scrub> {
        let engine = self.engine()?;
        let step = py
            .detach(|| engine.scrub(at, pages))
            .map_err(|e| raise(&engine, e))?;
        Ok((step.checked, step.healed, step.damaged, step.next))
    }

    /// Copy the cluster into the empty folder `dir`. `since`: only pages
    /// changed since there. `key`: (provider, secret) that open the copy.
    /// Returns the facts for its manifest.
    #[pyo3(signature = (dir, since = None, key = None))]
    fn backup<'py>(
        &self,
        py: Python<'py>,
        dir: PathBuf,
        since: Option<u64>,
        key: Option<(String, Option<PyBackedBytes>)>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let engine = self.engine()?;
        let key = key
            .map(|(provider, secret)| key_source(&provider, secret.as_deref()))
            .transpose()?;
        let report = py
            .detach(|| engine.backup(&dir, since, key.as_ref()))
            .map_err(|e| raise(&engine, e))?;
        let out = PyDict::new(py);
        out.set_item("history", report.history)?;
        out.set_item("from", report.from)?;
        out.set_item("to", report.to)?;
        out.set_item("page_size", report.page_size)?;
        out.set_item("page_count", report.page_count)?;
        out.set_item("pages", report.pages)?;
        out.set_item("last_ts", report.last_ts)?;
        out.set_item("last_time", report.last_time)?;
        out.set_item("encrypted", report.encrypted)?;
        let files = PyDict::new(py);
        for file in report.files {
            let facts = PyDict::new(py);
            facts.set_item("size", file.size)?;
            facts.set_item("sha256", file.sha256)?;
            files.set_item(file.name, facts)?;
        }
        out.set_item("files", files)?;
        Ok(out)
    }

    /// Verify every tree; returns {tree: entry count}.
    fn check<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let engine = self.engine()?;
        let trees = py
            .detach(|| engine.check())
            .map_err(|e| raise(&engine, e))?;
        let out = PyDict::new(py);
        for (tree, entries) in trees {
            out.set_item(tree, entries)?;
        }
        Ok(out)
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let engine = self.engine()?;
        // It waits for the structure latch: without the GIL, so that a commit
        // or vacuum holding the latch stops no other Python thread.
        let s = py.detach(|| engine.stats());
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
        out.set_item("last_ts", s.last_ts)?;
        out.set_item("visible_ts", s.visible_ts)?;
        out.set_item("snapshots", s.snapshots)?;
        out.set_item("oldest_snapshot_ts", s.oldest_snapshot_ts)?;
        out.set_item("commits", s.commits)?;
        out.set_item("wal_syncs", s.wal_syncs)?;
        out.set_item("sync_times", summary_dict(py, &s.sync_times)?)?;
        let held = PyDict::new(py);
        let waited = PyDict::new(py);
        for (i, holder) in Holder::ALL.iter().enumerate() {
            held.set_item(holder.name(), summary_dict(py, &s.latch.held[i])?)?;
            waited.set_item(holder.name(), summary_dict(py, &s.latch.waited[i])?)?;
        }
        waited.set_item("read", summary_dict(py, &s.latch.read_waited)?)?;
        out.set_item("latch_held", held)?;
        out.set_item("latch_waited", waited)?;
        out.set_item("wal_written", s.wal_written)?;
        out.set_item("last_commit_time", s.last_commit_time)?;
        out.set_item("dirty_pages", s.dirty_pages)?;
        out.set_item("history", hex(&s.history))?;
        Ok(out)
    }

    /// Pages of the data file.
    fn page_count(&self, py: Python<'_>) -> PyResult<u64> {
        let engine = self.engine()?;
        Ok(py.detach(|| engine.page_count()))
    }

    /// Make everything durable, checkpoint and release the cluster lock.
    /// Idempotent. Returns why the checkpoint failed, if it did: that loses
    /// nothing.
    fn close(&self, py: Python<'_>) -> PyResult<Option<String>> {
        let taken = self
            .inner
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(engine) = taken else {
            return Ok(None);
        };
        let failure = py
            .detach(|| match Arc::try_unwrap(engine) {
                Ok(engine) => engine.close(),
                // Another thread is mid-call: the lock goes when that ends.
                Err(shared) => shared.finish(),
            })
            .map_err(to_py)?;
        Ok(failure.map(|e| e.to_string()))
    }
}

/// Make a cluster from backups: the full one, then the incremental ones on
/// top, in order. `end`: where the log of the last one ends. `until`: ("time",
/// microseconds since 1970) or ("ts", commit timestamp). Returns (last commit
/// timestamp, its time, whether the log reached `until`).
#[pyfunction]
#[pyo3(signature = (backups, target, *, end, archive = None, until = None, encryption = None,
                    cache_pages = 4096))]
#[allow(clippy::too_many_arguments)]
fn restore(
    py: Python<'_>,
    backups: Vec<PathBuf>,
    target: PathBuf,
    end: u64,
    archive: Option<PathBuf>,
    until: Option<(String, u64)>,
    encryption: Option<RawKey>,
    cache_pages: usize,
) -> PyResult<(u64, u64, bool)> {
    let until = until.map(|(kind, value)| match kind.as_str() {
        "time" => Ok(Until::Time(value)),
        "ts" => Ok(Until::Ts(value)),
        other => Err(PyValueError::new_err(format!(
            "unknown point {other:?}; use \"time\" or \"ts\""
        ))),
    });
    let until = until.transpose()?;
    let key = encryption.map(key_options).transpose()?;
    let mut options = EngineOptions::default();
    options.store.pager.cache_pages = cache_pages;
    let plan = Plan {
        backups: &backups,
        end,
        archive: archive.as_deref(),
        until,
        key: key.as_ref(),
        options,
    };
    let restored = py
        .detach(|| {
            let vfs: Arc<dyn Vfs> = Arc::new(OsVfs::new());
            senorita_core::restore::restore(&vfs, &target, &plan)
        })
        .map_err(to_py)?;
    Ok((restored.last_ts, restored.last_time, restored.reached))
}

/// What `Salvage.rows` returns: entries, how many were lost, whether they were
/// the last, and the keys of those whose value may be older than it was.
type SalvagedRows<'py> = (Bound<'py, PyList>, u64, bool, Vec<Bound<'py, PyBytes>>);

/// A damaged cluster, opened for reading what is left of it.
#[pyclass(frozen, name = "Salvage", module = "senorita._core")]
struct PySalvage {
    inner: Mutex<Option<Salvage>>,
}

impl PySalvage {
    fn lock(&self) -> MutexGuard<'_, Option<Salvage>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Run `f` without the GIL: another thread may be reading.
    fn with<T: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut Salvage) -> T + Send,
    ) -> PyResult<T> {
        let done = py.detach(|| self.lock().as_mut().map(f));
        done.ok_or_else(closed_error)
    }
}

#[pymethods]
impl PySalvage {
    #[new]
    #[pyo3(signature = (path, owner, encryption = None))]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        owner: &str,
        encryption: Option<RawKey>,
    ) -> PyResult<Self> {
        let key = encryption.map(key_options).transpose()?;
        let salvage = py
            .detach(|| Salvage::open(&OsVfs::new(), &path, owner, key.as_ref()))
            .map_err(to_py)?;
        Ok(Self {
            inner: Mutex::new(Some(salvage)),
        })
    }

    /// What was found: counts of pages, damaged pages, leaves of unknown
    /// trees, commits in the log, damaged or missing places in it, and bytes
    /// at its end that cannot be read.
    fn found<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let found = self.with(py, |s| s.found())?;
        let out = PyDict::new(py);
        out.set_item("pages", found.pages)?;
        out.set_item("damaged_pages", found.damaged_pages)?;
        out.set_item("unknown_leaves", found.unknown_leaves)?;
        out.set_item("log_records", found.log_records)?;
        out.set_item("log_gaps", found.log_gaps)?;
        out.set_item("log_tail", found.log_tail)?;
        Ok(out)
    }

    /// The trees that have entries left.
    fn trees(&self, py: Python<'_>) -> PyResult<Vec<u64>> {
        self.with(py, |s| s.trees())
    }

    /// Whether a leaf of the tree is missing, as far as those beside it say.
    fn is_torn(&self, py: Python<'_>, tree: u64) -> PyResult<bool> {
        self.with(py, |s| s.is_torn(tree))
    }

    /// Start to read a tree: call `rows` until it is done.
    fn start(&self, py: Python<'_>, tree: u64) -> PyResult<()> {
        self.with(py, |s| s.start(tree))
    }

    /// The next entries: ([(key, value)], keys whose value is lost, whether
    /// these were the last ones, [keys of those entries whose value may be
    /// older than it was]).
    fn rows<'py>(
        &self,
        py: Python<'py>,
        limit: usize,
        max_bytes: usize,
    ) -> PyResult<SalvagedRows<'py>> {
        let rescued = self.with(py, |s| s.rows(limit, max_bytes))?;
        let unsure = rescued.unsure.iter().map(|k| PyBytes::new(py, k));
        let unsure = unsure.collect();
        Ok((
            bytes_list(
                py,
                rescued
                    .rows
                    .iter()
                    .map(|(k, v)| (k.as_slice(), v.as_slice())),
            )?,
            rescued.lost,
            rescued.done,
            unsure,
        ))
    }

    /// Let go of the cluster's lock.
    fn close(&self, py: Python<'_>) {
        py.detach(|| self.lock().take());
    }
}

/// How long something took, many times over: cheap, thread-safe, fixed size.
#[pyclass(frozen, name = "Histogram", module = "senorita._core")]
struct PyHistogram {
    inner: Histogram,
}

#[pymethods]
impl PyHistogram {
    #[new]
    fn new() -> Self {
        Self {
            inner: Histogram::default(),
        }
    }

    fn record(&self, nanoseconds: u64) {
        self.inner.record(nanoseconds);
    }

    /// `count`, and in seconds `sum`, `max`, `p50`, `p95`, `p99`, `p999`.
    fn summary<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        summary_dict(py, &self.inner.summary())
    }
}

#[pymodule(gil_used = false)]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", senorita_core::VERSION)?;
    m.add_function(wrap_pyfunction!(crc32c, m)?)?;
    m.add_function(wrap_pyfunction!(codec::encode_record, m)?)?;
    m.add_function(wrap_pyfunction!(codec::new_records, m)?)?;
    m.add_class::<codec::Decoder>()?;
    m.add_function(wrap_pyfunction!(keys::encode_key, m)?)?;
    m.add_function(wrap_pyfunction!(ids::new_id, m)?)?;
    m.add_function(wrap_pyfunction!(ids::uuid7, m)?)?;
    m.add_class::<group::Grouper>()?;
    m.add_class::<entries::IndexKeys>()?;
    m.add_class::<matcher::Matcher>()?;
    m.add_function(wrap_pyfunction!(objects::use_classes, m)?)?;
    m.add_function(wrap_pyfunction!(objects::as_record, m)?)?;
    m.add_class::<objects::FieldsAsAttributes>()?;
    m.add_function(wrap_pyfunction!(restore, m)?)?;
    m.add_class::<PyEngine>()?;
    m.add("NotAtOnce", m.py().get_type::<NotAtOnce>())?;
    m.add_class::<PyHistogram>()?;
    m.add_class::<pattern::PyRegex>()?;
    m.add_class::<Sorter>()?;
    m.add_class::<PySalvage>()?;
    Ok(())
}
