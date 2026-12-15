//! `senorita._core`: the compiled extension module.
//!
//! Only thin bindings live here; the engine itself is in `senorita-core`.
//! Rules (readme section 8.1): release the GIL during real work (and only
//! then, see [`SMALL_READ`]), cross the boundary rarely, and never let a Rust
//! panic reach Python.

use std::borrow::Cow;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};

use senorita_core::Error;
use senorita_core::crypto::{Cipher, Cost, KeySource, Secret, Zeroizing};
use senorita_core::engine::{Durability, Engine, EngineOptions, KeyOptions, KeyRange, Op, Reader};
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

/// Memory a compiled pattern may use.
const REGEX_SIZE_LIMIT: usize = 1 << 20;

/// A regular expression that always matches in linear time (no ReDoS).
///
/// Rust's `regex` syntax: no backreferences and no look-around, which is what
/// makes linear time possible. Flags: `i` (ignore case), `m` (multi-line),
/// `s` (dot matches newline), `x` (ignore whitespace and allow comments).
#[pyclass(frozen, name = "Regex", module = "senorita._core")]
struct PyRegex {
    inner: regex::Regex,
    pattern: String,
    flags: String,
}

#[pymethods]
impl PyRegex {
    #[new]
    #[pyo3(signature = (pattern, flags = "", max_length = 4096))]
    fn new(pattern: &str, flags: &str, max_length: usize) -> PyResult<Self> {
        if pattern.len() > max_length {
            return Err(senorita_error(
                "ResourceLimitExceeded",
                format!("regex pattern longer than max_regex_length ({max_length} bytes)"),
            ));
        }
        let mut builder = regex::RegexBuilder::new(pattern);
        builder.size_limit(REGEX_SIZE_LIMIT);
        for flag in flags.chars() {
            match flag {
                'i' => builder.case_insensitive(true),
                'm' => builder.multi_line(true),
                's' => builder.dot_matches_new_line(true),
                'x' => builder.ignore_whitespace(true),
                _ => {
                    return Err(senorita_error(
                        "ValidationError",
                        "unknown regex option; use i, m, s or x".to_string(),
                    ));
                }
            };
        }
        let inner = builder.build().map_err(|e| {
            // The pattern may be a user's input, and errors get logged, so
            // only say what is wrong with it. A syntax error quotes it first;
            // its last line is the reason.
            let reason = match &e {
                regex::Error::CompiledTooBig(_) => "pattern too complex".to_string(),
                other => other
                    .to_string()
                    .rsplit_once("\nerror: ")
                    .map_or_else(|| "syntax error".to_string(), |(_, why)| why.to_string()),
            };
            senorita_error(
                "ValidationError",
                format!(
                    "invalid or unsupported regex: {reason}. Senorita matches in linear time, \
                     so backreferences and look-around are not supported"
                ),
            )
        })?;
        Ok(Self {
            inner,
            pattern: pattern.to_owned(),
            flags: flags.to_owned(),
        })
    }

    /// True if the pattern matches anywhere in `text`.
    fn is_match(&self, text: &str) -> bool {
        self.inner.is_match(text)
    }

    #[getter]
    fn pattern(&self) -> &str {
        &self.pattern
    }

    #[getter]
    fn flags(&self) -> &str {
        &self.flags
    }

    fn __repr__(&self) -> String {
        "Regex(...)".to_string() // the pattern may be a user's input
    }
}

/// Build a `senorita.errors.<class>(message)` exception.
fn senorita_error(class: &str, message: String) -> PyErr {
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
        Error::WriteConflict(m) => ("WriteConflict", m.clone()),
        Error::Key(m) => ("EncryptionKeyError", m.clone()),
        Error::SnapshotTooOld(_) => ("InvalidOperation", e.to_string()),
        Error::Io(io) => match io.kind() {
            ErrorKind::WouldBlock => ("ClusterLockedError", io.to_string()),
            ErrorKind::StorageFull => ("DiskFullError", io.to_string()),
            _ => ("StorageError", e.to_string()),
        },
    };
    senorita_error(class, message)
}

fn closed_error() -> PyErr {
    senorita_error("InvalidOperation", "storage engine is closed".to_string())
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

/// Reads of at most this many entries keep the GIL.
///
/// Such a read takes microseconds. Releasing the GIL for it costs more than
/// the read (point reads run twice as fast without), and doing so over and
/// over can starve other threads: each release wakes a thread waiting for the
/// GIL, which restarts that thread's switch-interval timer, and if the
/// releasing thread takes the GIL back before the woken one runs, the waiter
/// never asks for a switch. (That stalled M3 step 3's CI on Linux for over an
/// hour.) Holding the GIL leaves the switching to the interpreter, as for any
/// Python code. Bigger reads, and every read that would wait for a commit,
/// vacuum or checkpoint, still release it.
const SMALL_READ: usize = 256;

/// Run `read`: with the GIL held if `small` and the structure latch is free
/// right now, otherwise with the GIL released.
fn read<T: Send>(
    py: Python<'_>,
    engine: &Engine,
    small: bool,
    read: impl Fn(&Reader<'_>) -> senorita_core::Result<T> + Sync,
) -> senorita_core::Result<T> {
    if small && let Some(reader) = engine.try_reader() {
        return read(&reader);
    }
    py.detach(|| read(&engine.reader()))
}

fn parse_durability(name: &str) -> PyResult<Durability> {
    match name {
        "group" => Ok(Durability::Group),
        "relaxed" => Ok(Durability::Relaxed),
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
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
            return Err(pyo3::exceptions::PyValueError::new_err(format!(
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
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown cipher {other:?}"
        ))),
    }
}

/// (provider, secret, recovery key, cipher).
type RawKey = (String, Option<Vec<u8>>, Option<String>, String);

fn small_limit(limit: Option<usize>) -> bool {
    limit.is_some_and(|n| n <= SMALL_READ)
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
    #[pyo3(signature = (
        path, *, create, page_size, cache_pages, wal_segment_size, checkpoint_wal_size, owner,
        durability = "group", sync_interval = 0.1, encryption = None,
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
    ) -> PyResult<Self> {
        let durability = parse_durability(durability)?;
        let sync_interval = std::time::Duration::try_from_secs_f64(sync_interval)
            .ok()
            .filter(|d| !d.is_zero())
            .ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err(format!(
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
            },
            checkpoint_wal_size,
            durability,
            sync_interval,
        };
        let key = encryption
            .map(|(provider, secret, recovery, cipher)| {
                let secret = secret.map(Zeroizing::new);
                PyResult::Ok(KeyOptions {
                    source: key_source(&provider, secret.as_ref().map(|s| s.as_slice()))?,
                    recovery: recovery.map(Zeroizing::new),
                    cipher: parse_cipher(&cipher)?,
                })
            })
            .transpose()?;
        let engine = py
            .detach(|| {
                let vfs = Arc::new(OsVfs::new());
                Engine::open(vfs, &path, options, create, &owner, key.as_ref())
            })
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
        let value = read(py, &engine, true, |r| r.get(tree, key, ts)).map_err(to_py)?;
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
        let rows = read(py, &engine, small_limit(limit), |r| {
            r.scan(tree, lo, hi, reverse, limit, ts)
        })
        .map_err(to_py)?;
        bytes_list(py, rows)
    }

    /// Like `scan`, stopping once the entries read hold `max_bytes` (at most
    /// one entry more than that). Returns (entries, whether it stopped early).
    #[pyo3(signature = (tree, lo, hi, reverse, limit, max_bytes, ts = None))]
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
        ts: Option<u64>,
    ) -> PyResult<(Bound<'py, PyList>, bool)> {
        let engine = self.engine()?;
        let (rows, more) = read(py, &engine, limit <= SMALL_READ, |r| {
            r.chunk(tree, lo, hi, reverse, limit, max_bytes, ts)
        })
        .map_err(to_py)?;
        Ok((bytes_list(py, rows)?, more))
    }

    /// Several point reads at one timestamp; missing keys give None. With
    /// `max_bytes`, stops once the values hold that much, after at least one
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
        let small = keys.len() <= SMALL_READ;
        let max_bytes = max_bytes.unwrap_or(usize::MAX);
        let values = read(py, &engine, small, |r| {
            r.get_many(tree, &keys, max_bytes, ts)
        })
        .map_err(to_py)?;
        Ok(values
            .into_iter()
            .map(|v| v.map(|v| PyBytes::new(py, &v)))
            .collect())
    }

    /// Index ranges plus the records they point to (at most `limit`), at one
    /// timestamp. Returns ([(primary key, record)], index entries examined).
    #[pyo3(signature = (index, primary, ranges, reverse, dedupe, limit = None, ts = None))]
    #[allow(clippy::too_many_arguments)]
    fn index_fetch<'py>(
        &self,
        py: Python<'py>,
        index: u64,
        primary: u64,
        ranges: Vec<KeyRange>,
        reverse: bool,
        dedupe: bool,
        limit: Option<usize>,
        ts: Option<u64>,
    ) -> PyResult<(Bound<'py, PyList>, u64)> {
        let engine = self.engine()?;
        let (rows, examined) = read(py, &engine, small_limit(limit), |r| {
            r.index_fetch(index, primary, &ranges, reverse, dedupe, limit, ts)
        })
        .map_err(to_py)?;
        Ok((bytes_list(py, rows)?, examined))
    }

    #[pyo3(signature = (tree, ts = None))]
    fn count(&self, py: Python<'_>, tree: u64, ts: Option<u64>) -> PyResult<u64> {
        let engine = self.engine()?;
        py.detach(|| engine.count(tree, ts)).map_err(to_py)
    }

    /// Part of `count`: the keys from `start` on, until about `budget`
    /// versions were examined. Returns (count, key to go on from, or None at
    /// the end). Commits get their turn between two calls.
    #[pyo3(signature = (tree, start, budget, ts = None))]
    fn count_from<'py>(
        &self,
        py: Python<'py>,
        tree: u64,
        start: Option<&[u8]>,
        budget: usize,
        ts: Option<u64>,
    ) -> PyResult<(u64, Option<Bound<'py, PyBytes>>)> {
        let engine = self.engine()?;
        let (count, next) = py
            .detach(|| {
                let reader = engine.next_reader();
                reader.count_from(tree, start, budget, ts)
            })
            .map_err(to_py)?;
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
        self.engine()
            .is_ok_and(|engine| engine.release(snapshot_id))
    }

    /// Commit a batch atomically; returns its commit timestamp. Each op is
    /// (0, tree, key, value) for put, (1, tree, key, None) for delete,
    /// (2, tree, None, None) for drop or (3, tree, key, None) for a check
    /// (validated, never written). With `read_ts` (the batch's snapshot),
    /// raises WriteConflict if a later commit wrote one of its keys; None
    /// skips that check. `durability` ("group": return once durable, or
    /// "relaxed": once written) overrides the engine's mode for this commit.
    #[pyo3(signature = (ops, read_ts = None, durability = None))]
    fn commit(
        &self,
        py: Python<'_>,
        ops: Vec<RawOp>,
        read_ts: Option<u64>,
        durability: Option<&str>,
    ) -> PyResult<u64> {
        let engine = self.engine()?;
        let durability = durability.map(parse_durability).transpose()?;
        let ops = ops
            .into_iter()
            .map(|(kind, tree, key, value)| match (kind, key, value) {
                (0, Some(key), Some(value)) => Ok(Op::Put { tree, key, value }),
                (1, Some(key), None) => Ok(Op::Delete { tree, key }),
                (2, None, None) => Ok(Op::DropTree { tree }),
                (3, Some(key), None) => Ok(Op::Check { tree, key }),
                _ => Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "malformed operation of kind {kind}"
                ))),
            })
            .collect::<PyResult<Vec<_>>>()?;
        py.detach(|| match durability {
            Some(durability) => engine.commit_with(&ops, read_ts, durability),
            None => engine.commit(&ops, read_ts),
        })
        .map_err(to_py)
    }

    /// Remove versions no snapshot can read, looking at about `budget` of
    /// them; call again until "finished" is True for a whole pass.
    #[pyo3(signature = (budget = 10_000))]
    fn vacuum<'py>(&self, py: Python<'py>, budget: usize) -> PyResult<Bound<'py, PyDict>> {
        let engine = self.engine()?;
        let report = py.detach(|| engine.vacuum(budget)).map_err(to_py)?;
        let out = PyDict::new(py);
        out.set_item("examined", report.examined)?;
        out.set_item("removed", report.removed)?;
        out.set_item("trees_freed", report.trees_freed)?;
        out.set_item("finished", report.finished)?;
        Ok(out)
    }

    fn checkpoint(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.checkpoint()).map_err(to_py)
    }

    /// How the cluster is encrypted, or None if it is not.
    fn encryption<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(info) = self.engine()?.encryption() else {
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
        py.detach(|| engine.set_key_source(&source)).map_err(to_py)
    }

    /// A new recovery key, as text.
    fn create_recovery_key(&self, py: Python<'_>) -> PyResult<String> {
        let engine = self.engine()?;
        let key = py.detach(|| engine.create_recovery_key()).map_err(to_py)?;
        Ok(key.to_string())
    }

    /// Replace the master key; returns a new recovery key if there was one.
    #[pyo3(signature = (provider, secret))]
    fn rotate_master_key(
        &self,
        py: Python<'_>,
        provider: &str,
        secret: Option<&[u8]>,
    ) -> PyResult<Option<String>> {
        let (engine, source) = (self.engine()?, key_source(provider, secret)?);
        let key = py.detach(|| engine.rotate_master_key(&source));
        Ok(key.map_err(to_py)?.map(|key| key.to_string()))
    }

    /// Write with a new data key from now on; `reencrypt_step` does the rest.
    fn rotate_data_key(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.rotate_data_key()).map_err(to_py)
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
        py.detach(|| engine.enable_encryption(&key)).map_err(to_py)
    }

    /// Write up to `budget` more pages with the active data key. Returns
    /// (pages looked at, all pages, whether nothing needs an older key now).
    fn reencrypt_step(&self, py: Python<'_>, budget: usize) -> PyResult<(u64, u64, bool)> {
        let engine = self.engine()?;
        let step = py.detach(|| engine.reencrypt_step(budget)).map_err(to_py)?;
        Ok((step.done, step.total, step.finished))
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
        out.set_item("last_ts", s.last_ts)?;
        out.set_item("visible_ts", s.visible_ts)?;
        out.set_item("snapshots", s.snapshots)?;
        out.set_item("oldest_snapshot_ts", s.oldest_snapshot_ts)?;
        out.set_item("commits", s.commits)?;
        out.set_item("wal_syncs", s.wal_syncs)?;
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
    m.add_class::<PyRegex>()?;
    Ok(())
}
