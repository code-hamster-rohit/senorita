//! The entries of stored records in an index (M7 design, step 10).
//!
//! `_indexes.index_keys()` says which entries a decoded record has. `IndexKeys` finds
//! the same ones in the bytes of a stored record, and makes no Python object but the
//! keys. It leaves to Python: a record that the decoder would refuse or read in Python,
//! a value whose key Python makes (an integer beyond 128 bits), and an entry with two
//! lists, which is an error.

use std::collections::HashSet;
use std::mem::take;
use std::ops::Range;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyFrozenSet, PyList};

use senorita_core::room::reserve;

use crate::codec::{T_BYTES, T_DICT, T_LIST, T_STR};
use crate::gil::SMALL_READ;
use crate::keys::{END, K_LIST, K_NULL};
use crate::matcher::{Found, count, fields_of, key_of, resolve, skip, walk};

/// `None`: the record is for Python.
type Usual<T = ()> = Option<T>;

/// One field of an index.
struct Field {
    path: String,
    /// `IndexKeys::names[i]`, and the names after it.
    first: usize,
    rest: Vec<Vec<u8>>,
    descending: bool,
}

/// The keys of a value, without what an entry adds to them.
struct Key {
    /// Where it stands in `Scratch::bytes`.
    at: Range<usize>,
    /// It counts as no value at all (`_indexes.NOTHING`).
    nothing: bool,
}

/// What looking at a record needs, kept from one record to the next.
#[derive(Default)]
struct Scratch {
    top: Vec<Option<usize>>,
    /// Where a path leads.
    found: Vec<usize>,
    bytes: Vec<u8>,
    keys: Vec<Key>,
    /// The `keys` of each field.
    fields: Vec<Range<usize>>,
}

/// The entries that were made: their keys stand one after another in `bytes`.
#[derive(Default)]
struct Made {
    bytes: Vec<u8>,
    /// Where each key stands, and the number of the record that it leads to.
    keys: Vec<(Range<usize>, usize)>,
    /// A record has a list in one of the fields, or several values.
    multikey: bool,
    /// The numbers of the fields that hold a text in some record (`_texts.py`).
    texts: Vec<usize>,
}

impl Made {
    fn key(&self, n: usize) -> &[u8] {
        &self.bytes[self.keys[n].0.clone()]
    }

    fn sort(&mut self) {
        let Self { bytes, keys, .. } = self;
        keys.sort_unstable_by(|a, b| bytes[a.0.clone()].cmp(&bytes[b.0.clone()]));
    }
}

impl Scratch {
    /// The key of the value at `pos`, for a field in this direction.
    fn add(&mut self, data: &[u8], pos: usize, descending: bool) -> Usual {
        let from = self.bytes.len();
        key_of(data, pos, &mut self.bytes, 0)?;
        self.end(from, descending);
        Some(())
    }

    fn end(&mut self, from: usize, descending: bool) {
        let key = &mut self.bytes[from..];
        let nothing = matches!(key, [K_NULL] | [K_LIST, END]);
        if descending {
            for byte in key {
                *byte = !*byte;
            }
        }
        self.keys.push(Key {
            at: from..self.bytes.len(),
            nothing,
        });
    }
}

/// The entries of the records of a collection in one index.
#[pyclass(frozen, module = "senorita._core")]
pub struct IndexKeys {
    names: Vec<Vec<u8>>,
    fields: Vec<Field>,
    unique: bool,
    /// The paths of all the fields.
    paths: Py<PyFrozenSet>,
}

impl IndexKeys {
    /// Adds the entries of the record `data` with the primary key `pk`, which is the one
    /// with this `number`. They are in order: only one field has more than one value.
    fn add(
        &self,
        data: &[u8],
        pk: &[u8],
        number: usize,
        scratch: &mut Scratch,
        made: &mut Made,
    ) -> Usual {
        if !fields_of(data, &self.names, &mut scratch.top, true) {
            return None;
        }
        scratch.bytes.clear();
        scratch.keys.clear();
        scratch.fields.clear();
        let (mut several, mut most) = (0, 1);
        for (n, field) in self.fields.iter().enumerate() {
            let from = scratch.keys.len();
            let (list, text) = Self::values(data, field, scratch)?;
            if list {
                several += 1;
                let Scratch { bytes, keys, .. } = scratch;
                let of = |key: &Key| &bytes[key.at.clone()];
                keys[from..].sort_unstable_by(|a, b| of(a).cmp(of(b)));
                let mut end = from + 1;
                for next in from + 1..keys.len() {
                    if of(&keys[next]) != of(&keys[end - 1]) {
                        keys.swap(end, next);
                        end += 1;
                    }
                }
                keys.truncate(end);
                most = end - from;
            }
            if text && !made.texts.contains(&n) {
                made.texts.push(n);
            }
            scratch.fields.push(from..scratch.keys.len());
        }
        if several > 1 {
            return None; // Python says what is wrong
        }
        made.multikey |= several > 0;
        for turn in 0..most {
            reserve(&mut made.bytes, scratch.bytes.len() + pk.len());
            reserve(&mut made.keys, 1);
            let from = made.bytes.len();
            let mut nothing = false;
            for of in &scratch.fields {
                let key = &scratch.keys[of.start + if of.len() > 1 { turn } else { 0 }];
                made.bytes.extend_from_slice(&scratch.bytes[key.at.clone()]);
                nothing |= key.nothing;
            }
            if nothing || !self.unique {
                made.bytes.extend_from_slice(pk);
            }
            made.keys.push((from..made.bytes.len(), number));
        }
        Some(())
    }

    /// Adds the keys of the values that the index has for `field` to `scratch.keys`.
    /// Returns whether there is a list, or several values, and whether there is a text.
    fn values(data: &[u8], field: &Field, scratch: &mut Scratch) -> Usual<(bool, bool)> {
        scratch.found.clear();
        if let Some(pos) = scratch.top[field.first] {
            match resolve(data, pos, &field.rest) {
                Found::At(pos) => scratch.found.push(pos),
                Found::Missing => {}
                Found::Unknown => {
                    let (rest, found) = (&field.rest, &mut scratch.found);
                    walk(data, pos, rest, found, &mut HashSet::new())?;
                }
            }
        }
        if scratch.found.is_empty() {
            let from = scratch.bytes.len();
            scratch.bytes.push(K_NULL);
            scratch.end(from, field.descending);
            return Some((false, false));
        }
        let (mut list, mut text) = (scratch.found.len() > 1, false);
        for at in 0..scratch.found.len() {
            let pos = scratch.found[at];
            match *data.get(pos)? {
                T_LIST => {
                    list = true;
                    let (n, mut item) = count(data, pos + 1)?;
                    if n == 0 {
                        scratch.add(data, pos, field.descending)?;
                    }
                    for _ in 0..n {
                        scratch.add(data, item, field.descending)?;
                        item = skip(data, item)?;
                    }
                }
                tag => {
                    text |= matches!(tag, T_STR | T_BYTES | T_DICT);
                    scratch.add(data, pos, field.descending)?;
                }
            }
        }
        Some((list, text))
    }

    /// The entries of one record, in order; none without a record.
    fn one(&self, data: Option<&[u8]>, pk: &[u8], scratch: &mut Scratch) -> Usual<Made> {
        let mut made = Made::default();
        if let Some(data) = data {
            self.add(data, pk, 0, scratch, &mut made)?;
        }
        Some(made)
    }

    /// The entries of many records, in order. `None` also if two of them have the same
    /// value in a unique index: Python finds out which.
    fn all(&self, records: &[(PyBackedBytes, PyBackedBytes)]) -> Usual<Made> {
        let (mut scratch, mut made) = (Scratch::default(), Made::default());
        for (number, (pk, data)) in records.iter().enumerate() {
            self.add(data, pk, number, &mut scratch, &mut made)?;
        }
        made.sort();
        let twice = |n| made.key(n) == made.key(n - 1);
        (!(self.unique && (1..made.keys.len()).any(twice))).then_some(made)
    }

    /// The paths of the fields with these numbers.
    fn paths<'py>(&self, py: Python<'py>, numbers: &[usize]) -> PyResult<Bound<'py, PyFrozenSet>> {
        if numbers.len() == self.fields.len() {
            return Ok(self.paths.bind(py).clone());
        }
        PyFrozenSet::new(py, numbers.iter().map(|&n| &self.fields[n].path))
    }
}

#[pymethods]
impl IndexKeys {
    #[new]
    fn new(py: Python<'_>, fields: Vec<(String, i64)>, unique: bool) -> PyResult<Self> {
        let mut names: Vec<Vec<u8>> = Vec::new();
        let mut read = Vec::with_capacity(fields.len());
        for (path, direction) in fields {
            let mut parts = path.split('.').map(|part| part.as_bytes().to_vec());
            let name = parts.next().unwrap_or_default();
            let rest = parts.collect();
            let first = names.iter().position(|known| *known == name);
            read.push(Field {
                first: first.unwrap_or(names.len()),
                rest,
                descending: direction < 0,
                path,
            });
            if first.is_none() {
                names.push(name);
            }
        }
        let paths = PyFrozenSet::new(py, read.iter().map(|field| &field.path))?.unbind();
        Ok(Self {
            names,
            fields: read,
            unique,
            paths,
        })
    }

    /// What the index has to change when the stored record with the primary key `pk` goes
    /// from `old` to `new`: the keys that go and those that come, in order. Then whether
    /// `new` has a list, or several values, in a field, and the fields where it has a text.
    #[allow(clippy::type_complexity)]
    #[pyo3(signature = (pk, old, new))]
    fn change<'py>(
        &self,
        py: Python<'py>,
        pk: &[u8],
        old: Option<&[u8]>,
        new: Option<&[u8]>,
    ) -> PyResult<
        Option<(
            Bound<'py, PyList>,
            Bound<'py, PyList>,
            bool,
            Bound<'py, PyFrozenSet>,
        )>,
    > {
        let mut scratch = Scratch::default();
        let Some(before) = self.one(old, pk, &mut scratch) else {
            return Ok(None);
        };
        let Some(after) = self.one(new, pk, &mut scratch) else {
            return Ok(None);
        };
        let (go, come) = (PyList::empty(py), PyList::empty(py));
        let (mut a, mut b) = (0, 0);
        while a < before.keys.len() || b < after.keys.len() {
            let gone = (a < before.keys.len()).then(|| before.key(a));
            let new = (b < after.keys.len()).then(|| after.key(b));
            match (gone, new) {
                (Some(gone), Some(new)) if gone == new => (a, b) = (a + 1, b + 1),
                (Some(gone), new) if new.is_none_or(|new| gone < new) => {
                    go.append(PyBytes::new(py, gone))?;
                    a += 1;
                }
                (_, Some(new)) => {
                    come.append(PyBytes::new(py, new))?;
                    b += 1;
                }
                _ => unreachable!("one of them is left"),
            }
        }
        let texts = self.paths(py, &after.texts)?;
        Ok(Some((go, come, after.multikey, texts)))
    }

    /// The entries of these stored records, with the primary keys `pks`, in order: the key
    /// of each, and the primary key that it leads to. Then as `change()`, for all of them.
    /// `None` also if two of them have the same value in a unique index.
    #[allow(clippy::type_complexity)]
    fn many<'py>(
        &self,
        py: Python<'py>,
        pks: &Bound<'py, PyList>,
        records: &Bound<'py, PyList>,
    ) -> PyResult<
        Option<(
            Bound<'py, PyList>,
            Bound<'py, PyList>,
            bool,
            Bound<'py, PyFrozenSet>,
        )>,
    > {
        if pks.len() != records.len() {
            return Err(PyValueError::new_err("each record needs one key"));
        }
        let mut read = Vec::new();
        reserve(&mut read, pks.len());
        for (pk, record) in pks.iter().zip(records.iter()) {
            read.push((pk.extract()?, record.extract()?));
        }
        let made = if read.len() <= SMALL_READ {
            self.all(&read)
        } else {
            py.detach(|| self.all(&read))
        };
        let Some(mut made) = made else {
            return Ok(None);
        };
        let keys = PyList::new(
            py,
            (0..made.keys.len()).map(|n| PyBytes::new(py, made.key(n))),
        )?;
        let holders = PyList::new(
            py,
            take(&mut made.keys)
                .into_iter()
                .map(|(_, number)| pks.get_item(number))
                .collect::<PyResult<Vec<_>>>()?,
        )?;
        let texts = self.paths(py, &made.texts)?;
        Ok(Some((keys, holders, made.multikey, texts)))
    }
}
