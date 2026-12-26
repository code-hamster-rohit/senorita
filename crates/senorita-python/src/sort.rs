//! Putting stored records in order without decoding them (M7 design, step 10).
//!
//! `shape.compile_sort()` says what *place* a decoded record has in the order that a query
//! asks for: a key for each field of the order. A `Sorter` finds the same place in the
//! bytes of a stored record. It keeps the first records, or all of them, and only what
//! it hands out in the end is ever decoded. A record with something that only Python can
//! read gets its place from there.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};
use std::mem;
use std::vec;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};
use senorita_core::engine::Key;
use senorita_core::room::reserve;

use crate::codec::{Decoder, T_LIST};
use crate::keys::K_NULL;
use crate::matcher::{Found, count, fields_of, key_of, resolve, skip, walk};
use crate::shelf::{Lent, Shelf};

/// So many records are sorted with the GIL held: it is over in less than a millisecond.
const FEW: usize = 4096;
/// Records are decoded together until they hold so many bytes.
const SOME_BYTES: usize = 1 << 20;

/// One field of the order.
struct Field {
    /// `Sorter::names[i]`, and the names after it.
    first: usize,
    rest: Vec<Vec<u8>>,
    descending: bool,
}

/// A record that is kept.
struct Item {
    /// The first bytes of its place: they tell most records apart.
    head: u64,
    /// Its place, its primary key, which decides between equal places, and the record.
    bytes: Box<[u8]>,
    /// Where the primary key begins, and where the record does.
    key: usize,
    record: usize,
}

impl Item {
    /// `place` ends with the primary key, which begins at `key`.
    fn new(place: &[u8], key: usize, record: &[u8]) -> Self {
        let mut head = [0; 8];
        let known = place.len().min(8);
        head[..known].copy_from_slice(&place[..known]);
        Self {
            head: u64::from_be_bytes(head),
            bytes: [place, record].concat().into_boxed_slice(),
            key,
            record: place.len(),
        }
    }

    fn place(&self) -> &[u8] {
        &self.bytes[..self.record]
    }

    fn record(&self) -> &[u8] {
        &self.bytes[self.record..]
    }

    fn entry<'py>(&self, py: Python<'py>) -> Entry<'py> {
        let key = &self.bytes[self.key..self.record];
        (PyBytes::new(py, key), PyBytes::new(py, self.record()))
    }
}

impl Ord for Item {
    fn cmp(&self, other: &Self) -> Ordering {
        let heads = self.head.cmp(&other.head);
        heads.then_with(|| self.place().cmp(other.place()))
    }
}

impl PartialOrd for Item {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Item {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Item {}

/// A primary key and its record.
type Entry<'py> = (Bound<'py, PyBytes>, Bound<'py, PyBytes>);

enum Kept {
    /// All records so far.
    All(Vec<Item>),
    /// The first ones, as many as are wanted, with the last of them on top.
    First(BinaryHeap<Item>),
    /// Those that are not handed out yet, in order.
    InOrder(vec::IntoIter<Item>),
}

pub(crate) struct State {
    kept: Kept,
    /// Bytes of the records that are kept.
    held: usize,
    top: Vec<Option<usize>>,
    /// Where a path leads.
    found: Vec<usize>,
    place: Vec<u8>,
}

/// `None`: Python has to look at the record.
type Usual = Option<()>;

/// Of the keys of two values in a field, one from `from` on and one from `next` on, keeps
/// the one that counts: the least, or the greatest if it is `descending`.
fn keep_one(place: &mut Vec<u8>, from: usize, next: usize, descending: bool) {
    if (place[next..] < place[from..next]) == descending {
        place.truncate(next);
    } else {
        place.drain(from..next);
    }
}

/// Puts the first `most` records (`None`: all) in the `order` of these fields, each with 1
/// or -1. The records that it keeps can have `memory` bytes. `after` is a place and the
/// primary key of the record there: only what comes after it counts.
#[pyclass(frozen, module = "senorita._core")]
pub struct Sorter {
    names: Vec<Vec<u8>>,
    fields: Vec<Field>,
    most: usize,
    memory: usize,
    after: Option<Vec<u8>>,
    state: Shelf<State>,
}

impl Sorter {
    /// For somebody who has more records.
    pub(crate) fn open(&self) -> PyResult<Lent<'_, State>> {
        let state = self.state.lend()?;
        match state.kept {
            Kept::InOrder(_) => Err(finished()),
            _ => Ok(state),
        }
    }

    /// Takes a record that matches; `checked` if the matcher has looked at it, which goes
    /// through all of its bytes. `false`: Python has to say what its place is (`put()`).
    pub(crate) fn take(
        &self,
        state: &mut State,
        key: Key<'_>,
        record: &[u8],
        checked: bool,
    ) -> bool {
        self.find_place(state, record, checked)
            .and_then(|()| self.keep(state, key, record))
            .is_some()
    }

    /// Makes `state.place` the place of `record`.
    fn find_place(&self, state: &mut State, record: &[u8], checked: bool) -> Usual {
        let State {
            top, found, place, ..
        } = state;
        if !fields_of(record, &self.names, top, !checked) {
            return None;
        }
        place.clear();
        for field in &self.fields {
            let from = place.len();
            found.clear();
            if let Some(pos) = top[field.first] {
                match resolve(record, pos, &field.rest) {
                    Found::At(pos) => found.push(pos),
                    Found::Missing => {}
                    Found::Unknown => {
                        walk(record, pos, &field.rest, found, &mut HashSet::new())?;
                    }
                }
            }
            for &pos in found.iter() {
                // A list counts for its elements, but one without any for itself.
                let (n, mut item) = match *record.get(pos)? {
                    T_LIST => count(record, pos + 1)?,
                    _ => (0, pos),
                };
                if n == 0 {
                    item = pos;
                }
                for left in (0..n.max(1)).rev() {
                    let next = place.len();
                    key_of(record, item, place, 0)?;
                    if next > from {
                        keep_one(place, from, next, field.descending);
                    }
                    if left > 0 {
                        item = skip(record, item)?;
                    }
                }
            }
            if place.len() == from {
                place.push(K_NULL); // the field is not there
            }
            if field.descending {
                for byte in &mut place[from..] {
                    *byte = !*byte;
                }
            }
        }
        Some(())
    }

    /// Keeps the record with the place `state.place`, if it is one of the first. `None`: its
    /// primary key is damaged.
    fn keep(&self, state: &mut State, key: Key<'_>, record: &[u8]) -> Usual {
        let State {
            kept, held, place, ..
        } = state;
        if *held > self.memory {
            return Some(()); // it is `full`
        }
        // Most records come after all those that are kept, whatever their primary key is.
        if let Kept::First(first) = kept
            && let Some(last) = first.peek()
            && place[..] > last.bytes[..last.key]
        {
            return Some(());
        }
        let begin = place.len();
        key.append_to(place).ok()?;
        if self.after.as_ref().is_some_and(|after| &*place <= after) {
            return Some(());
        }
        match kept {
            Kept::All(items) if items.len() < self.most => {
                reserve(items, 1);
                items.push(Item::new(place, begin, record));
            }
            Kept::First(first) => {
                let Some(mut last) = first.peek_mut() else {
                    return Some(());
                };
                if place[..] >= *last.place() {
                    return Some(());
                }
                *held -= last.record().len();
                *last = Item::new(place, begin, record);
            }
            _ => return Some(()),
        }
        *held += record.len();
        if let Kept::All(items) = kept
            && items.len() == self.most
        {
            *kept = Kept::First(mem::take(items).into());
        }
        Some(())
    }
}

#[pymethods]
impl Sorter {
    #[new]
    #[pyo3(signature = (order, most, memory, after=None))]
    fn new(
        order: Vec<(Vec<String>, i64)>,
        most: Option<usize>,
        memory: usize,
        after: Option<Vec<u8>>,
    ) -> Self {
        let mut names: Vec<Vec<u8>> = Vec::new();
        let mut fields = Vec::with_capacity(order.len());
        for (path, way) in order {
            let mut parts = path.into_iter().map(String::into_bytes);
            let name = parts.next().unwrap_or_default();
            let first = names.iter().position(|known| *known == name);
            fields.push(Field {
                first: first.unwrap_or(names.len()),
                rest: parts.collect(),
                descending: way < 0,
            });
            if first.is_none() {
                names.push(name);
            }
        }
        Self {
            names,
            fields,
            most: most.unwrap_or(usize::MAX),
            memory,
            after,
            state: Shelf::new(State {
                kept: Kept::All(Vec::new()),
                held: 0,
                top: Vec::new(),
                found: Vec::new(),
                place: Vec::new(),
            }),
        }
    }

    /// Gives it a record that matches. `False`: Python has to say what its place is, with
    /// `put()`.
    #[pyo3(name = "take")]
    fn take_one(&self, key: &[u8], record: &[u8]) -> PyResult<bool> {
        Ok(self.take(&mut *self.open()?, Key::Plain(key), record, false))
    }

    /// Gives it a record that matches, and its place: the keys of the fields, joined.
    fn put(&self, place: &[u8], key: &[u8], record: &[u8]) -> PyResult<()> {
        let mut state = self.open()?;
        state.place.clear();
        state.place.extend_from_slice(place);
        self.keep(&mut state, Key::Plain(key), record);
        Ok(())
    }

    /// Whether what it keeps is more than `memory`. Then it has to stop.
    #[getter]
    fn full(&self) -> PyResult<bool> {
        Ok(self.state.lend()?.held > self.memory)
    }

    /// It has all records. The first ones to come out are those after `skip`.
    fn finish(&self, py: Python<'_>, skip: usize) -> PyResult<()> {
        let mut state = self.open()?;
        let mut items = match mem::replace(&mut state.kept, Kept::All(Vec::new())) {
            Kept::All(items) => items,
            Kept::First(first) => first.into_vec(),
            Kept::InOrder(_) => return Err(finished()),
        };
        if items.len() <= FEW {
            items.sort_unstable();
        } else {
            py.detach(|| items.sort_unstable());
        }
        items.drain(..skip.min(items.len()));
        state.kept = Kept::InOrder(items.into_iter());
        Ok(())
    }

    /// Hands out the next records, up to `most`, each with its key.
    fn rows<'py>(&self, py: Python<'py>, most: usize) -> PyResult<Bound<'py, PyList>> {
        let mut state = self.state.lend()?;
        let rows: Vec<Entry<'py>> = in_order(&mut state)?
            .take(most)
            .map(|item| item.entry(py))
            .collect();
        PyList::new(py, rows)
    }

    /// Hands out the next records, up to `most`, or fewer if they are large: what `decoder`
    /// makes of them, and the key and the bytes of the last one. If one of them is damaged,
    /// that is an error, once those before it are handed out.
    fn documents<'py>(
        &self,
        py: Python<'py>,
        most: usize,
        decoder: &Bound<'py, Decoder>,
    ) -> PyResult<(Bound<'py, PyList>, Option<Entry<'py>>)> {
        let mut state = self.state.lend()?;
        let items = in_order(&mut state)?;
        let decoder = decoder.get();
        let (mut records, mut bytes) = (Vec::new(), 0);
        for item in items.as_slice().iter().take(most) {
            records.push(match decoder.usual(py, item.record()) {
                Some(record) => record,
                None if records.is_empty() => decoder.slowly(&PyBytes::new(py, item.record()))?,
                None => break,
            });
            bytes += item.record().len();
            if bytes >= SOME_BYTES {
                break;
            }
        }
        let last = items.take(records.len()).last();
        let last = last.map(|item| item.entry(py));
        Ok((PyList::new(py, records)?, last))
    }
}

fn finished() -> PyErr {
    PyRuntimeError::new_err("it has finished already")
}

fn in_order(state: &mut State) -> PyResult<&mut vec::IntoIter<Item>> {
    match &mut state.kept {
        Kept::InOrder(items) => Ok(items),
        _ => Err(PyRuntimeError::new_err("it has not finished yet")),
    }
}
