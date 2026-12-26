//! Filters on encoded records (M6 design, step 5).
//!
//! `filter.py` compiles a filter into a predicate over decoded records. For
//! the usual operators it also describes the filter to a `Matcher`, which
//! looks at the bytes of a stored record and makes no Python object: the
//! record matches, it does not, or the matcher cannot tell, and then the
//! Python predicate decides on the decoded record, as before.
//!
//! It cannot tell when the filter has an operator it does not know, when a
//! compared value is an integer beyond 128 bits (whose key Python makes),
//! when a path goes into an array, and when anything in the record is not
//! exactly what the decoder accepts: decoding it then raises the error it
//! always raised. Whenever it answers, it answers as the Python predicate
//! does.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;

use memchr::memmem::Finder;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyFloat, PyInt, PyList, PyString, PyTuple};

use crate::codec::{
    FIRST_MICROS, FORMAT_VERSION, LAST_MICROS, LAST_ORDINAL, MAX_DECODE_DEPTH, T_BIGINT, T_BYTES,
    T_DATE, T_DATETIME, T_DECIMAL, T_DICT, T_FALSE, T_FLOAT, T_INT, T_LIST, T_NONE, T_STR, T_TRUE,
    T_UUID, small_int,
};
use crate::keys::{
    END, K_BOOL, K_BYTES, K_DATE, K_DATETIME, K_DICT, K_LIST, K_NAN, K_NULL, K_POS, K_POS_INF,
    K_STR, K_UUID, K_ZERO, decimal_key, escaped, float_key, int_key,
};
use crate::pattern::PyRegex;

/// The comparison class of every number (`keys.type_class`).
const NUMBER: u8 = K_POS;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Truth {
    No,
    Yes,
    Unknown,
}

impl Truth {
    fn not(self) -> Self {
        match self {
            Truth::No => Truth::Yes,
            Truth::Yes => Truth::No,
            Truth::Unknown => Truth::Unknown,
        }
    }

    fn of(value: bool) -> Self {
        if value { Truth::Yes } else { Truth::No }
    }
}

/// A target compared with stored values as it is, without their keys: a number
/// with stored ints and floats, a str with stored strs.
enum Plain {
    Int(i64),
    Float(f64),
    Str(Vec<u8>),
}

/// How two floats order, as their keys do: NaN is less than all others, and
/// equal to itself.
fn order_floats(a: f64, b: f64) -> Ordering {
    let order = a.partial_cmp(&b);
    order.unwrap_or_else(|| b.is_nan().cmp(&a.is_nan()))
}

/// How an int orders against a float, as their keys do: by their exact values.
/// (Not every large int is a float.)
fn order_numbers(n: i64, x: f64) -> Ordering {
    const END: f64 = 9_223_372_036_854_775_808.0; // 2^63
    if x >= END {
        Ordering::Less
    } else if x >= -END {
        let whole = x.trunc();
        n.cmp(&(whole as i64)).then(order_floats(whole, x))
    } else {
        Ordering::Greater // NaN, too
    }
}

#[derive(Clone, Copy)]
enum Op {
    Gt,
    Gte,
    Lt,
    Lte,
}

/// What stored values are compared with.
struct Target {
    key: Vec<u8>,
    /// The comparison class of `key`: values of others are never equal, less or
    /// greater.
    class: u8,
    plain: Option<Plain>,
}

/// What to look for in a stored text, or in stored bytes.
enum Part {
    Text(Box<Finder<'static>>),
    Bytes(Box<Finder<'static>>),
    /// Neither has such a part.
    None,
}

enum Node {
    All(Vec<Node>),
    Any(Vec<Node>),
    Not(Box<Node>),
    /// Some value at `path` is equal to `target`; a missing field matches if
    /// `missing`.
    Eq {
        path: usize,
        target: Target,
        missing: bool,
    },
    In {
        path: usize,
        keys: HashSet<Vec<u8>>,
        classes: Vec<u8>,
        missing: bool,
    },
    /// Some value at `path` compares with `target` as `op` says.
    Cmp {
        path: usize,
        op: Op,
        target: Target,
    },
    Exists {
        path: usize,
        want: bool,
    },
    /// The value at `path` is of one of the types with these tags, or has such an
    /// element.
    Type {
        path: usize,
        tags: Vec<u8>,
    },
    /// `target in value`: an element of a list, a part of a text or of bytes, or a
    /// name in a dict.
    Contains {
        path: usize,
        target: Target,
        part: Part,
    },
    /// Whether `bool(value)` is `want`; that of a missing field is false.
    Truthy {
        path: usize,
        want: bool,
    },
    /// `test` accepts the record `{"n": [len(value)]}`, or `{"n": []}` for a value
    /// without a length.
    Length {
        path: usize,
        test: Box<Matcher>,
    },
    /// The pattern matches a text at `path`.
    Regex {
        path: usize,
        regex: Arc<regex::Regex>,
    },
    /// What the matcher does not know: the Python predicate decides.
    Unknown,
}

/// Where a path leads in one record.
#[derive(Clone, Copy)]
pub(crate) enum Found {
    Missing,
    /// The position of the value's type tag.
    At(usize),
    /// Through an array: Python looks at its elements.
    Unknown,
}

/// The comparison class of a key (`keys.type_class`).
fn key_class(key: &[u8]) -> u8 {
    match key.first() {
        Some(&tag) if (K_NAN..=K_POS_INF).contains(&tag) => NUMBER,
        Some(&tag) => tag,
        None => 0,
    }
}

/// The comparison class of the key of a stored value, from its type tag.
fn class_of(tag: u8) -> u8 {
    match tag {
        T_NONE => K_NULL,
        T_FALSE | T_TRUE => K_BOOL,
        T_INT | T_FLOAT | T_DECIMAL | T_BIGINT => NUMBER,
        T_STR => K_STR,
        T_BYTES => K_BYTES,
        T_UUID => K_UUID,
        T_DATETIME => K_DATETIME,
        T_DATE => K_DATE,
        T_LIST => K_LIST,
        _ => K_DICT,
    }
}

// --- reading records --------------------------------------------------------------------

pub(crate) fn array<const N: usize>(data: &[u8], pos: usize) -> Option<[u8; N]> {
    data.get(pos..pos.checked_add(N)?)?.try_into().ok()
}

pub(crate) fn count(data: &[u8], pos: usize) -> Option<(usize, usize)> {
    let n = usize::try_from(u32::from_le_bytes(array(data, pos)?)).ok()?;
    Some((n, pos + 4))
}

/// The bytes of a sized value at `pos` (after its tag), and where it ends.
pub(crate) fn sized(data: &[u8], pos: usize) -> Option<(&[u8], usize)> {
    let (n, start) = count(data, pos)?;
    let end = start.checked_add(n)?;
    Some((data.get(start..end)?, end))
}

/// Whether `text` is a Decimal as `str(Decimal)` writes it, so that Python's
/// `Decimal(text)` takes it. Python takes more; the matcher does not vouch
/// for the rest.
fn plain_decimal(text: &[u8]) -> bool {
    let digits = |d: &[u8]| !d.is_empty() && d.iter().all(u8::is_ascii_digit);
    let unsigned = match text {
        [b'-' | b'+', rest @ ..] => rest,
        _ => text,
    };
    if unsigned == b"Infinity" {
        return true;
    }
    for nan in [b"NaN".as_slice(), b"sNaN"] {
        if let Some(payload) = unsigned.strip_prefix(nan) {
            return payload.iter().all(u8::is_ascii_digit);
        }
    }
    let (mantissa, exponent) = match unsigned.iter().position(|&b| b == b'E') {
        Some(i) => (&unsigned[..i], Some(&unsigned[i + 1..])),
        None => (unsigned, None),
    };
    let mantissa_ok = match mantissa.iter().position(|&b| b == b'.') {
        Some(i) => digits(&mantissa[..i]) && mantissa[i + 1..].iter().all(u8::is_ascii_digit),
        None => digits(mantissa),
    };
    let exponent_ok = exponent.is_none_or(|e| {
        let e = match e {
            [b'+' | b'-', rest @ ..] => rest,
            _ => e,
        };
        digits(e) && e.len() <= 17 // with 18, some are out of range
    });
    mantissa_ok && exponent_ok
}

/// Nearly all names, and most texts, are short and plain ASCII. To look for that
/// first makes the question three times faster.
#[inline]
pub(crate) fn is_utf8(text: &[u8]) -> bool {
    text.is_ascii() || std::str::from_utf8(text).is_ok()
}

/// The end of the value at `pos`, checked as the decoder checks it: `None`
/// if the decoder would refuse it, or it is deeper than the matcher goes.
/// `codec::Decoder` checks the fields it leaves out with it, too.
pub(crate) fn check(data: &[u8], pos: usize, depth: usize) -> Option<usize> {
    if depth > MAX_DECODE_DEPTH {
        return None;
    }
    let tag = *data.get(pos)?;
    let at = pos + 1;
    match tag {
        T_NONE | T_FALSE | T_TRUE => Some(at),
        T_INT | T_FLOAT => array::<8>(data, at).map(|_| at + 8),
        T_DATETIME => {
            let micros = i64::from_le_bytes(array(data, at)?);
            (FIRST_MICROS..=LAST_MICROS)
                .contains(&micros)
                .then_some(at + 8)
        }
        T_DATE => {
            let ordinal = i64::from(i32::from_le_bytes(array(data, at)?));
            (1..=LAST_ORDINAL).contains(&ordinal).then_some(at + 4)
        }
        T_UUID => array::<16>(data, at).map(|_| at + 16),
        T_STR => {
            let (text, end) = sized(data, at)?;
            is_utf8(text).then_some(end)
        }
        T_BYTES | T_BIGINT => sized(data, at).map(|(_, end)| end),
        T_DECIMAL => {
            let (text, end) = sized(data, at)?;
            plain_decimal(text).then_some(end)
        }
        T_LIST => {
            let (n, mut item) = count(data, at)?;
            for _ in 0..n {
                item = check(data, item, depth + 1)?;
            }
            Some(item)
        }
        T_DICT => {
            let (n, mut entry) = count(data, at)?;
            for _ in 0..n {
                let (name, value) = sized(data, entry)?;
                if !is_utf8(name) {
                    return None;
                }
                entry = check(data, value, depth + 1)?;
            }
            Some(entry)
        }
        _ => None,
    }
}

/// The end of the value at `pos`, in a record that is well formed.
pub(crate) fn skip(data: &[u8], pos: usize) -> Option<usize> {
    let at = pos + 1;
    match *data.get(pos)? {
        T_NONE | T_FALSE | T_TRUE => Some(at),
        T_INT | T_FLOAT | T_DATETIME => Some(at + 8),
        T_DATE => Some(at + 4),
        T_UUID => Some(at + 16),
        T_LIST => {
            let (n, mut item) = count(data, at)?;
            for _ in 0..n {
                item = skip(data, item)?;
            }
            Some(item)
        }
        T_DICT => {
            let (n, mut entry) = count(data, at)?;
            for _ in 0..n {
                let (_, value) = sized(data, entry)?;
                entry = skip(data, value)?;
            }
            Some(entry)
        }
        _ => sized(data, at).map(|(_, end)| end),
    }
}

/// Goes once through the fields of a stored record, and notes in `top` where those
/// with one of the `names` are: the last one of each, as in the decoded dict. With
/// `careful`, it checks the record as the decoder would. `false`: the decoder would
/// refuse it, or it is deeper than the matcher goes.
#[inline]
pub(crate) fn fields_of(
    data: &[u8],
    names: &[Vec<u8>],
    top: &mut Vec<Option<usize>>,
    careful: bool,
) -> bool {
    if data.first() != Some(&FORMAT_VERSION) || data.get(1) != Some(&T_DICT) {
        return false;
    }
    top.clear();
    top.resize(names.len(), None);
    let Some((n, mut entry)) = count(data, 2) else {
        return false;
    };
    for _ in 0..n {
        let Some((name, value)) = sized(data, entry) else {
            return false;
        };
        if careful && !is_utf8(name) {
            return false;
        }
        if let Some(i) = names.iter().position(|known| known.as_slice() == name) {
            top[i] = Some(value);
        }
        let end = if careful {
            check(data, value, 1)
        } else {
            skip(data, value)
        };
        match end {
            Some(end) => entry = end,
            None => return false,
        }
    }
    entry == data.len()
}

/// The value of the field `name` of the dict at `pos`: the last one, as in
/// the decoded dict. The outer `None`: the record is not well formed.
pub(crate) fn field(data: &[u8], pos: usize, name: &[u8]) -> Option<Option<usize>> {
    let (n, mut entry) = count(data, pos + 1)?;
    let mut found = None;
    for _ in 0..n {
        let (this, value) = sized(data, entry)?;
        if this == name {
            found = Some(value);
        }
        entry = skip(data, value)?;
    }
    Some(found)
}

/// Where `rest` leads from the value at `pos`, in a well-formed record
/// (`paths.resolve`).
pub(crate) fn resolve(data: &[u8], mut pos: usize, rest: &[Vec<u8>]) -> Found {
    for part in rest {
        match data.get(pos) {
            Some(&T_DICT) => match field(data, pos, part) {
                Some(Some(value)) => pos = value,
                Some(None) => return Found::Missing,
                None => return Found::Unknown,
            },
            Some(&T_LIST) => return Found::Unknown,
            Some(_) => return Found::Missing, // a value that is not a dict has no fields
            None => return Found::Unknown,
        }
    }
    Found::At(pos)
}

/// The position in a list that a part of a path names (`paths.position`).
fn position(part: &[u8]) -> Option<usize> {
    if part.is_empty() || part.len() > 9 || !part.iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some(
        part.iter()
            .fold(0, |n, digit| n * 10 + usize::from(digit - b'0')),
    )
}

/// Adds to `found` where `rest` leads from the value at `pos`, also through lists
/// (`paths._walk`). `seen`: the lists that it went into by a position, and how much of
/// the path was left there.
pub(crate) fn walk(
    data: &[u8],
    pos: usize,
    rest: &[Vec<u8>],
    found: &mut Vec<usize>,
    seen: &mut HashSet<(usize, usize)>,
) -> Option<()> {
    let Some((part, after)) = rest.split_first() else {
        found.push(pos);
        return Some(());
    };
    match *data.get(pos)? {
        T_DICT => {
            if let Some(value) = field(data, pos, part)? {
                walk(data, value, after, found, seen)?;
            }
        }
        T_LIST => {
            let (n, first) = count(data, pos + 1)?;
            if let Some(index) = position(part)
                && index < n
            {
                if !seen.insert((pos, rest.len())) {
                    return Some(());
                }
                let mut item = first;
                for _ in 0..index {
                    item = skip(data, item)?;
                }
                walk(data, item, after, found, seen)?;
            }
            let mut item = first;
            for _ in 0..n {
                if *data.get(item)? == T_DICT {
                    walk(data, item, rest, found, seen)?;
                }
                item = skip(data, item)?;
            }
        }
        _ => {}
    }
    Some(())
}

/// The key of the stored value at `pos` (`keys.encode_key` of the decoded
/// value), added to `out`; `None` for those whose key Python makes.
pub(crate) fn key_of(data: &[u8], pos: usize, out: &mut Vec<u8>, depth: usize) -> Option<()> {
    if depth > MAX_DECODE_DEPTH {
        return None;
    }
    let at = pos + 1;
    match *data.get(pos)? {
        T_NONE => out.push(K_NULL),
        T_FALSE => out.extend_from_slice(&[K_BOOL, 0]),
        T_TRUE => out.extend_from_slice(&[K_BOOL, 1]),
        T_INT => int_key(out, i128::from(i64::from_le_bytes(array(data, at)?))),
        T_FLOAT => float_key(out, f64::from_le_bytes(array(data, at)?)),
        T_STR => {
            out.push(K_STR);
            escaped(out, sized(data, at)?.0);
        }
        T_BYTES => {
            out.push(K_BYTES);
            escaped(out, sized(data, at)?.0);
        }
        T_UUID => {
            out.push(K_UUID);
            out.extend_from_slice(&array::<16>(data, at)?);
        }
        T_DATETIME => {
            let micros = i64::from_le_bytes(array(data, at)?);
            out.push(K_DATETIME);
            out.extend_from_slice(&((micros as u64) ^ (1 << 63)).to_be_bytes());
        }
        T_DATE => {
            let ordinal = u32::try_from(i32::from_le_bytes(array(data, at)?)).ok()?;
            out.push(K_DATE);
            out.extend_from_slice(&ordinal.to_be_bytes());
        }
        T_LIST => {
            out.push(K_LIST);
            let (n, mut item) = count(data, at)?;
            for _ in 0..n {
                key_of(data, item, out, depth + 1)?;
                item = skip(data, item)?;
            }
            out.push(END);
        }
        T_DICT => {
            let (n, mut entry) = count(data, at)?;
            let mut fields = Vec::with_capacity(n);
            for _ in 0..n {
                let (name, value) = sized(data, entry)?;
                fields.push((name, value));
                entry = skip(data, value)?;
            }
            // UTF-8 bytes sort like the code points that Python sorts. The
            // sort is stable, so of a name given twice the last comes last:
            // the one the decoded dict keeps.
            fields.sort_by(|a, b| a.0.cmp(b.0));
            out.push(K_DICT);
            for (i, &(name, value)) in fields.iter().enumerate() {
                if fields.get(i + 1).is_some_and(|next| next.0 == name) {
                    continue;
                }
                out.push(K_STR);
                escaped(out, name);
                key_of(data, value, out, depth + 1)?;
            }
            out.push(END);
        }
        T_DECIMAL => decimal_key(out, sized(data, at)?.0)?,
        T_BIGINT => int_key(out, small_int(sized(data, at)?.0)?),
        _ => return None,
    }
    Some(())
}

/// `bool()` of the stored value at `pos`.
fn truthy(data: &[u8], pos: usize) -> Option<bool> {
    let at = pos + 1;
    Some(match *data.get(pos)? {
        T_NONE | T_FALSE => false,
        T_INT => i64::from_le_bytes(array(data, at)?) != 0,
        T_FLOAT => f64::from_le_bytes(array(data, at)?) != 0.0,
        T_BIGINT => sized(data, at)?.0.iter().any(|&byte| byte != 0),
        T_DECIMAL => {
            let mut key = Vec::new();
            decimal_key(&mut key, sized(data, at)?.0)?;
            key != [K_ZERO]
        }
        T_STR | T_BYTES | T_LIST | T_DICT => count(data, at)?.0 != 0,
        _ => true, // True, dates, UUIDs
    })
}

/// `len()` of the stored value at `pos`, if it has one. The outer `None`: the
/// record is not well formed.
fn length(data: &[u8], pos: usize) -> Option<Option<usize>> {
    let at = pos + 1;
    Some(match *data.get(pos)? {
        T_STR => {
            let text = sized(data, at)?.0;
            // The characters: all bytes but those that continue one.
            Some(text.iter().filter(|&&byte| byte & 0xC0 != 0x80).count())
        }
        T_BYTES | T_LIST => Some(count(data, at)?.0),
        T_DICT => {
            let (n, mut entry) = count(data, at)?;
            let mut names = Vec::with_capacity(n.min(1024));
            for _ in 0..n {
                let (name, value) = sized(data, entry)?;
                names.push(name);
                entry = skip(data, value)?;
            }
            // Of a name given twice, the decoded dict keeps one.
            names.sort_unstable();
            names.dedup();
            Some(names.len())
        }
        _ => None,
    })
}

// --- the filter -------------------------------------------------------------------------

/// A path of the filter: the index of its first name in `Matcher::firsts`,
/// and the names after it.
struct Path {
    first: usize,
    rest: Vec<Vec<u8>>,
}

/// What looking at records needs, kept from one record to the next.
#[derive(Default)]
pub(crate) struct Scratch {
    /// Where the value of each of `Matcher::firsts` is in the record.
    top: Vec<Option<usize>>,
    found: Vec<Option<Found>>,
    key: Vec<u8>,
    /// For `Node::Length`: the record that it tests, and what looking at that needs.
    tested: Vec<u8>,
    inner: Option<Box<Scratch>>,
}

/// One record being looked at.
struct Look<'a> {
    data: &'a [u8],
    scratch: &'a mut Scratch,
}

impl Look<'_> {
    fn at(&mut self, paths: &[Path], index: usize) -> Found {
        if let Some(found) = self.scratch.found[index] {
            return found;
        }
        let path = &paths[index];
        let found = match self.scratch.top[path.first] {
            None => Found::Missing,
            Some(pos) => resolve(self.data, pos, &path.rest),
        };
        self.scratch.found[index] = Some(found);
        found
    }

    /// `test` on each value that Python compares: the value, and the elements
    /// of an array (`paths.candidates`). Yes as soon as one says yes.
    fn any_candidate(
        &mut self,
        pos: usize,
        test: &mut dyn FnMut(&mut Self, usize) -> Truth,
    ) -> Truth {
        let itself = test(self, pos);
        if itself == Truth::Yes || self.data.get(pos) != Some(&T_LIST) {
            return itself;
        }
        match self.any_element(pos, test) {
            Truth::No => itself,
            answer => answer,
        }
    }

    /// `test` on each element of the array at `pos`.
    fn any_element(
        &mut self,
        pos: usize,
        test: &mut dyn FnMut(&mut Self, usize) -> Truth,
    ) -> Truth {
        let Some((n, mut item)) = count(self.data, pos + 1) else {
            return Truth::Unknown;
        };
        let mut answer = Truth::No;
        for _ in 0..n {
            match test(self, item) {
                Truth::Yes => return Truth::Yes,
                Truth::Unknown => answer = Truth::Unknown,
                Truth::No => {}
            }
            match skip(self.data, item) {
                Some(next) => item = next,
                None => return Truth::Unknown,
            }
        }
        answer
    }

    /// The key of the value at `pos`, in `self.scratch.key`; `false` if
    /// Python makes it.
    fn key_at(&mut self, pos: usize) -> bool {
        let key = &mut self.scratch.key;
        key.clear();
        key_of(self.data, pos, key, 0).is_some()
    }

    /// `test` on the key of each candidate of the class `class`.
    fn keyed(
        &mut self,
        pos: usize,
        class: impl Fn(u8) -> bool,
        test: impl Fn(&[u8]) -> bool,
    ) -> Truth {
        self.any_candidate(pos, &mut |look: &mut Self, value| {
            if !class(class_of(look.data[value])) {
                Truth::No
            } else if !look.key_at(value) {
                Truth::Unknown
            } else {
                Truth::of(test(&look.scratch.key))
            }
        })
    }

    /// `test` on how the value at `pos` orders against `target`: ints, floats and
    /// strs as they are, everything else by its key.
    fn compared(&mut self, pos: usize, target: &Target, test: impl Fn(Ordering) -> bool) -> Truth {
        let data = self.data;
        let tag = data[pos];
        if class_of(tag) != target.class {
            return Truth::No;
        }
        let int = || array(data, pos + 1).map(i64::from_le_bytes);
        let float = || array(data, pos + 1).map(f64::from_le_bytes);
        let order = match (&target.plain, tag) {
            (Some(Plain::Int(wanted)), T_INT) => int().map(|n| n.cmp(wanted)),
            (Some(Plain::Int(wanted)), T_FLOAT) => {
                float().map(|x| order_numbers(*wanted, x).reverse())
            }
            (Some(Plain::Float(wanted)), T_INT) => int().map(|n| order_numbers(n, *wanted)),
            (Some(Plain::Float(wanted)), T_FLOAT) => float().map(|x| order_floats(x, *wanted)),
            (Some(Plain::Str(wanted)), T_STR) => {
                sized(data, pos + 1).map(|(v, _)| v.cmp(wanted.as_slice()))
            }
            _ => self.key_at(pos).then(|| self.scratch.key.cmp(&target.key)),
        };
        order.map_or(Truth::Unknown, |order| Truth::of(test(order)))
    }

    /// The same for each candidate.
    fn ordered(&mut self, pos: usize, target: &Target, test: impl Fn(Ordering) -> bool) -> Truth {
        self.any_candidate(pos, &mut |look: &mut Self, value| {
            look.compared(value, target, &test)
        })
    }

    /// Whether `target` is in the value at `pos`.
    fn holds(&mut self, pos: usize, target: &Target, part: &Part) -> Truth {
        let data = self.data;
        let found = match (data[pos], part) {
            (T_LIST, _) => {
                return self.any_element(pos, &mut |look: &mut Self, element| {
                    look.compared(element, target, |order| order == Ordering::Equal)
                });
            }
            (T_STR, Part::Text(finder)) | (T_BYTES, Part::Bytes(finder)) => {
                sized(data, pos + 1).map(|(value, _)| finder.find(value).is_some())
            }
            (T_DICT, Part::Text(finder)) => {
                field(data, pos, finder.needle()).map(|value| value.is_some())
            }
            _ => Some(false),
        };
        found.map_or(Truth::Unknown, Truth::of)
    }

    /// What `test` says of the length of the value at `pos` (`None`: it is
    /// missing).
    fn length(&mut self, pos: Option<usize>, test: &Matcher) -> Truth {
        let length = match pos.map_or(Some(None), |pos| length(self.data, pos)) {
            Some(length) => length,
            None => return Truth::Unknown,
        };
        let mut record = std::mem::take(&mut self.scratch.tested);
        record.clear();
        record.extend_from_slice(&[FORMAT_VERSION, T_DICT, 1, 0, 0, 0, 1, 0, 0, 0, b'n']);
        record.extend_from_slice(&[T_LIST, u8::from(length.is_some()), 0, 0, 0]);
        if let Some(length) = length {
            record.push(T_INT);
            record.extend_from_slice(&(length as i64).to_le_bytes());
        }
        let mut inner = self.scratch.inner.take().unwrap_or_default();
        let answer = test.verdict(&record, &mut inner);
        self.scratch.inner = Some(inner);
        self.scratch.tested = record;
        answer
    }

    fn eval(&mut self, matcher: &Matcher, node: &Node) -> Truth {
        match node {
            Node::All(nodes) => {
                let mut unknown = false;
                for node in nodes {
                    match self.eval(matcher, node) {
                        Truth::No => return Truth::No,
                        Truth::Unknown => unknown = true,
                        Truth::Yes => {}
                    }
                }
                if unknown { Truth::Unknown } else { Truth::Yes }
            }
            Node::Any(nodes) => {
                let mut unknown = false;
                for node in nodes {
                    match self.eval(matcher, node) {
                        Truth::Yes => return Truth::Yes,
                        Truth::Unknown => unknown = true,
                        Truth::No => {}
                    }
                }
                if unknown { Truth::Unknown } else { Truth::No }
            }
            Node::Not(node) => self.eval(matcher, node).not(),
            Node::Eq {
                path,
                target,
                missing,
            } => match self.at(&matcher.paths, *path) {
                Found::Unknown => Truth::Unknown,
                Found::Missing => Truth::of(*missing),
                Found::At(pos) => self.ordered(pos, target, |o| o == Ordering::Equal),
            },
            Node::In {
                path,
                keys,
                classes,
                missing,
            } => match self.at(&matcher.paths, *path) {
                Found::Unknown => Truth::Unknown,
                Found::Missing => Truth::of(*missing),
                Found::At(pos) => {
                    self.keyed(pos, |c| classes.contains(&c), |have| keys.contains(have))
                }
            },
            Node::Cmp { path, op, target } => match self.at(&matcher.paths, *path) {
                Found::Unknown => Truth::Unknown,
                Found::Missing => Truth::No,
                Found::At(pos) => self.ordered(pos, target, |o| match op {
                    Op::Gt => o == Ordering::Greater,
                    Op::Gte => o != Ordering::Less,
                    Op::Lt => o == Ordering::Less,
                    Op::Lte => o != Ordering::Greater,
                }),
            },
            Node::Exists { path, want } => match self.at(&matcher.paths, *path) {
                Found::Unknown => Truth::Unknown,
                Found::Missing => Truth::of(!*want),
                Found::At(_) => Truth::of(*want),
            },
            Node::Type { path, tags } => match self.at(&matcher.paths, *path) {
                Found::Unknown => Truth::Unknown,
                Found::Missing => Truth::No,
                Found::At(pos) => self.any_candidate(pos, &mut |look: &mut Self, value| {
                    Truth::of(tags.contains(&look.data[value]))
                }),
            },
            Node::Contains { path, target, part } => match self.at(&matcher.paths, *path) {
                Found::Unknown => Truth::Unknown,
                Found::Missing => Truth::No,
                Found::At(pos) => self.holds(pos, target, part),
            },
            Node::Truthy { path, want } => match self.at(&matcher.paths, *path) {
                Found::Unknown => Truth::Unknown,
                Found::Missing => Truth::of(!*want),
                Found::At(pos) => {
                    truthy(self.data, pos).map_or(Truth::Unknown, |value| Truth::of(value == *want))
                }
            },
            Node::Length { path, test } => match self.at(&matcher.paths, *path) {
                Found::Unknown => Truth::Unknown,
                Found::Missing => self.length(None, test),
                Found::At(pos) => self.length(Some(pos), test),
            },
            Node::Regex { path, regex } => match self.at(&matcher.paths, *path) {
                Found::Unknown => Truth::Unknown,
                Found::Missing => Truth::No,
                Found::At(pos) => self.any_candidate(pos, &mut |look: &mut Self, value| {
                    if look.data[value] != T_STR {
                        return Truth::No;
                    }
                    sized(look.data, value + 1)
                        .and_then(|(text, _)| std::str::from_utf8(text).ok())
                        .map_or(Truth::Unknown, |text| Truth::of(regex.is_match(text)))
                }),
            },
            Node::Unknown => Truth::Unknown,
        }
    }
}

/// A filter, for the bytes of stored records.
///
/// Made from the description that `filter.py` writes (`compile_query`),
/// nested tuples: `("and", [...])`, `("or", [...])`, `("not", node)`,
/// `("eq", parts, key, missing, plain)`, `("in", parts, [key, ...], missing)`,
/// `("cmp", op, parts, key, plain)` with `op` one of `"$gt"`, `"$gte"`,
/// `"$lt"`, `"$lte"`, `("exists", parts, want)`, `("type", parts, tags)` with the
/// type tags of the codec, `("contains", parts, key, plain, part)` with `part` the
/// target itself if it is a str or bytes, else `None`, `("truthy", parts, want)`,
/// `("length", parts, node)` with a node for the record `{"n": [length]}`,
/// `("regex", parts, regex)` with a `Regex`, and `("unknown",)`. `parts` is a tuple
/// of the path's names, `key` an encoded key (`keys.encode_key`), `plain` the
/// target itself if it is an int, a float or a str, else `None`.
#[pyclass(frozen, name = "Matcher", module = "senorita._core")]
pub struct Matcher {
    root: Node,
    paths: Vec<Path>,
    /// The first names of the paths, each once.
    firsts: Vec<Vec<u8>>,
}

/// While a matcher is made: its paths, and their first names.
#[derive(Default)]
struct Paths {
    paths: Vec<(Vec<u8>, Vec<Vec<u8>>)>,
    firsts: Vec<Vec<u8>>,
}

impl Paths {
    fn index(&mut self, parts: &Bound<'_, PyAny>) -> PyResult<usize> {
        let parts: Vec<String> = parts.extract()?;
        let mut parts = parts.into_iter().map(String::into_bytes);
        let first = parts
            .next()
            .ok_or_else(|| PyValueError::new_err("a path needs a name"))?;
        let path = (first, parts.collect::<Vec<_>>());
        if let Some(i) = self.paths.iter().position(|known| *known == path) {
            return Ok(i);
        }
        if !self.firsts.contains(&path.0) {
            self.firsts.push(path.0.clone());
        }
        self.paths.push(path);
        Ok(self.paths.len() - 1)
    }
}

/// The plain target of a node: an int that fits 64 bits, a float, a str, or
/// `None`.
fn plain_of(value: &Bound<'_, PyAny>) -> PyResult<Option<Plain>> {
    if value.is_exact_instance_of::<PyInt>() {
        return Ok(value.extract::<i64>().ok().map(Plain::Int));
    }
    if value.is_exact_instance_of::<PyFloat>() {
        return Ok(Some(Plain::Float(value.extract()?)));
    }
    if let Ok(text) = value.cast_exact::<PyString>() {
        return Ok(Some(Plain::Str(text.to_str()?.as_bytes().to_vec())));
    }
    Ok(None)
}

fn target_of(key: &Bound<'_, PyAny>, plain: &Bound<'_, PyAny>) -> PyResult<Target> {
    let key: Vec<u8> = key.extract()?;
    Ok(Target {
        class: key_class(&key),
        key,
        plain: plain_of(plain)?,
    })
}

fn node_of(spec: &Bound<'_, PyAny>, paths: &mut Paths) -> PyResult<Node> {
    let spec = spec.cast::<PyTuple>()?;
    let kind: String = spec.get_item(0)?.extract()?;
    let nodes = |paths: &mut Paths| -> PyResult<Vec<Node>> {
        let mut out = Vec::new();
        for item in spec.get_item(1)?.try_iter()? {
            out.push(node_of(&item?, paths)?);
        }
        Ok(out)
    };
    Ok(match kind.as_str() {
        "and" => Node::All(nodes(paths)?),
        "or" => Node::Any(nodes(paths)?),
        "not" => Node::Not(Box::new(node_of(&spec.get_item(1)?, paths)?)),
        "eq" => Node::Eq {
            path: paths.index(&spec.get_item(1)?)?,
            target: target_of(&spec.get_item(2)?, &spec.get_item(4)?)?,
            missing: spec.get_item(3)?.extract()?,
        },
        "in" => {
            let keys: Vec<Vec<u8>> = spec.get_item(2)?.extract()?;
            let mut classes: Vec<u8> = keys.iter().map(|k| key_class(k)).collect();
            classes.sort_unstable();
            classes.dedup();
            Node::In {
                path: paths.index(&spec.get_item(1)?)?,
                keys: keys.into_iter().collect(),
                classes,
                missing: spec.get_item(3)?.extract()?,
            }
        }
        "cmp" => {
            let op = match spec.get_item(1)?.extract::<String>()?.as_str() {
                "$gt" => Op::Gt,
                "$gte" => Op::Gte,
                "$lt" => Op::Lt,
                "$lte" => Op::Lte,
                other => {
                    return Err(PyValueError::new_err(format!("unknown comparison {other}")));
                }
            };
            Node::Cmp {
                path: paths.index(&spec.get_item(2)?)?,
                op,
                target: target_of(&spec.get_item(3)?, &spec.get_item(4)?)?,
            }
        }
        "exists" => Node::Exists {
            path: paths.index(&spec.get_item(1)?)?,
            want: spec.get_item(2)?.extract()?,
        },
        "type" => Node::Type {
            path: paths.index(&spec.get_item(1)?)?,
            tags: spec.get_item(2)?.extract()?,
        },
        "contains" => {
            let part = spec.get_item(4)?;
            Node::Contains {
                path: paths.index(&spec.get_item(1)?)?,
                target: target_of(&spec.get_item(2)?, &spec.get_item(3)?)?,
                part: if let Ok(text) = part.cast::<PyString>() {
                    Part::Text(Box::new(Finder::new(text.to_str()?).into_owned()))
                } else if let Ok(bytes) = part.cast::<PyBytes>() {
                    Part::Bytes(Box::new(Finder::new(bytes.as_bytes()).into_owned()))
                } else {
                    Part::None
                },
            }
        }
        "truthy" => Node::Truthy {
            path: paths.index(&spec.get_item(1)?)?,
            want: spec.get_item(2)?.extract()?,
        },
        "length" => Node::Length {
            path: paths.index(&spec.get_item(1)?)?,
            test: Box::new(Matcher::new(&spec.get_item(2)?)?),
        },
        "regex" => Node::Regex {
            path: paths.index(&spec.get_item(1)?)?,
            regex: Arc::clone(&spec.get_item(2)?.cast::<PyRegex>()?.get().inner),
        },
        "unknown" => Node::Unknown,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown matcher node {other:?}"
            )));
        }
    })
}

impl Matcher {
    /// The answer for one stored record. One pass over its fields checks it
    /// as the decoder would (anything else: the predicate decides, and
    /// decoding raises), and notes where the fields that the filter reads are.
    pub(crate) fn verdict(&self, data: &[u8], scratch: &mut Scratch) -> Truth {
        if !fields_of(data, &self.firsts, &mut scratch.top, true) {
            return Truth::Unknown;
        }
        scratch.found.clear();
        scratch.found.resize(self.paths.len(), None);
        Look { data, scratch }.eval(self, &self.root)
    }

    /// The record of an item: a stored record, or a `(key, record)` pair.
    fn each<'py>(
        &self,
        items: &Bound<'py, PyList>,
        mut answer: impl FnMut(usize, Option<Truth>),
    ) -> PyResult<()> {
        let mut scratch = Scratch::default();
        for (i, item) in items.iter().enumerate() {
            if item.is_none() {
                answer(i, None);
                continue;
            }
            let record = if item.is_instance_of::<PyTuple>() {
                item.cast::<PyTuple>()?.get_item(1)?
            } else {
                item
            };
            let data = record.cast::<PyBytes>()?.as_bytes();
            answer(i, Some(self.verdict(data, &mut scratch)));
        }
        Ok(())
    }
}

#[pymethods]
impl Matcher {
    #[new]
    fn new(program: &Bound<'_, PyAny>) -> PyResult<Self> {
        let mut paths = Paths::default();
        let root = node_of(program, &mut paths)?;
        let firsts = paths.firsts;
        let paths = paths
            .paths
            .into_iter()
            .map(|(first, rest)| Path {
                first: firsts.iter().position(|f| *f == first).unwrap_or_default(),
                rest,
            })
            .collect();
        Ok(Self {
            root,
            paths,
            firsts,
        })
    }

    /// What the matcher says of one stored record: `True`, `False`, or `None`
    /// when the Python predicate has to decide.
    fn matches(&self, record: &[u8]) -> Option<bool> {
        match self.verdict(record, &mut Scratch::default()) {
            Truth::Yes => Some(true),
            Truth::No => Some(false),
            Truth::Unknown => None,
        }
    }

    /// The items worth decoding, in their order: `i` for one that matches,
    /// `~i` (that is `-i - 1`) for one the Python predicate has to decide.
    /// An item is a stored record, a `(key, record)` pair, or `None` (no
    /// record, never picked).
    fn select<'py>(
        &self,
        py: Python<'py>,
        items: &Bound<'py, PyList>,
    ) -> PyResult<Bound<'py, PyList>> {
        let mut picks: Vec<i64> = Vec::new();
        let mut overflow = false;
        self.each(items, |i, truth| {
            let Ok(index) = i64::try_from(i) else {
                overflow = true;
                return;
            };
            match truth {
                Some(Truth::Yes) => picks.push(index),
                Some(Truth::Unknown) => picks.push(!index),
                _ => {}
            }
        })?;
        if overflow {
            return Err(PyValueError::new_err("too many items"));
        }
        PyList::new(py, picks)
    }

    /// One answer for each item, in order: 1 it matches, 0 it does not (or
    /// it is `None`: no record), 2 the Python predicate has to decide.
    fn verdicts<'py>(
        &self,
        py: Python<'py>,
        items: &Bound<'py, PyList>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let mut out = Vec::with_capacity(items.len());
        self.each(items, |_, truth| {
            out.push(match truth {
                Some(Truth::Yes) => 1,
                Some(Truth::Unknown) => 2,
                Some(Truth::No) | None => 0,
            });
        })?;
        Ok(PyBytes::new(py, &out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Compared as they are, numbers order as their keys do.
    #[test]
    fn numbers_order_as_their_keys() {
        let int = |n: i64| {
            let mut out = Vec::new();
            int_key(&mut out, i128::from(n));
            out
        };
        let float = |x: f64| {
            let mut out = Vec::new();
            float_key(&mut out, x);
            out
        };
        let mut ints = vec![0, 1, -1, 2, i64::MAX, i64::MIN];
        let mut floats = vec![0.0, -0.0, 0.5, -0.5, 1.5, -1.5, 5e-324, f64::MAX, f64::MIN];
        floats.extend([f64::NAN, -f64::NAN, f64::INFINITY, f64::NEG_INFINITY]);
        for power in [1, 31, 52, 53, 54, 62, 63] {
            let edge = 2f64.powi(power);
            for x in [edge, edge.next_up(), edge.next_down()] {
                floats.extend([x, -x, x + 0.5, -x - 0.5]);
            }
            for by in [-1, 0, 1] {
                let n = (1i128 << power) + by;
                ints.extend([n, -n].into_iter().filter_map(|n| i64::try_from(n).ok()));
            }
        }
        for &a in &floats {
            for &b in &floats {
                assert_eq!(order_floats(a, b), float(a).cmp(&float(b)), "{a:e} {b:e}");
            }
            for &n in &ints {
                assert_eq!(order_numbers(n, a), int(n).cmp(&float(a)), "{n} {a:e}");
            }
        }
    }

    #[test]
    fn plain_decimals() {
        for text in [
            "0",
            "-0",
            "1.5",
            "1.",
            "12E+5",
            "1.2E-7",
            "Infinity",
            "-Infinity",
            "NaN",
            "sNaN12",
        ] {
            assert!(plain_decimal(text.as_bytes()), "{text}");
        }
        for text in [
            "", "-", ".5", "1e5", " 1", "1_000", "inf", "1E", "1.2.3", "NaNx",
        ] {
            assert!(!plain_decimal(text.as_bytes()), "{text}");
        }
    }
}
