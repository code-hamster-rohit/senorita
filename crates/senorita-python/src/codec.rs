//! Records to bytes and back: `python/senorita/_codec.py` in Rust (M6 design,
//! step 1), in the same format, byte for byte.
//!
//! They do only what is usual. For anything else, `None` leaves the work to the
//! Python codec: it raises the errors, with their
//! messages, and handles what is rare (subclasses, other mappings, naive
//! datetimes and those with a time zone that is not of the standard library,
//! integers beyond 128 bits when encoding).

use std::collections::HashSet;

use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyBytes, PyDate, PyDateAccess, PyDateTime, PyDelta, PyDeltaAccess, PyDict, PyFloat,
    PyInt, PyList, PyString, PyTimeAccess, PyTuple, PyType, PyTzInfo, PyTzInfoAccess,
};

use crate::ids::{new_id, uuid7};
use crate::keys::id_key;
use crate::matcher::{check, is_utf8};
use crate::objects::{
    Items, MANY_NAMES, Shape, as_dict, as_list, decimal, decimal_text, known_name, unknown_classes,
    uuid, uuid_bytes,
};

pub(crate) const FORMAT_VERSION: u8 = 1;
pub(crate) const T_NONE: u8 = 0;
pub(crate) const T_FALSE: u8 = 1;
pub(crate) const T_TRUE: u8 = 2;
pub(crate) const T_INT: u8 = 3;
pub(crate) const T_BIGINT: u8 = 4;
pub(crate) const T_FLOAT: u8 = 5;
pub(crate) const T_STR: u8 = 6;
pub(crate) const T_BYTES: u8 = 7;
pub(crate) const T_LIST: u8 = 8;
pub(crate) const T_DICT: u8 = 9;
pub(crate) const T_DATETIME: u8 = 10;
pub(crate) const T_DATE: u8 = 11;
pub(crate) const T_DECIMAL: u8 = 12;
pub(crate) const T_UUID: u8 = 13;

const DAY: i64 = 86_400_000_000;
/// `date(1970, 1, 1).toordinal()`.
const EPOCH_ORDINAL: i64 = 719_163;
/// `date(9999, 12, 31).toordinal()`.
pub(crate) const LAST_ORDINAL: i64 = 3_652_059;
/// What a datetime can hold, in microseconds since the epoch in UTC.
pub(crate) const FIRST_MICROS: i64 = (1 - EPOCH_ORDINAL) * DAY;
pub(crate) const LAST_MICROS: i64 = (LAST_ORDINAL - EPOCH_ORDINAL + 1) * DAY - 1;
/// Deeper records are left to Python, which keeps the stack of a thread safe.
pub(crate) const MAX_DECODE_DEPTH: usize = 256;

/// `None`: leave this record to the Python codec.
type Usual<T = ()> = Option<T>;

// --- dates and integers, for the keys too -------------------------------------------------

/// Days since 1970-01-01 of a date in the proleptic Gregorian calendar
/// (H. Hinnant's algorithm).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The date of a day since 1970-01-01.
fn civil_from_days(days: i64) -> (i64, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month as u8, day as u8)
}

fn days_of(date: &impl PyDateAccess) -> i64 {
    days_from_civil(
        i64::from(date.get_year()),
        i64::from(date.get_month()),
        i64::from(date.get_day()),
    )
}

/// `date.toordinal()`.
pub(crate) fn ordinal_of(date: &Bound<'_, PyDate>) -> Usual<i32> {
    i32::try_from(days_of(date) + EPOCH_ORDINAL).ok()
}

/// Microseconds since 1970-01-01 in UTC (`_codec.to_utc_micros`), for a datetime
/// with a time zone of the standard library. `None` for naive ones, for those with
/// other time zones, which can run any code, and for what is no datetime in UTC,
/// where the year would be 0 or 10000.
pub(crate) fn micros_of(at: &Bound<'_, PyDateTime>) -> Usual<i64> {
    static ZONE_INFO: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let py = at.py();
    let zone = at.get_tzinfo()?;
    let seconds = i64::from(at.get_hour()) * 3600
        + i64::from(at.get_minute()) * 60
        + i64::from(at.get_second());
    let local = days_of(at) * DAY + seconds * 1_000_000 + i64::from(at.get_microsecond());
    let utc = PyTzInfo::utc(py).ok()?;
    if zone.is(&*utc) {
        return Some(local);
    }
    if zone.get_type_ptr() != utc.get_type_ptr() {
        let zone_info = ZONE_INFO.import(py, "zoneinfo", "ZoneInfo").ok()?;
        if zone.get_type_ptr() != zone_info.as_ptr().cast() {
            return None;
        }
    }
    let offset = at.call_method0(intern!(py, "utcoffset")).ok()?;
    let offset = offset.cast_exact::<PyDelta>().ok()?;
    let seconds = i64::from(offset.get_days()) * 86_400 + i64::from(offset.get_seconds());
    let micros = local - seconds * 1_000_000 - i64::from(offset.get_microseconds());
    (FIRST_MICROS..=LAST_MICROS)
        .contains(&micros)
        .then_some(micros)
}

/// The integer in the bytes of a `T_BIGINT`, if it has at most 128 bits.
pub(crate) fn small_int(raw: &[u8]) -> Option<i128> {
    let negative = raw.last().is_some_and(|byte| byte & 0x80 != 0);
    let mut bytes = [if negative { 0xFF } else { 0 }; 16];
    bytes.get_mut(..raw.len())?.copy_from_slice(raw);
    Some(i128::from_le_bytes(bytes))
}

// --- records to bytes ---------------------------------------------------------------------

struct Encoder {
    out: Vec<u8>,
    max_size: usize,
    /// At least 1 (`senorita.Config`).
    max_depth: usize,
    check_names: bool,
}

impl Encoder {
    fn sized(&mut self, data: &[u8]) -> Usual {
        self.count(data.len())?;
        self.out.extend_from_slice(data);
        (self.out.len() <= self.max_size).then_some(())
    }

    fn count(&mut self, n: usize) -> Usual {
        self.out
            .extend_from_slice(&u32::try_from(n).ok()?.to_le_bytes());
        Some(())
    }

    fn name(&mut self, name: &str) -> Usual {
        let bad = name.is_empty()
            || name.starts_with('$')
            || name.bytes().any(|byte| byte == b'.' || byte == 0);
        if self.check_names && bad {
            return None;
        }
        self.sized(name.as_bytes())
    }

    /// A new record: the field `name`, which identifies it, with `id`, and then the
    /// others. `new`: the dict has no such field.
    fn record(
        &mut self,
        dict: &Bound<'_, PyDict>,
        name: &str,
        id: &Bound<'_, PyAny>,
        new: bool,
    ) -> Usual {
        let mut items = Items::of(dict);
        self.out.push(FORMAT_VERSION);
        self.out.push(T_DICT);
        self.count(items.count() + usize::from(new))?;
        self.name(name)?;
        self.value(id, 1)?;
        let mut found = false;
        while let Some((this, item)) = items.next()? {
            let this = this.cast_exact::<PyString>().ok()?.to_str().ok()?;
            if this == name {
                found = true;
                continue;
            }
            self.name(this)?;
            self.value(&item, 1)?;
        }
        (found != new).then_some(()) // or another thread has changed the dict
    }

    fn value(&mut self, v: &Bound<'_, PyAny>, depth: usize) -> Usual {
        if v.is_none() {
            self.out.push(T_NONE);
        } else if v.is_exact_instance_of::<PyBool>() {
            self.out.push(if v.extract::<bool>().ok()? {
                T_TRUE
            } else {
                T_FALSE
            });
        } else if v.is_exact_instance_of::<PyInt>() {
            if let Ok(n) = v.extract::<i64>() {
                self.out.push(T_INT);
                self.out.extend_from_slice(&n.to_le_bytes());
            } else {
                let n = v.extract::<i128>().ok()?;
                let bits = (u128::BITS - n.unsigned_abs().leading_zeros()) as usize;
                self.out.push(T_BIGINT);
                self.sized(n.to_le_bytes().get(..(bits + 8) / 8)?)?;
            }
        } else if v.is_exact_instance_of::<PyFloat>() {
            self.out.push(T_FLOAT);
            self.out
                .extend_from_slice(&v.extract::<f64>().ok()?.to_le_bytes());
        } else if let Ok(text) = v.cast_exact::<PyString>() {
            // Half of a surrogate pair is an error, with its message in Python.
            let text = text.to_str().ok()?;
            self.out.push(T_STR);
            self.sized(text.as_bytes())?;
        } else if let Ok(bytes) = v.cast_exact::<PyBytes>() {
            self.out.push(T_BYTES);
            self.sized(bytes.as_bytes())?;
        } else if let Some(dict) = as_dict(v) {
            if depth >= self.max_depth {
                return None;
            }
            let mut items = Items::of(dict);
            self.out.push(T_DICT);
            self.count(items.count())?;
            while let Some((name, item)) = items.next()? {
                self.name(name.cast_exact::<PyString>().ok()?.to_str().ok()?)?;
                self.value(&item, depth + 1)?;
            }
        } else if let Some(list) = as_list(v) {
            if depth >= self.max_depth {
                return None;
            }
            let n = list.len();
            self.out.push(T_LIST);
            self.count(n)?;
            for i in 0..n {
                // An error: another thread has made the list shorter.
                self.value(&list.get_item(i).ok()?, depth + 1)?;
            }
        } else if let Ok(tuple) = v.cast_exact::<PyTuple>() {
            if depth >= self.max_depth {
                return None;
            }
            self.out.push(T_LIST);
            self.count(tuple.len())?;
            for item in tuple.iter() {
                self.value(&item, depth + 1)?;
            }
        } else if let Ok(at) = v.cast_exact::<PyDateTime>() {
            let micros = micros_of(at)?;
            self.out.push(T_DATETIME);
            self.out.extend_from_slice(&micros.to_le_bytes());
        } else if let Ok(date) = v.cast_exact::<PyDate>() {
            let ordinal = ordinal_of(date)?;
            self.out.push(T_DATE);
            self.out.extend_from_slice(&ordinal.to_le_bytes());
        } else if let Some(bytes) = uuid_bytes(v) {
            self.out.push(T_UUID);
            self.out.extend_from_slice(&bytes);
        } else {
            let text = decimal_text(v)?;
            self.out.push(T_DECIMAL);
            self.sized(text.to_str().ok()?.as_bytes())?;
        }
        (self.out.len() <= self.max_size).then_some(())
    }
}

/// The bytes of a record, or `None` to leave it to the Python codec.
#[pyfunction]
pub fn encode_record<'py>(
    py: Python<'py>,
    doc: &Bound<'py, PyAny>,
    max_size: usize,
    max_depth: usize,
    check_names: bool,
) -> Option<Bound<'py, PyBytes>> {
    as_dict(doc)?;
    let mut encoder = Encoder {
        out: Vec::with_capacity(256),
        max_size,
        max_depth,
        check_names,
    };
    encoder.out.push(FORMAT_VERSION);
    encoder.value(doc, 0)?;
    Some(PyBytes::new(py, &encoder.out))
}

/// How much [`new_records`] does before it returns to Python, so that other threads can
/// run: so many records, or bytes.
const SOME_RECORDS: usize = 1024;
const SOME_BYTES: usize = 1 << 19;

/// New records as they are stored: some of `records`, from the one at `start` up to the
/// first one that is left to Python. Returns what identifies each of them, the field
/// `name`, and the keys and the bytes to store.
///
/// That field comes first. A record without it gets a new `_id` or `id`.
#[pyfunction]
#[allow(clippy::type_complexity)]
pub fn new_records<'py>(
    py: Python<'py>,
    records: &Bound<'py, PyList>,
    start: usize,
    name: &Bound<'py, PyString>,
    max_size: usize,
    max_depth: usize,
) -> PyResult<(Bound<'py, PyList>, Bound<'py, PyList>, Bound<'py, PyList>)> {
    let (ids, keys, stored) = (PyList::empty(py), PyList::empty(py), PyList::empty(py));
    let mut encoder = Encoder {
        out: Vec::with_capacity(256),
        max_size,
        max_depth,
        check_names: true,
    };
    let (mut key, mut bytes) = (Vec::with_capacity(64), 0);
    for at in start..start.saturating_add(SOME_RECORDS) {
        // An error: that was the last one.
        let Ok(record) = records.get_item(at) else {
            break;
        };
        encoder.out.clear();
        key.clear();
        let Some(id) = new_record(&record, name, &mut key, &mut encoder) else {
            break;
        };
        ids.append(id)?;
        keys.append(PyBytes::new(py, &key))?;
        stored.append(PyBytes::new(py, &encoder.out))?;
        bytes += encoder.out.len();
        if bytes >= SOME_BYTES {
            break;
        }
    }
    Ok((ids, keys, stored))
}

/// Puts the key of a new record into `key`, and its bytes into the `encoder`. Returns
/// what identifies it.
fn new_record<'py>(
    record: &Bound<'py, PyAny>,
    name: &Bound<'py, PyString>,
    key: &mut Vec<u8>,
    encoder: &mut Encoder,
) -> Usual<Bound<'py, PyAny>> {
    let (py, dict, text) = (record.py(), as_dict(record)?, name.to_str().ok()?);
    let given = dict.get_item(name).ok()?;
    let new = given.is_none();
    let id = match given {
        Some(id) => id,
        None if text == "_id" => uuid7(py).ok()?,
        None if text == "id" => new_id(py).ok()?.into_any(),
        None => return None,
    };
    id_key(key, &id)?;
    encoder.record(dict, text, &id, new)?;
    Some(id)
}

// --- bytes to records ---------------------------------------------------------------------

/// Reads the values of one record, one after another.
struct Reader<'a, 'py> {
    py: Python<'py>,
    data: &'a [u8],
    pos: usize,
    shape: Shape,
}

impl<'a, 'py> Reader<'a, 'py> {
    /// For the fields of the record in `data`, and how many they are.
    fn new(py: Python<'py>, data: &'a [u8], shape: Shape) -> Usual<(Self, usize)> {
        if data.first() != Some(&FORMAT_VERSION) || data.get(1) != Some(&T_DICT) {
            return None;
        }
        let mut reader = Self {
            py,
            data,
            pos: 2,
            shape,
        };
        let n = reader.count()?;
        Some((reader, n))
    }

    fn take(&mut self, n: usize) -> Usual<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let slice = self.data.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    fn array<const N: usize>(&mut self) -> Usual<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn count(&mut self) -> Usual<usize> {
        usize::try_from(u32::from_le_bytes(self.array()?)).ok()
    }

    fn sized(&mut self) -> Usual<&'a [u8]> {
        let n = self.count()?;
        self.take(n)
    }

    /// The next value, as the field of `dict` with the name `utf8`. `known`: the
    /// name may be one of those that are kept.
    fn field(
        &mut self,
        dict: &Bound<'py, PyDict>,
        utf8: &[u8],
        known: bool,
        depth: usize,
    ) -> Usual {
        let py = self.py;
        match if known { known_name(py, utf8) } else { None } {
            Some(name) => dict.set_item(name, self.value(depth)?),
            None => {
                let name = PyString::from_bytes(py, utf8).ok()?;
                dict.set_item(name, self.value(depth)?)
            }
        }
        .ok()
    }

    /// The `n` fields of a dict.
    fn fields(&mut self, n: usize, depth: usize) -> Usual<Bound<'py, PyDict>> {
        let dict = self.shape.dict(self.py, depth == 0)?;
        for _ in 0..n {
            let name = self.sized()?;
            self.field(&dict, name, n <= MANY_NAMES, depth + 1)?;
        }
        Some(dict)
    }

    fn value(&mut self, depth: usize) -> Usual<Bound<'py, PyAny>> {
        if depth > MAX_DECODE_DEPTH {
            return None;
        }
        let py = self.py;
        let [tag] = self.array()?;
        Some(match tag {
            T_NONE => py.None().into_bound(py),
            T_FALSE | T_TRUE => PyBool::new(py, tag == T_TRUE).to_owned().into_any(),
            T_INT => i64::from_le_bytes(self.array()?)
                .into_pyobject(py)
                .ok()?
                .into_any(),
            T_FLOAT => PyFloat::new(py, f64::from_le_bytes(self.array()?)).into_any(),
            T_STR => PyString::from_bytes(py, self.sized()?).ok()?.into_any(),
            T_BYTES => PyBytes::new(py, self.sized()?).into_any(),
            T_DICT => {
                let n = self.count()?;
                self.fields(n, depth)?.into_any()
            }
            T_LIST => {
                let n = self.count()?;
                let list = self.shape.list(py)?;
                for _ in 0..n {
                    list.append(self.value(depth + 1)?).ok()?;
                }
                list.into_any()
            }
            T_DATETIME => {
                let micros = i64::from_le_bytes(self.array()?);
                if !(FIRST_MICROS..=LAST_MICROS).contains(&micros) {
                    return None;
                }
                let (year, month, day) = civil_from_days(micros.div_euclid(DAY));
                let rest = micros.rem_euclid(DAY);
                let seconds = rest / 1_000_000;
                PyDateTime::new(
                    py,
                    i32::try_from(year).ok()?,
                    month,
                    day,
                    u8::try_from(seconds / 3600).ok()?,
                    u8::try_from(seconds / 60 % 60).ok()?,
                    u8::try_from(seconds % 60).ok()?,
                    u32::try_from(rest % 1_000_000).ok()?,
                    Some(&*PyTzInfo::utc(py).ok()?),
                )
                .ok()?
                .into_any()
            }
            T_DATE => {
                let ordinal = i64::from(i32::from_le_bytes(self.array()?));
                if !(1..=LAST_ORDINAL).contains(&ordinal) {
                    return None;
                }
                let (year, month, day) = civil_from_days(ordinal - EPOCH_ORDINAL);
                PyDate::new(py, i32::try_from(year).ok()?, month, day)
                    .ok()?
                    .into_any()
            }
            T_DECIMAL => {
                let text = std::str::from_utf8(self.sized()?).ok()?;
                if !text.is_ascii() {
                    return None;
                }
                decimal(py, text).ok()?
            }
            T_UUID => uuid(py, self.array()?).ok()?,
            T_BIGINT => {
                let raw = self.sized()?;
                if let Some(n) = small_int(raw) {
                    return Some(n.into_pyobject(py).ok()?.into_any());
                }
                let kwargs = PyDict::new(py);
                kwargs.set_item("signed", true).ok()?;
                py.get_type::<PyInt>()
                    .call_method(
                        "from_bytes",
                        (PyBytes::new(py, raw), "little"),
                        Some(&kwargs),
                    )
                    .ok()?
            }
            _ => return None,
        })
    }
}

/// The stored value at `pos` of `data`.
pub(crate) fn value_at<'py>(py: Python<'py>, data: &[u8], pos: usize) -> Usual<Bound<'py, PyAny>> {
    let shape = Shape::Plain;
    let mut reader = Reader {
        py,
        data,
        pos,
        shape,
    };
    reader.value(1)
}

/// Decodes the records that a query reads: whole, or only the top-level fields
/// that it needs (M6 design, step 8): `names`, or with `keep` false, all but
/// `names`. `shape` says what they become: "dict", "record" (a `Record` of
/// `records.py`) or "draft". Made once, used for each record.
#[pyclass(frozen, module = "senorita._core")]
pub struct Decoder {
    names: Names,
    keep: bool,
    shape: Shape,
}

enum Names {
    /// To compare with one after another is the fastest.
    Few(Vec<Vec<u8>>),
    Many(HashSet<Vec<u8>>),
}

impl Names {
    fn contains(&self, name: &[u8]) -> bool {
        match self {
            Names::Few(names) => names.iter().any(|known| known == name),
            Names::Many(names) => names.contains(name),
        }
    }
}

impl Decoder {
    fn keeps(&self, name: &[u8]) -> bool {
        self.names.contains(name) == self.keep
    }

    /// What the Python codec makes of a record that is unusual, or its error if
    /// the record is damaged.
    #[cold]
    pub(crate) fn slowly<'py>(&self, data: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyDict>> {
        static PYTHON: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
        let py = data.py();
        let decode = PYTHON.import(py, "senorita._codec", "python_decode_record")?;
        let whole = decode.call1((data,))?.cast_into::<PyDict>()?;
        let fields = PyDict::new(py);
        for (name, value) in whole.iter() {
            if self.keeps(name.cast::<PyString>()?.to_str()?.as_bytes()) {
                fields.set_item(name, value)?;
            }
        }
        self.shape.of(fields)
    }
}

#[pymethods]
impl Decoder {
    #[new]
    #[pyo3(signature = (names = HashSet::new(), keep = false, shape = "dict"))]
    fn new(names: HashSet<String>, keep: bool, shape: &str) -> PyResult<Self> {
        let few = names.len() <= 16;
        let names = names.into_iter().map(String::into_bytes);
        let names = if few {
            Names::Few(names.collect())
        } else {
            Names::Many(names.collect())
        };
        let shape = Shape::named(shape)?;
        Ok(Self { names, keep, shape })
    }

    /// The record in `data` with the fields that this keeps, in the record's
    /// order. A damaged record raises what `python_decode_record` raises, also
    /// if the damage is in a field that is left out.
    fn decode<'py>(&self, data: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyDict>> {
        match self.quickly(data) {
            Some(record) => Ok(record),
            None => self.slowly(data),
        }
    }

    /// The same, but `None` for a record that is left to the Python codec: an
    /// unusual one, or a damaged one. The fields left out are checked as the
    /// decoder checks them, without making them. So a record is left to Python,
    /// too, if a decimal there is not as `str(Decimal)` writes it: Python reads
    /// more spellings than the check vouches for.
    fn quickly<'py>(&self, data: &Bound<'py, PyAny>) -> Option<Bound<'py, PyDict>> {
        self.usual(data.py(), data.cast_exact::<PyBytes>().ok()?.as_bytes())
    }

    /// Those fields of a record that was decoded in the same shape, with more.
    fn pick<'py>(&self, record: &Bound<'py, PyDict>) -> PyResult<Bound<'py, PyDict>> {
        let picked = self.shape.dict(record.py(), true);
        let picked = picked.ok_or_else(unknown_classes)?;
        for (name, value) in record.iter() {
            if self.keeps(name.cast::<PyString>()?.to_str()?.as_bytes()) {
                picked.set_item(name, value)?;
            }
        }
        Ok(picked)
    }
}

impl Decoder {
    /// The same for a usual record. `None`: that is for the Python codec.
    pub(crate) fn usual<'py>(&self, py: Python<'py>, bytes: &[u8]) -> Usual<Bound<'py, PyDict>> {
        let (mut reader, n) = Reader::new(py, bytes, self.shape)?;
        let record = if !self.keep && matches!(&self.names, Names::Few(names) if names.is_empty()) {
            reader.fields(n, 0)?
        } else {
            let record = self.shape.dict(py, true)?;
            for _ in 0..n {
                let name = reader.sized()?;
                if self.keeps(name) {
                    // A name met twice: its last value in its first place, as in
                    // the whole record.
                    reader.field(&record, name, n <= MANY_NAMES, 1)?;
                } else if is_utf8(name) {
                    reader.pos = check(bytes, reader.pos, 1)?;
                } else {
                    return None;
                }
            }
            record
        };
        (reader.pos == bytes.len()).then_some(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_and_dates_agree() {
        for days in (-719_162..=2_932_896).step_by(997) {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, i64::from(m), i64::from(d)), days);
        }
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(1, 1, 1) + EPOCH_ORDINAL, 1);
        assert_eq!(days_from_civil(9999, 12, 31) + EPOCH_ORDINAL, LAST_ORDINAL);
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
    }

    #[test]
    fn integers_of_at_most_128_bits() {
        assert_eq!(small_int(&[]), Some(0));
        assert_eq!(small_int(&[0xFF]), Some(-1));
        assert_eq!(small_int(&[0xFF, 0]), Some(255));
        assert_eq!(small_int(&i128::MIN.to_le_bytes()), Some(i128::MIN));
        assert_eq!(small_int(&[0; 17]), None);
    }
}
