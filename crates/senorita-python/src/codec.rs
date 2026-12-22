//! Records to bytes and back: `python/senorita/codec.py` in Rust (M6 design,
//! step 1), in the same format, byte for byte.
//!
//! Both functions do only what is usual. For anything else they return
//! `None`, and the Python codec does the work: it raises the errors, with their
//! messages, and handles what is rare (subclasses, other mappings, naive or
//! non-UTC datetimes, integers beyond 64 bits when encoding).

use std::collections::HashSet;

use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyBytes, PyDate, PyDateAccess, PyDateTime, PyDict, PyFloat, PyInt, PyList, PyString,
    PyTimeAccess, PyTuple, PyTzInfo, PyTzInfoAccess,
};

use crate::matcher::check;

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

/// `None`: leave this record to the Python codec.
type Usual<T = ()> = Option<T>;

struct Encoder<'py> {
    out: Vec<u8>,
    max_size: usize,
    max_depth: usize,
    check_names: bool,
    utc: Bound<'py, PyTzInfo>,
}

impl Encoder<'_> {
    fn sized(&mut self, data: &[u8]) -> Usual {
        self.out
            .extend_from_slice(&u32::try_from(data.len()).ok()?.to_le_bytes());
        self.out.extend_from_slice(data);
        (self.out.len() <= self.max_size).then_some(())
    }

    fn count(&mut self, n: usize) -> Usual {
        self.out
            .extend_from_slice(&u32::try_from(n).ok()?.to_le_bytes());
        Some(())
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
            // Beyond 64 bits it is a BIGINT, which Python writes.
            let n = v.extract::<i64>().ok()?;
            self.out.push(T_INT);
            self.out.extend_from_slice(&n.to_le_bytes());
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
        } else if let Ok(dict) = v.cast_exact::<PyDict>() {
            if depth >= self.max_depth {
                return None;
            }
            self.out.push(T_DICT);
            self.count(dict.len())?;
            for (key, item) in dict.iter() {
                let name = key.cast_exact::<PyString>().ok()?.to_str().ok()?;
                let bad = name.is_empty()
                    || name.starts_with('$')
                    || name.contains('.')
                    || name.contains('\0');
                if self.check_names && bad {
                    return None;
                }
                self.sized(name.as_bytes())?;
                self.value(&item, depth + 1)?;
            }
        } else if v.is_exact_instance_of::<PyList>() || v.is_exact_instance_of::<PyTuple>() {
            if depth >= self.max_depth {
                return None;
            }
            self.out.push(T_LIST);
            self.count(v.len().ok()?)?;
            for item in v.try_iter().ok()? {
                self.value(&item.ok()?, depth + 1)?;
            }
        } else if let Ok(at) = v.cast_exact::<PyDateTime>() {
            // Only UTC itself: Python handles naive ones and other zones.
            if !at.get_tzinfo().is_some_and(|tz| tz.is(&self.utc)) {
                return None;
            }
            let days = days_from_civil(
                i64::from(at.get_year()),
                i64::from(at.get_month()),
                i64::from(at.get_day()),
            );
            let seconds = i64::from(at.get_hour()) * 3600
                + i64::from(at.get_minute()) * 60
                + i64::from(at.get_second());
            let micros = days * DAY + seconds * 1_000_000 + i64::from(at.get_microsecond());
            self.out.push(T_DATETIME);
            self.out.extend_from_slice(&micros.to_le_bytes());
        } else if let Ok(date) = v.cast_exact::<PyDate>() {
            let days = days_from_civil(
                i64::from(date.get_year()),
                i64::from(date.get_month()),
                i64::from(date.get_day()),
            );
            let ordinal = i32::try_from(days + EPOCH_ORDINAL).ok()?;
            self.out.push(T_DATE);
            self.out.extend_from_slice(&ordinal.to_le_bytes());
        } else {
            return None;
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
    if !doc.is_exact_instance_of::<PyDict>() {
        return None;
    }
    let mut encoder = Encoder {
        out: vec![FORMAT_VERSION],
        max_size,
        max_depth,
        check_names,
        utc: PyTzInfo::utc(py).ok()?.to_owned(),
    };
    encoder.value(doc, 0)?;
    Some(PyBytes::new(py, &encoder.out))
}

struct Decoder<'a, 'py> {
    py: Python<'py>,
    data: &'a [u8],
    pos: usize,
    utc: Bound<'py, PyTzInfo>,
}

impl<'a, 'py> Decoder<'a, 'py> {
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

    fn text(&mut self) -> Usual<&'a str> {
        std::str::from_utf8(self.sized()?).ok()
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
            T_STR => PyString::new(py, self.text()?).into_any(),
            T_BYTES => PyBytes::new(py, self.sized()?).into_any(),
            T_DICT => {
                let n = self.count()?;
                let dict = PyDict::new(py);
                for _ in 0..n {
                    let key = self.text()?;
                    dict.set_item(key, self.value(depth + 1)?).ok()?;
                }
                dict.into_any()
            }
            T_LIST => {
                let n = self.count()?;
                let list = PyList::empty(py);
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
                    Some(&self.utc),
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
                let text = self.text()?;
                if !text.is_ascii() {
                    return None;
                }
                let decimal = py.import("decimal").ok()?.getattr("Decimal").ok()?;
                decimal.call1((text,)).ok()?
            }
            T_UUID => {
                let raw = PyBytes::new(py, self.take(16)?);
                let uuid = py.import("uuid").ok()?.getattr("UUID").ok()?;
                let kwargs = PyDict::new(py);
                kwargs.set_item("bytes", raw).ok()?;
                uuid.call((), Some(&kwargs)).ok()?
            }
            T_BIGINT => {
                let raw = PyBytes::new(py, self.sized()?);
                let kwargs = PyDict::new(py);
                kwargs.set_item("signed", true).ok()?;
                py.get_type::<PyInt>()
                    .call_method("from_bytes", (raw, "little"), Some(&kwargs))
                    .ok()?
            }
            _ => return None,
        })
    }
}

/// The record in `data`, or `None` to leave it to the Python codec: also when
/// it is malformed, so that Python raises the error.
#[pyfunction]
pub fn decode_record<'py>(py: Python<'py>, data: &Bound<'py, PyAny>) -> Option<Bound<'py, PyAny>> {
    let data = data.cast_exact::<PyBytes>().ok()?.as_bytes();
    if data.first() != Some(&FORMAT_VERSION) {
        return None;
    }
    let mut decoder = Decoder {
        py,
        data,
        pos: 1,
        utc: PyTzInfo::utc(py).ok()?.to_owned(),
    };
    let value = decoder.value(0)?;
    (decoder.pos == data.len() && value.is_exact_instance_of::<PyDict>()).then_some(value)
}

/// A decoder of the top-level fields of records that a query needs (M6
/// design, step 8): `names` only, or with `keep` false, all but `names`.
/// Made once for a query, used for each record it reads.
#[pyclass(frozen, module = "senorita._core")]
pub struct Fields {
    names: HashSet<String>,
    keep: bool,
}

#[pymethods]
impl Fields {
    #[new]
    fn new(names: HashSet<String>, keep: bool) -> Self {
        Self { names, keep }
    }

    /// The record in `data` with only the fields this keeps, in the record's
    /// order, each as `decode_record` makes it; or `None` where
    /// `decode_record` would leave the record to the Python codec. The fields
    /// left out are checked as the decoder checks them, without making them,
    /// so a damaged record is still left to Python, which raises the error.
    /// So is a record with a decimal there that `str(Decimal)` writes in
    /// another way: Python reads more spellings than the check vouches for.
    fn decode<'py>(&self, py: Python<'py>, data: &Bound<'py, PyAny>) -> Option<Bound<'py, PyAny>> {
        let data = data.cast_exact::<PyBytes>().ok()?.as_bytes();
        if data.first() != Some(&FORMAT_VERSION) {
            return None;
        }
        let mut decoder = Decoder {
            py,
            data,
            pos: 1,
            utc: PyTzInfo::utc(py).ok()?.to_owned(),
        };
        let [tag] = decoder.array()?;
        if tag != T_DICT {
            return None;
        }
        let n = decoder.count()?;
        let dict = PyDict::new(py);
        for _ in 0..n {
            let name = decoder.text()?;
            if self.names.contains(name) == self.keep {
                // A name met twice: its last value in its first place, as in
                // the whole record.
                dict.set_item(name, decoder.value(1)?).ok()?;
            } else {
                decoder.pos = check(data, decoder.pos, 1)?;
            }
        }
        (decoder.pos == data.len()).then_some(dict.into_any())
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
}
