//! The Python objects that records are made of (M7 design, step 7b, part 9).
//!
//! Some of them are made for every record that is read, so they are made here,
//! and not by calling their classes:
//!
//! - the dicts and lists of `records.py`, which says with `use_classes` which
//!   they are;
//! - the names of fields, which are the same ones in record after record;
//! - UUIDs and decimals.
//!
//! The few calls of Python's C interface that this needs are the only `unsafe`
//! code of the extension.
#![allow(unsafe_code)]

use std::ptr;
use std::sync::atomic::{AtomicU16, Ordering};

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::sync::critical_section::with_critical_section;
use pyo3::types::iter::BoundDictIterator;
use pyo3::types::{PyBytes, PyDict, PyFrozenSet, PyList, PyString, PyTuple, PyType};
use pyo3::{ffi, intern};

use crate::codec::MAX_DECODE_DEPTH;

// --- the classes of records.py ----------------------------------------------------------

/// What a stored record becomes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Shape {
    /// Dicts and lists.
    Plain,
    /// A `Record`. Each dict in it is a `RecordPart`, each list a `RecordList`.
    Record,
    /// A `Draft`, and so is each dict in it.
    Draft,
}

/// A class, and the names that its instances have as attributes in any case:
/// those go before fields.
struct Class {
    class: Py<PyType>,
    attributes: Py<PyFrozenSet>,
}

impl Class {
    /// Checks that `class` is a subclass of `T`: [`empty_dict`] and
    /// [`empty_list`] rely on it.
    fn of<T: pyo3::PyTypeInfo>(class: &Bound<'_, PyType>) -> PyResult<Self> {
        if !class.is_subclass_of::<T>()? {
            return Err(PyTypeError::new_err("not a subclass of dict or list"));
        }
        let py = class.py();
        let names = py.import("builtins")?.call_method1("dir", (class,))?;
        let names = names.try_iter()?.collect::<PyResult<Vec<_>>>()?;
        Ok(Self {
            class: class.clone().unbind(),
            attributes: PyFrozenSet::new(py, names)?.unbind(),
        })
    }

    fn is_class_of(&self, value: &Bound<'_, PyAny>) -> bool {
        value.get_type_ptr() == self.class.as_ptr().cast()
    }
}

struct Classes {
    record: Class,
    part: Class,
    draft: Class,
    list: Class,
    /// The error for a field that a record does not have: `missing(record, name)`.
    missing: Py<PyAny>,
}

static CLASSES: PyOnceLock<Classes> = PyOnceLock::new();

/// `records.py` names its classes, once they are complete.
#[pyfunction]
pub fn use_classes(
    record: &Bound<'_, PyType>,
    part: &Bound<'_, PyType>,
    draft: &Bound<'_, PyType>,
    list: &Bound<'_, PyType>,
    missing: Py<PyAny>,
) -> PyResult<()> {
    let classes = Classes {
        record: Class::of::<PyDict>(record)?,
        part: Class::of::<PyDict>(part)?,
        draft: Class::of::<PyDict>(draft)?,
        list: Class::of::<PyList>(list)?,
        missing,
    };
    CLASSES
        .set(record.py(), classes)
        .map_err(|_| PyTypeError::new_err("the classes of records are known already"))
}

pub(crate) fn unknown_classes() -> PyErr {
    PyTypeError::new_err("the classes of records are not known yet")
}

/// An empty dict of a class of `records.py`, without its `__init__`, which has
/// nothing to do for an empty one.
fn empty_dict<'py>(py: Python<'py>, class: &Class) -> PyResult<Bound<'py, PyDict>> {
    let none = PyTuple::empty(py);
    // SAFETY: `dict`'s own `tp_new`, as `dict.__new__(class)` calls it. It takes
    // any subclass of dict, which `Class::of` has checked, and gives a new
    // reference or an error. The class that ours have between them and dict,
    // `FieldsAsAttributes`, adds nothing to an instance.
    unsafe {
        let dict = &raw const ffi::PyDict_Type;
        let new = (*dict).tp_new;
        let new = new.ok_or_else(|| PyTypeError::new_err("dict has no __new__"))?;
        let made = new(class.class.as_ptr().cast(), none.as_ptr(), ptr::null_mut());
        Ok(Bound::from_owned_ptr_or_err(py, made)?.cast_into_unchecked())
    }
}

/// An empty list of a class of `records.py` (see [`empty_dict`]).
fn empty_list<'py>(py: Python<'py>, class: &Class) -> PyResult<Bound<'py, PyList>> {
    // SAFETY: this is `list`'s `tp_new`. It makes an instance filled with zeros,
    // which is an empty list, of any subclass of list, which `Class::of` has
    // checked, and gives a new reference or an error.
    unsafe {
        let class = class.class.as_ptr().cast();
        let made = ffi::PyType_GenericNew(class, ptr::null_mut(), ptr::null_mut());
        Ok(Bound::from_owned_ptr_or_err(py, made)?.cast_into_unchecked())
    }
}

impl Shape {
    pub(crate) fn named(name: &str) -> PyResult<Self> {
        match name {
            "dict" => Ok(Shape::Plain),
            "record" => Ok(Shape::Record),
            "draft" => Ok(Shape::Draft),
            _ => Err(PyValueError::new_err(format!("unknown shape {name:?}"))),
        }
    }

    /// `record`, a dict, as its class makes it.
    pub(crate) fn of<'py>(self, record: Bound<'py, PyDict>) -> PyResult<Bound<'py, PyDict>> {
        let py = record.py();
        let known = || CLASSES.get(py).ok_or_else(unknown_classes);
        let class = match self {
            Shape::Plain => return Ok(record),
            Shape::Record => &known()?.record,
            Shape::Draft => &known()?.draft,
        };
        Ok(class.class.bind(py).call1((record,))?.cast_into()?)
    }

    /// An empty dict for a record (`top`), or for a dict in one. `None` if
    /// `records.py` has not named its classes yet.
    pub(crate) fn dict<'py>(self, py: Python<'py>, top: bool) -> Option<Bound<'py, PyDict>> {
        let class = match self {
            Shape::Plain => return Some(PyDict::new(py)),
            Shape::Record if top => &CLASSES.get(py)?.record,
            Shape::Record => &CLASSES.get(py)?.part,
            Shape::Draft => &CLASSES.get(py)?.draft,
        };
        empty_dict(py, class).ok()
    }

    /// An empty list for a list in a record.
    pub(crate) fn list<'py>(self, py: Python<'py>) -> Option<Bound<'py, PyList>> {
        match self {
            Shape::Plain | Shape::Draft => Some(PyList::empty(py)),
            Shape::Record => empty_list(py, &CLASSES.get(py)?.list).ok(),
        }
    }
}

/// `value` as a dict, if it is one, or one of the classes of `records.py`: those
/// keep their fields as a dict does. `None` for other subclasses, which may not.
pub(crate) fn as_dict<'a, 'py>(value: &'a Bound<'py, PyAny>) -> Option<&'a Bound<'py, PyDict>> {
    if let Ok(dict) = value.cast_exact::<PyDict>() {
        return Some(dict);
    }
    let dict = value.cast::<PyDict>().ok()?;
    let classes = CLASSES.get(value.py())?;
    [&classes.record, &classes.part, &classes.draft]
        .iter()
        .any(|class| class.is_class_of(value))
        .then_some(dict)
}

/// The same for lists.
pub(crate) fn as_list<'a, 'py>(value: &'a Bound<'py, PyAny>) -> Option<&'a Bound<'py, PyList>> {
    if let Ok(list) = value.cast_exact::<PyList>() {
        return Some(list);
    }
    let list = value.cast::<PyList>().ok()?;
    let class = &CLASSES.get(value.py())?.list;
    class.is_class_of(value).then_some(list)
}

/// `value`, of a record that was just decoded, with its dicts and lists in the
/// classes of a `Record`. Those that are in them already stay as they are.
fn fixed<'py>(value: Bound<'py, PyAny>, depth: usize) -> PyResult<Bound<'py, PyAny>> {
    let py = value.py();
    let deep = depth > MAX_DECODE_DEPTH; // then Python keeps the stack safe
    if let Ok(dict) = value.cast_exact::<PyDict>() {
        if deep {
            let classes = CLASSES.get(py).ok_or_else(unknown_classes)?;
            return classes.part.class.bind(py).call1((dict,));
        }
        return Ok(record_of(dict, depth)?.into_any());
    }
    if let Ok(list) = value.cast_exact::<PyList>() {
        if deep {
            let classes = CLASSES.get(py).ok_or_else(unknown_classes)?;
            return classes.list.class.bind(py).call1((list,));
        }
        let made = Shape::Record.list(py).ok_or_else(unknown_classes)?;
        for item in list.iter() {
            made.append(fixed(item, depth + 1)?)?;
        }
        return Ok(made.into_any());
    }
    Ok(value)
}

fn record_of<'py>(fields: &Bound<'py, PyDict>, depth: usize) -> PyResult<Bound<'py, PyDict>> {
    let made = Shape::Record.dict(fields.py(), depth == 0);
    let made = made.ok_or_else(unknown_classes)?;
    for (name, value) in fields.iter() {
        made.set_item(name, fixed(value, depth + 1)?)?;
    }
    Ok(made)
}

/// `Record(fields)`, for a dict that nobody else has.
#[pyfunction]
pub fn as_record<'py>(fields: &Bound<'py, PyDict>) -> PyResult<Bound<'py, PyDict>> {
    record_of(fields, 0)
}

/// A dict whose fields are attributes, too: what `Record` and `Draft` have in
/// common. An attribute of the class, such as `items`, goes before a field.
#[pyclass(extends = PyDict, subclass, frozen, module = "senorita._core")]
pub struct FieldsAsAttributes;

impl FieldsAsAttributes {
    /// Whether the class of `slf` has an attribute `name`.
    fn is_of_class(slf: &Bound<'_, Self>, name: &Bound<'_, PyAny>) -> PyResult<bool> {
        let any = slf.as_any();
        if let Some(classes) = CLASSES.get(slf.py()) {
            for class in [&classes.record, &classes.part, &classes.draft] {
                if class.is_class_of(any) {
                    return class.attributes.bind(slf.py()).contains(name);
                }
            }
        }
        // A subclass of somebody else.
        slf.get_type().hasattr(name.cast::<PyString>()?)
    }
}

#[pymethods]
impl FieldsAsAttributes {
    /// `dict` takes the arguments, in its `__init__`.
    #[new]
    #[pyo3(signature = (*_args, **_more))]
    fn new(_args: &Bound<'_, PyTuple>, _more: Option<&Bound<'_, PyDict>>) -> Self {
        Self
    }

    fn __getattribute__<'py>(
        slf: &Bound<'py, Self>,
        name: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(value) = slf.as_super().get_item(name)?
            && !Self::is_of_class(slf, name)?
        {
            return Ok(value);
        }
        // SAFETY: this is how objects without a way of their own look for an
        // attribute. Both are valid objects, and it gives a new reference or an
        // error.
        unsafe {
            let found = ffi::PyObject_GenericGetAttr(slf.as_ptr(), name.as_ptr());
            Bound::from_owned_ptr_or_err(slf.py(), found)
        }
    }

    /// Python asks here if `__getattribute__` has found nothing.
    fn __getattr__<'py>(
        slf: &Bound<'py, Self>,
        name: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(value) = slf.as_super().get_item(name)? {
            return Ok(value);
        }
        let classes = CLASSES.get(slf.py()).ok_or_else(unknown_classes)?;
        let error = classes.missing.bind(slf.py()).call1((slf, name))?;
        Err(PyErr::from_value(error))
    }
}

// --- the fields of a dict ---------------------------------------------------------------

/// The names and values of a dict, one after another.
///
/// PyO3's iterator panics if the dict changes meanwhile. With the GIL it cannot,
/// but on a free-threaded Python another thread can change it at any time.
pub(crate) struct Items<'a, 'py> {
    dict: &'a Bound<'py, PyDict>,
    items: BoundDictIterator<'py>,
    count: usize,
    left: usize,
}

impl<'a, 'py> Items<'a, 'py> {
    pub(crate) fn of(dict: &'a Bound<'py, PyDict>) -> Self {
        let items = dict.iter();
        let count = items.len();
        Self {
            dict,
            items,
            count,
            left: count,
        }
    }

    /// How many `next` gives, unless it gives up.
    pub(crate) fn count(&self) -> usize {
        self.count
    }

    /// The next name with its value, or `None` after the last one. The outer
    /// `None`: another thread has changed the dict.
    #[allow(clippy::type_complexity)]
    pub(crate) fn next(&mut self) -> Option<Option<(Bound<'py, PyAny>, Bound<'py, PyAny>)>> {
        if self.left == 0 {
            return Some(None);
        }
        self.left -= 1;
        let item = with_critical_section(self.dict.as_any(), || {
            if self.dict.len() == self.count {
                self.items.next()
            } else {
                None
            }
        });
        item.map(Some)
    }
}

// --- names of fields --------------------------------------------------------------------

/// Longer names are made anew each time.
const LONGEST: usize = 23;
/// A dict with more names than this has data for names, such as days or keys.
pub(crate) const MANY_NAMES: usize = 64;
const SLOTS: usize = 4096;

struct Name {
    length: u8,
    utf8: [u8; LONGEST],
    text: Py<PyString>,
}

impl Name {
    fn is(&self, utf8: &[u8]) -> bool {
        self.utf8[..usize::from(self.length)] == *utf8
    }
}

/// Names that were met more than once, each in one of two places. None ever
/// leaves, so threads can look without waiting for each other. Python keeps one
/// object for each of them (`sys.intern`): `record.price` finds that one the
/// fastest.
static NAMES: [PyOnceLock<Name>; SLOTS] = [const { PyOnceLock::new() }; SLOTS];
/// A mark of the last name without a place that was met at each first place. So
/// names that come once are not kept, however many they are: they are data.
static MET: [AtomicU16; SLOTS] = [const { AtomicU16::new(0) }; SLOTS];

/// The two places of a name, and its mark.
fn places(utf8: &[u8]) -> ([usize; 2], u16) {
    let word = |bytes: &[u8]| {
        let mut word = [0; 8];
        word[..bytes.len()].copy_from_slice(bytes);
        u64::from_le_bytes(word)
    };
    let n = utf8.len();
    let (first, last) = (word(&utf8[..n.min(8)]), word(&utf8[n.saturating_sub(8)..]));
    let middle = if n > 16 { word(&utf8[8..16]) } else { 0 };
    let mixed = (first ^ (n as u64)).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ last.wrapping_mul(0xC2B2_AE3D_27D4_EB4F).rotate_left(31)
        ^ middle.wrapping_mul(0x1656_67B1_9E37_79F9).rotate_left(17);
    let mixed = (mixed ^ (mixed >> 32)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let places = [(mixed >> 52) as usize, ((mixed >> 40) & 0xFFF) as usize];
    (places, mixed as u16 | 1)
}

/// The name of a field as Python's text, if it is one of those that are kept, or
/// is from now on.
pub(crate) fn known_name<'py>(py: Python<'py>, utf8: &[u8]) -> Option<&'py Bound<'py, PyString>> {
    if utf8.len() > LONGEST {
        return None;
    }
    let (places, mark) = places(utf8);
    let slots = places.map(|place| &NAMES[place]);
    for slot in slots {
        if let Some(name) = slot.get(py)
            && name.is(utf8)
        {
            return Some(name.text.bind(py));
        }
    }
    if MET[places[0]].swap(mark, Ordering::Relaxed) != mark {
        return None;
    }
    let text = std::str::from_utf8(utf8).ok()?;
    let free = slots.into_iter().find(|slot| slot.get(py).is_none())?;
    let mut kept = [0; LONGEST];
    kept[..utf8.len()].copy_from_slice(utf8);
    let name = free.get_or_init(py, || Name {
        length: utf8.len() as u8,
        utf8: kept,
        text: PyString::intern(py, text).unbind(),
    });
    // Another thread may have been faster, with another name.
    name.is(utf8).then(|| name.text.bind(py))
}

// --- UUIDs and decimals -----------------------------------------------------------------

struct Uuids {
    class: Py<PyType>,
    /// `uuid.SafeUUID.unknown`: what a UUID has if nobody knows more.
    unknown: Py<PyAny>,
    /// There is no more to a UUID than `simple_uuid` knows.
    simple: bool,
}

static UUIDS: PyOnceLock<Uuids> = PyOnceLock::new();
static DECIMAL: PyOnceLock<Py<PyType>> = PyOnceLock::new();

fn uuids(py: Python<'_>) -> PyResult<&'static Uuids> {
    UUIDS.get_or_try_init(py, || {
        let module = py.import("uuid")?;
        let class = module.getattr("UUID")?.cast_into::<PyType>()?;
        let unknown = module.getattr("SafeUUID")?.getattr("unknown")?;
        let mut known = Uuids {
            class: class.clone().unbind(),
            unknown: unknown.unbind(),
            simple: false,
        };
        // A later Python may keep more in it. Then its class is called.
        let slots = class.getattr("__slots__")?;
        known.simple = slots.eq(("int", "is_safe", "__weakref__"))? && {
            let bytes = *b"0123456789abcdef";
            let (ours, theirs) = (simple_uuid(py, &known, bytes)?, called_uuid(&class, bytes)?);
            ours.eq(&theirs)?
                && ours.str()?.to_str()? == theirs.str()?.to_str()?
                && ours.hash()? == theirs.hash()?
        };
        Ok(known)
    })
}

/// `UUID(bytes=bytes)`.
fn called_uuid<'py>(class: &Bound<'py, PyType>, bytes: [u8; 16]) -> PyResult<Bound<'py, PyAny>> {
    let given = PyDict::new(class.py());
    given.set_item("bytes", PyBytes::new(class.py(), &bytes))?;
    class.call((), Some(&given))
}

/// What `UUID._from_int()` does: an instance, and its two attributes set in the
/// way of `object`, because UUIDs refuse the usual one.
fn simple_uuid<'py>(
    py: Python<'py>,
    known: &Uuids,
    bytes: [u8; 16],
) -> PyResult<Bound<'py, PyAny>> {
    let number = u128::from_be_bytes(bytes).into_pyobject(py)?;
    // SAFETY: `object.__new__(UUID)`, for a class that is written in Python, and
    // `object.__setattr__()`. All are valid objects. The first gives a new
    // reference or an error, the second 0, or -1 and an error.
    unsafe {
        let made = ffi::PyType_GenericAlloc(known.class.as_ptr().cast(), 0);
        let made = Bound::from_owned_ptr_or_err(py, made)?;
        for (name, value) in [
            (intern!(py, "int"), number.as_any()),
            (intern!(py, "is_safe"), known.unknown.bind(py)),
        ] {
            if ffi::PyObject_GenericSetAttr(made.as_ptr(), name.as_ptr(), value.as_ptr()) != 0 {
                return Err(PyErr::fetch(py));
            }
        }
        Ok(made)
    }
}

/// The UUID of these bytes.
pub(crate) fn uuid(py: Python<'_>, bytes: [u8; 16]) -> PyResult<Bound<'_, PyAny>> {
    let known = uuids(py)?;
    if known.simple {
        simple_uuid(py, known, bytes)
    } else {
        called_uuid(known.class.bind(py), bytes)
    }
}

/// The bytes of a `UUID`; `None` if `value` is something else, or of a subclass.
pub(crate) fn uuid_bytes(value: &Bound<'_, PyAny>) -> Option<[u8; 16]> {
    let py = value.py();
    if value.get_type_ptr() != uuids(py).ok()?.class.as_ptr().cast() {
        return None;
    }
    let number: u128 = value.getattr(intern!(py, "int")).ok()?.extract().ok()?;
    Some(number.to_be_bytes())
}

fn decimal_class(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    DECIMAL.import(py, "decimal", "Decimal")
}

/// `Decimal(text)`.
pub(crate) fn decimal<'py>(py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyAny>> {
    decimal_class(py)?.call1((text,))
}

/// `str(value)` of a `Decimal`; `None` if it is something else, or of a subclass.
pub(crate) fn decimal_text<'py>(value: &Bound<'py, PyAny>) -> Option<Bound<'py, PyString>> {
    let class = decimal_class(value.py()).ok()?;
    if value.get_type_ptr() != class.as_ptr().cast() {
        return None;
    }
    value.str().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_spread_over_the_places() {
        let names = [
            "id",
            "_id",
            "name",
            "price",
            "stock",
            "a",
            "b",
            "created_at",
            "updated_at",
        ];
        let numbered = (0..500).map(|n| format!("field_with_number_{n}"));
        let mut taken = [false; SLOTS];
        let mut without = 0;
        for name in names.into_iter().map(str::to_owned).chain(numbered) {
            let ([a, b], mark) = places(name.as_bytes());
            assert!(a < SLOTS && b < SLOTS && mark != 0);
            match (taken[a], taken[b]) {
                (false, _) => taken[a] = true,
                (true, false) => taken[b] = true,
                (true, true) => without += 1,
            }
        }
        assert!(without < 12, "{without} of 509 names have no place");
    }
}
