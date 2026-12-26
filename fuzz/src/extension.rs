//! The extension's targets (M7 design, step 6, targets 12 to 15, 23 and 24): its record
//! decoder, field decoder, matcher, keys, grouper, sorter and what finds the entries of
//! an index, compiled into this crate as they are (`src/lib.rs`), in an interpreter that
//! the first input starts.
//!
//! The record target compares the decoder with the Python codec, the
//! reference, and compares records with a function of its own ([`same`]), so
//! it imports `senorita` from the checkout's `python/` folder, with the
//! extension that a development install builds there (`pip install -e .`).

use std::collections::HashSet;
use std::ffi::CStr;
use std::sync::OnceLock;

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple, PyType};

use crate::codec::{Decoder, encode_record};
use crate::entries::IndexKeys;
use crate::group::Grouper;
use crate::input::Input;
use crate::keys::encode_key;
use crate::matcher::Matcher;
use crate::objects::use_classes;
use crate::pattern::PyRegex;
use crate::sort::Sorter;

/// The limits of `senorita.Config`'s defaults, for encoding again.
const MAX_SIZE: usize = 16 * 1024 * 1024;
const MAX_DEPTH: usize = 100;
/// The package, as the checkout has it.
const PYTHON_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../python");
/// Names a copy of it to use instead: a long run (`run.py`) must not change
/// with the checkout.
const PYTHON_DIR_VARIABLE: &str = "SENORITA_FUZZ_PYTHON";

/// Two values are the same record: of the same types, dicts with the same
/// fields in the same order, floats with the same bits (NaN included), and
/// decimals with the same digits; `==` says it for the rest. `alike` says it for
/// a record in a class of its own, against the one that Python's `make` makes of
/// the dict: the same values, with dicts and lists of the same classes.
const SAME: &CStr = cr#"
import decimal, struct

def alike(record, fields, make):
    made = make(fields)
    return same(record, made) and same(dict(record), dict(made))

def same(a, b):
    if type(a) is not type(b):
        return False
    if isinstance(a, float):
        return struct.pack("<d", a) == struct.pack("<d", b)
    if isinstance(a, decimal.Decimal):
        return a.as_tuple() == b.as_tuple()
    if isinstance(a, dict):
        return list(a) == list(b) and all(same(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    return a == b
"#;

/// What the targets take from Python.
struct Python3 {
    /// `same` and `alike`, above.
    same: Py<PyAny>,
    alike: Py<PyAny>,
    /// The decoder that makes dicts, and those that make a `Record` and a
    /// `Draft`, each with the class.
    dicts: Py<PyAny>,
    shapes: [(Py<PyAny>, Py<PyAny>); 2],
    /// `senorita._codec.python_decode_record`, the reference decoder.
    decode: Py<PyAny>,
    /// What the reference decoder raises for bytes that are not a record.
    refusals: Py<PyTuple>,
}

fn python(py: Python<'_>) -> &'static Python3 {
    static PYTHON: OnceLock<Python3> = OnceLock::new();
    PYTHON.get_or_init(|| {
        let dir = std::env::var(PYTHON_DIR_VARIABLE).unwrap_or_else(|_| PYTHON_DIR.to_owned());
        let sys = py.import("sys").expect("sys");
        sys.getattr("path")
            .and_then(|path| path.call_method1("insert", (0, &dir)))
            .expect("sys.path");
        let codec = py.import("senorita._codec").unwrap_or_else(|e| {
            panic!(
                "the targets need senorita and its built extension in {dir}: \
                 run `pip install -e .` in the checkout ({e})"
            )
        });
        let errors = py.import("senorita.errors").expect("senorita.errors");
        let refusals = PyTuple::new(
            py,
            [
                errors.getattr("CorruptionError").expect("CorruptionError"),
                errors
                    .getattr("IncompatibleFormatError")
                    .expect("IncompatibleFormatError"),
            ],
        )
        .expect("a tuple");
        let module = PyModule::from_code(py, SAME, c"same.py", c"same").expect("same");
        // As records.py names them to the extension that is installed.
        let records = py.import("senorita._client.records").expect("records.py");
        let class = |name| records.getattr(name).expect("a class of records.py");
        let typed = |name| class(name).cast_into::<PyType>().expect("a class");
        use_classes(
            &typed("Record"),
            &typed("RecordPart"),
            &typed("Draft"),
            &typed("RecordList"),
            class("_has_no_field").unbind(),
        )
        .expect("the classes of records");
        let decoder = |shape: &str| {
            let made = py.get_type::<Decoder>();
            let made = made.call1((HashSet::<String>::new(), false, shape));
            made.expect("a decoder").unbind()
        };
        Python3 {
            same: module.getattr("same").expect("same").unbind(),
            alike: module.getattr("alike").expect("alike").unbind(),
            dicts: decoder("dict"),
            shapes: [
                (decoder("record"), class("Record").unbind()),
                (decoder("draft"), class("Draft").unbind()),
            ],
            decode: codec
                .getattr("python_decode_record")
                .expect("python_decode_record")
                .unbind(),
            refusals: refusals.unbind(),
        }
    })
}

fn same(py: Python<'_>, a: &Bound<'_, PyAny>, b: &Bound<'_, PyAny>) -> bool {
    python(py)
        .same
        .bind(py)
        .call1((a, b))
        .and_then(|answer| answer.is_truthy())
        .expect("same() answers")
}

/// What the decoder makes of a record, or `None` for one that it leaves to the
/// Python codec.
fn quickly<'py>(decoder: &Py<PyAny>, data: &Bound<'py, PyBytes>) -> Option<Bound<'py, PyAny>> {
    let made = decoder.bind(data.py()).call_method1("quickly", (data,));
    let made = made.expect("the decoder does not raise");
    (!made.is_none()).then_some(made)
}

fn decode_record<'py>(py: Python<'py>, data: &Bound<'py, PyBytes>) -> Option<Bound<'py, PyAny>> {
    quickly(&python(py).dicts, data)
}

/// Target 12: the record decoder on any bytes, against the Python codec.
///
/// When it decodes, the Python codec must decode the same record, and the
/// record, encoded again and decoded again, stays the same. When it leaves the
/// bytes to Python, which it does for every malformed record and for types it
/// does not decode itself, Python must decode them, or refuse them as a
/// damaged record or one of a newer format. As a `Record` or a `Draft`, a record
/// is what Python's class makes of the dict, and is encoded as the dict is.
pub fn record(data: &[u8]) {
    Python::attach(|py| {
        let reference = python(py);
        let bytes = PyBytes::new(py, data);
        let python = reference.decode.bind(py).call1((&bytes,));
        match decode_record(py, &bytes) {
            Some(decoded) => {
                let python = python.unwrap_or_else(|e| {
                    panic!("the decoder decodes bytes that the Python codec refuses: {e}")
                });
                assert!(
                    same(py, &decoded, &python),
                    "the decoder and the Python codec disagree"
                );
                let again = encode_record(py, &decoded, MAX_SIZE, MAX_DEPTH, false);
                if let Some(again) = &again {
                    let twice =
                        decode_record(py, again).expect("bytes that the encoder wrote decode");
                    assert!(
                        same(py, &twice, &decoded),
                        "a round trip changed the record"
                    );
                }
                for (decoder, class) in &reference.shapes {
                    let made = quickly(decoder, &bytes)
                        .expect("a record that is decoded as a dict is decoded in every shape");
                    let alike = reference.alike.bind(py).call1((&made, &decoded, class));
                    assert!(
                        alike.and_then(|a| a.is_truthy()).expect("alike() answers"),
                        "the decoder and the class in Python make different records"
                    );
                    let stored = encode_record(py, &made, MAX_SIZE, MAX_DEPTH, false);
                    assert!(
                        stored.as_ref().map(|s| s.as_bytes())
                            == again.as_ref().map(|s| s.as_bytes()),
                        "a record is stored in another way than its dict"
                    );
                }
            }
            None => {
                if let Err(e) = python {
                    assert!(
                        e.is_instance(py, reference.refusals.bind(py).as_any()),
                        "the Python codec raised {e} for bytes that are not a record"
                    );
                }
            }
        }
    });
}

/// Target 13: the field decoder. What it keeps of a record is what the
/// decoder makes of those fields; it leaves a record to Python when the
/// decoder does, and no other that the encoder writes. The input: whether the
/// names are those to keep or to leave out, the names, then the record.
pub fn fields(data: &[u8]) {
    let mut input = Input::new(data);
    let keep = input.flag();
    let count = input.byte() % 4;
    let names: HashSet<String> = (0..count)
        .map(|_| String::from_utf8_lossy(input.piece(8)).into_owned())
        .collect();
    let record = input.rest();
    Python::attach(|py| {
        let bytes = PyBytes::new(py, record);
        let fields = py
            .get_type::<Decoder>()
            .call1((names.clone(), keep))
            .expect("a field decoder");
        let picked = fields
            .call_method1("quickly", (&bytes,))
            .expect("the field decoder does not raise");
        match (picked.is_none(), decode_record(py, &bytes)) {
            (true, None) => {}
            (false, Some(whole)) => {
                let expected = PyDict::new(py);
                let whole = whole.cast_into::<PyDict>().expect("a record is a dict");
                for (name, value) in whole.iter() {
                    let name_text: String = name.extract().expect("a field name is a str");
                    if names.contains(&name_text) == keep {
                        expected.set_item(name, value).expect("a dict");
                    }
                }
                assert!(
                    same(py, &picked, expected.as_any()),
                    "the field decoder and the decoder disagree"
                );
            }
            (true, Some(whole)) => {
                // In a field that is left out, a decimal is taken only as
                // `str` writes it, and the encoder writes no other.
                let again = encode_record(py, &whole, MAX_SIZE, MAX_DEPTH, false);
                assert!(
                    again.is_none_or(|again| again.as_bytes() != record),
                    "the field decoder leaves to Python a record that the encoder writes"
                );
            }
            (false, None) => {
                panic!("the field decoder decodes a record that the decoder leaves to Python")
            }
        }
    });
}

/// A path of one to three short names.
fn path<'py>(py: Python<'py>, input: &mut Input<'_>) -> Bound<'py, PyAny> {
    let parts = usize::from(input.byte() % 3) + 1;
    let names: Vec<String> = (0..parts)
        .map(|_| String::from_utf8_lossy(input.piece(6)).into_owned())
        .collect();
    PyList::new(py, names).expect("a list").into_any()
}

/// What a node may compare its key with directly: nothing, a number or a str.
fn plain<'py>(py: Python<'py>, input: &mut Input<'_>) -> Bound<'py, PyAny> {
    match input.byte() % 4 {
        0 => py.None().into_bound(py),
        1 => (input.u64() as i64)
            .into_pyobject(py)
            .expect("an int")
            .into_any(),
        2 => PyFloat::new(py, f64::from_bits(input.u64())).into_any(),
        _ => String::from_utf8_lossy(input.piece(8))
            .into_owned()
            .into_pyobject(py)
            .expect("a str")
            .into_any(),
    }
}

/// A matcher's program, as the query compiler makes them (`matcher.rs`,
/// `node_of`), made from the input; keys are any bytes.
fn program<'py>(py: Python<'py>, input: &mut Input<'_>, depth: usize) -> Bound<'py, PyAny> {
    let choice = if depth >= 4 {
        3 + input.byte() % 9 // those that have no others in them
    } else {
        input.byte() % 13
    };
    let tuple =
        |items: Vec<Bound<'py, PyAny>>| PyTuple::new(py, items).expect("a tuple").into_any();
    let text = |s: &str| s.into_pyobject(py).expect("a str").into_any();
    let boolean = |b: bool| b.into_pyobject(py).expect("a bool").to_owned().into_any();
    let key = |input: &mut Input<'_>| PyBytes::new(py, input.piece(24)).into_any();
    match choice {
        0 | 1 => {
            let n = usize::from(input.byte() % 4);
            let nodes: Vec<_> = (0..n).map(|_| program(py, input, depth + 1)).collect();
            let list = PyList::new(py, nodes).expect("a list").into_any();
            tuple(vec![text(if choice == 0 { "and" } else { "or" }), list])
        }
        2 => tuple(vec![text("not"), program(py, input, depth + 1)]),
        3 => {
            let at = path(py, input);
            let key = key(input);
            let missing = boolean(input.flag());
            tuple(vec![text("eq"), at, key, missing, plain(py, input)])
        }
        4 => {
            let at = path(py, input);
            let n = usize::from(input.byte() % 4);
            let keys: Vec<_> = (0..n).map(|_| key(input)).collect();
            let keys = PyList::new(py, keys).expect("a list").into_any();
            tuple(vec![text("in"), at, keys, boolean(input.flag())])
        }
        5 => {
            let op = ["$gt", "$gte", "$lt", "$lte"][usize::from(input.byte() % 4)];
            let at = path(py, input);
            let key = key(input);
            tuple(vec![text("cmp"), text(op), at, key, plain(py, input)])
        }
        6 => {
            let at = path(py, input);
            tuple(vec![text("exists"), at, boolean(input.flag())])
        }
        7 => tuple(vec![text("unknown")]),
        8 => {
            let at = path(py, input);
            tuple(vec![text("type"), at, key(input)])
        }
        9 => {
            let at = path(py, input);
            let key = key(input);
            let plain = plain(py, input);
            let part = match input.byte() % 3 {
                0 => py.None().into_bound(py),
                1 => text(&String::from_utf8_lossy(input.piece(4))),
                _ => PyBytes::new(py, input.piece(4)).into_any(),
            };
            tuple(vec![text("contains"), at, key, plain, part])
        }
        10 => {
            let at = path(py, input);
            tuple(vec![text("truthy"), at, boolean(input.flag())])
        }
        11 => {
            let at = path(py, input);
            tuple(vec![text("regex"), at, pattern(py, input.byte())])
        }
        _ => {
            let at = path(py, input);
            tuple(vec![text("length"), at, program(py, input, depth + 1)])
        }
    }
}

/// One of a few regular expressions for the matcher, compiled once, as a query
/// does it: compiling one takes longer than everything else in a run. They are
/// fixed, because the `regex` crate is fuzzed by its own project.
fn pattern<'py>(py: Python<'py>, which: u8) -> Bound<'py, PyAny> {
    static COMPILED: PyOnceLock<[Py<PyAny>; 6]> = PyOnceLock::new();
    let compiled = COMPILED.get_or_init(py, || {
        ["", "a", "^a", "b$", "[^a]", r"(?i)\w+é"].map(|source| {
            let regex = py.get_type::<PyRegex>().call1((source, "", 1000));
            regex.expect("a pattern").unbind()
        })
    });
    compiled[usize::from(which) % compiled.len()]
        .bind(py)
        .clone()
}

/// Target 14: the matcher, with a program and a record from the input. It
/// answers, or leaves the record to Python; it answers only for a record that
/// the decoder decodes; and it answers the same every time.
pub fn matcher(data: &[u8]) {
    let mut input = Input::new(data);
    Python::attach(|py| {
        let program = program(py, &mut input, 0);
        let record = PyBytes::new(py, input.rest());
        let matcher = py
            .get_type::<Matcher>()
            .call1((program,))
            .expect("a program that the compiler could make");
        let answer = matcher
            .call_method1("matches", (&record,))
            .expect("the matcher does not raise");
        let again = matcher
            .call_method1("matches", (&record,))
            .expect("the matcher does not raise");
        assert!(
            answer.eq(&again).expect("=="),
            "the matcher changed its mind"
        );
        if !answer.is_none() {
            assert!(
                decode_record(py, &record).is_some(),
                "the matcher answers for a record that the decoder leaves to Python"
            );
        }
    });
}

/// Target 15: the matcher's keys and its order of values. The keys that it
/// computes from a record's bytes, without decoding it, are those that
/// `encode_key` makes of the decoded values: "this field equals its value" must
/// not be false (but true, or left to Python). And numbers and texts order the
/// same with each other whether it compares them as they are or by their keys.
pub fn keys(data: &[u8]) {
    fn at<'py>(name: &Bound<'py, PyAny>) -> Bound<'py, PyAny> {
        let path = PyList::new(name.py(), [name]);
        path.expect("a list").into_any()
    }
    Python::attach(|py| {
        let bytes = PyBytes::new(py, data);
        let Some(record) = decode_record(py, &bytes) else {
            return;
        };
        let record = record.cast_into::<PyDict>().expect("a record is a dict");
        let answer = |program: Vec<Bound<'_, PyAny>>| {
            let program = PyTuple::new(py, program).expect("a tuple");
            let matcher = py.get_type::<Matcher>().call1((program,));
            matcher
                .and_then(|matcher| matcher.call_method1("matches", (&bytes,)))
                .and_then(|answer| answer.extract::<Option<bool>>())
                .expect("the matcher answers")
        };
        let text = |s: &str| PyString::new(py, s).into_any();
        let none = || py.None().into_bound(py);
        let mut plain = Vec::new();
        for (name, value) in record.iter() {
            let Some(key) = encode_key(py, &value) else {
                continue;
            };
            let no = PyBool::new(py, false).to_owned().into_any();
            let same = answer(vec![
                text("eq"),
                at(&name),
                key.clone().into_any(),
                no,
                none(),
            ]);
            assert_ne!(
                same,
                Some(false),
                "a field does not equal its own value: the matcher's key and encode_key differ"
            );
            if value.is_exact_instance_of::<PyInt>()
                || value.is_exact_instance_of::<PyFloat>()
                || value.is_exact_instance_of::<PyString>()
            {
                plain.push((name, value, key.into_any()));
            }
        }
        plain.truncate(8); // each is compared with each
        for (name, _, _) in &plain {
            for (_, value, key) in &plain {
                for op in ["$lt", "$lte"] {
                    let [by_key, as_it_is] = [none(), value.clone()].map(|plain| {
                        answer(vec![text("cmp"), text(op), at(name), key.clone(), plain])
                    });
                    assert_eq!(
                        by_key, as_it_is,
                        "{op}: compared as they are, two values order differently"
                    );
                }
            }
        }
    });
}

/// Asks this function in `agree.py` whether what is compiled into the target and the code
/// in Python say the same about the input.
fn agree(function: &str, data: &[u8]) {
    static MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
    const SOURCE: &str = concat!(include_str!("agree.py"), "\0");
    Python::attach(|py| {
        let module = MODULE.get_or_init(py, || {
            python(py); // makes `senorita` known
            let source = CStr::from_bytes_with_nul(SOURCE.as_bytes()).expect("no NUL in it");
            let module = PyModule::from_code(py, source, c"agree.py", c"agree").expect("agree.py");
            let classes = (
                py.get_type::<Grouper>(),
                py.get_type::<IndexKeys>(),
                py.get_type::<Sorter>(),
            );
            module.call_method1("use", classes).expect("use() returns");
            module.unbind()
        });
        let agree = module
            .bind(py)
            .call_method1(function, (PyBytes::new(py, data),));
        let agree = agree.unwrap_or_else(|e| panic!("{function}: {e}"));
        assert!(
            agree.is_truthy().expect("a bool"),
            "{function}: the extension and the code in Python disagree"
        );
    });
}

/// Target 23: the grouper, with one to three records and a query from the input. What it
/// says about them is what the code in Python says, or it leaves the query to that code.
pub fn group(data: &[u8]) {
    agree("group", data);
}

/// Target 24: the entries of a record in an index, and its place in a sort, by fields from
/// the input. They are those that the code in Python finds, or are left to it.
pub fn entries(data: &[u8]) {
    agree("entries", data);
}
