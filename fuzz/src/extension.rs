//! The extension's targets (M7 design, step 6, targets 12 to 15): its record
//! decoder, field decoder, matcher and keys, compiled into this crate as they
//! are (`src/lib.rs`), in an interpreter that the first input starts.
//!
//! The record target compares the decoder with the Python codec, the
//! reference, and compares records with a function of its own ([`same`]), so
//! it imports `senorita` from the checkout's `python/` folder, with the
//! extension that a development install builds there (`pip install -e .`).

use std::collections::HashSet;
use std::ffi::CStr;
use std::sync::OnceLock;

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};

use crate::codec::{Fields, decode_record, encode_record};
use crate::input::Input;
use crate::keys::encode_key;
use crate::matcher::Matcher;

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
/// decimals with the same digits; `==` says it for the rest.
const SAME: &CStr = cr#"
import decimal, struct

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
    /// `same`, above.
    same: Py<PyAny>,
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
        Python3 {
            same: module.getattr("same").expect("same").unbind(),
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

/// Target 12: the record decoder on any bytes, against the Python codec.
///
/// When it decodes, the Python codec must decode the same record, and the
/// record, encoded again and decoded again, stays the same. When it leaves the
/// bytes to Python, which it does for every malformed record and for types it
/// does not decode itself, Python must decode them, or refuse them as a
/// damaged record or one of a newer format.
pub fn record(data: &[u8]) {
    Python::attach(|py| {
        let reference = python(py);
        let bytes = PyBytes::new(py, data);
        let python = reference.decode.bind(py).call1((&bytes,));
        match decode_record(py, bytes.as_any()) {
            Some(decoded) => {
                let python = python.unwrap_or_else(|e| {
                    panic!("the decoder decodes bytes that the Python codec refuses: {e}")
                });
                assert!(
                    same(py, &decoded, &python),
                    "the decoder and the Python codec disagree"
                );
                if let Some(again) = encode_record(py, &decoded, MAX_SIZE, MAX_DEPTH, false) {
                    let twice = decode_record(py, again.as_any())
                        .expect("bytes that the encoder wrote decode");
                    assert!(
                        same(py, &twice, &decoded),
                        "a round trip changed the record"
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
            .get_type::<Fields>()
            .call1((names.clone(), keep))
            .expect("a field decoder");
        let picked = fields
            .call_method1("decode", (&bytes,))
            .expect("the field decoder does not raise");
        match (picked.is_none(), decode_record(py, bytes.as_any())) {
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

/// What a node may compare its key with directly: nothing, an int or a str.
fn plain<'py>(py: Python<'py>, input: &mut Input<'_>) -> Bound<'py, PyAny> {
    match input.byte() % 3 {
        0 => py.None().into_bound(py),
        1 => (input.u64() as i64)
            .into_pyobject(py)
            .expect("an int")
            .into_any(),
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
        3 + input.byte() % 5
    } else {
        input.byte() % 8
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
        _ => tuple(vec![text("unknown")]),
    }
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
                decode_record(py, record.as_any()).is_some(),
                "the matcher answers for a record that the decoder leaves to Python"
            );
        }
    });
}

/// Target 15: the keys that the matcher computes from a record's bytes,
/// without decoding it, are those that `encode_key` makes of the decoded
/// values. For each field of a record that decodes, the filter "the field
/// equals its value", with the key of the value, must not be false: true, or
/// left to Python.
pub fn keys(data: &[u8]) {
    Python::attach(|py| {
        let bytes = PyBytes::new(py, data);
        let Some(record) = decode_record(py, bytes.as_any()) else {
            return;
        };
        let record = record.cast_into::<PyDict>().expect("a record is a dict");
        for (name, value) in record.iter() {
            let Some(key) = encode_key(py, &value) else {
                continue;
            };
            let at = PyList::new(py, [name]).expect("a list");
            let program = PyTuple::new(
                py,
                [
                    "eq".into_pyobject(py).expect("a str").into_any(),
                    at.into_any(),
                    key.into_any(),
                    false
                        .into_pyobject(py)
                        .expect("a bool")
                        .to_owned()
                        .into_any(),
                    py.None().into_bound(py),
                ],
            )
            .expect("a tuple");
            let answer = py
                .get_type::<Matcher>()
                .call1((program,))
                .and_then(|matcher| matcher.call_method1("matches", (&bytes,)))
                .expect("the matcher answers");
            assert!(
                answer.is_none() || answer.is_truthy().expect("a bool"),
                "a field does not equal its own value: the matcher's key and encode_key differ"
            );
        }
    });
}
