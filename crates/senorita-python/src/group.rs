//! Groups and totals of stored records (M7 design, step 10): `$group` of a
//! pipeline, and `group()`, `sum()`, `min()`, `distinct()` and the like of
//! `selection.py`.
//!
//! A [`Grouper`] reads the bytes of the records, and makes no Python object
//! before the end. It knows the usual expressions and values. At the first
//! record with anything else it gives up for good, and Python starts again from
//! the first record. So the Python code (`aggregate.py`, `selection.py`) stays
//! the reference, also for every error: what a grouper says at the end is what
//! that code would have said.

use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::mem;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

use crate::codec::{
    T_BIGINT, T_DECIMAL, T_DICT, T_FALSE, T_FLOAT, T_INT, T_LIST, T_NONE, T_STR, T_TRUE, value_at,
};
use crate::keys::{
    END, K_BOOL, K_DICT, K_LIST, K_NAN, K_NULL, K_STR, digits_of, escaped, float_key, int_key,
    number,
};
use crate::matcher::{Found, array, count, field, fields_of, key_of, resolve, sized, skip};
use crate::objects::decimal;

/// `None`: this is for Python.
type Usual<T = ()> = Option<T>;

// --- numbers ----------------------------------------------------------------------------

/// `digits` times ten to the power of `exponent`: a `Decimal` that is no infinity,
/// no NaN, and no zero with a minus sign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Decimal {
    digits: i128,
    exponent: i32,
}

/// Greater exponents are for Python, whose context can have a limit.
const MOST_EXPONENT: u32 = 500;

impl Decimal {
    /// From its text in a record, as `str()` writes it.
    fn of(text: &[u8]) -> Usual<Self> {
        let (negative, text) = match text {
            [b'-', rest @ ..] => (true, rest),
            _ => (false, text),
        };
        let (mut digits, mut exponent) = (0i128, 0i32);
        let (mut any_digit, mut in_fraction) = (false, false);
        for (i, &byte) in text.iter().enumerate() {
            match byte {
                b'0'..=b'9' => {
                    any_digit = true;
                    digits = digits.checked_mul(10)?;
                    digits = digits.checked_add(i128::from(byte - b'0'))?;
                    exponent = exponent.checked_sub(i32::from(in_fraction))?;
                }
                b'.' if !in_fraction => in_fraction = true,
                b'E' => {
                    let written = std::str::from_utf8(&text[i + 1..]).ok()?;
                    exponent = exponent.checked_add(written.parse().ok()?)?;
                    break;
                }
                _ => return None, // NaN, Infinity
            }
        }
        if !any_digit || (negative && digits == 0) || exponent.unsigned_abs() > MOST_EXPONENT {
            return None;
        }
        let digits = if negative { -digits } else { digits };
        Some(Self { digits, exponent })
    }

    /// `Decimal(n)` in Python.
    fn whole(n: i128) -> Self {
        Self {
            digits: n,
            exponent: 0,
        }
    }

    /// The result of a computation, if Python's context leaves it as it is: with
    /// less than `most` as its digits.
    fn within(self, most: u128) -> Usual<Self> {
        let fits =
            self.digits.unsigned_abs() < most && self.exponent.unsigned_abs() <= MOST_EXPONENT;
        fits.then_some(self)
    }

    /// The exact sum. Its exponent is the smaller one of the two, as in Python.
    fn plus(self, other: Self) -> Usual<Self> {
        let exponent = self.exponent.min(other.exponent);
        let digits = |n: Self| {
            let power = 10i128.checked_pow((n.exponent - exponent).unsigned_abs())?;
            n.digits.checked_mul(power)
        };
        Some(Self {
            digits: digits(self)?.checked_add(digits(other)?)?,
            exponent,
        })
    }

    fn times(self, other: Self) -> Usual<Self> {
        let digits = self.digits.checked_mul(other.digits)?;
        if digits == 0 && (self.digits < 0 || other.digits < 0) {
            return None; // a zero with a minus sign
        }
        Some(Self {
            digits,
            exponent: self.exponent + other.exponent,
        })
    }

    fn compute(self, op: Math, other: Self, most: u128) -> Usual<Self> {
        let result = match op {
            Math::Add => self.plus(other)?,
            Math::Subtract => self.plus(Self {
                digits: other.digits.checked_neg()?,
                ..other
            })?,
            Math::Multiply => self.times(other)?,
            Math::Divide | Math::Mod => return None, // these can round
        };
        result.within(most)
    }

    /// A text that `Decimal()` takes for it.
    fn text(self) -> String {
        format!("{}E{}", self.digits, self.exponent)
    }

    fn key(self, out: &mut Vec<u8>) {
        let mut digits = [0; 39];
        let len = digits_of(self.digits.unsigned_abs(), &mut digits);
        number(
            out,
            self.digits < 0,
            &digits[..len],
            i64::from(self.exponent),
        );
    }
}

/// An operator of expressions for two numbers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Math {
    Add,
    Subtract,
    Multiply,
    Divide,
    Mod,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Number {
    Int(i128),
    Float(f64),
    Decimal(Decimal),
}

/// Whole numbers up to this one are floats, too.
const EXACT: u128 = 1 << 53;

/// `a / b` in Python: the float next to the exact quotient.
fn quotient(a: i128, b: i128) -> Usual<f64> {
    let exact = a.unsigned_abs() <= EXACT && b.unsigned_abs() <= EXACT;
    (exact && b != 0).then(|| a as f64 / b as f64)
}

impl Number {
    /// What Python makes of the two (`totals.in_one_kind`, `expr._binary`).
    fn compute(self, op: Math, other: Self, most: u128) -> Usual<Self> {
        let (a, b) = match (self, other) {
            (Number::Int(a), Number::Int(b)) => return Self::ints(op, a, b),
            (Number::Decimal(a), Number::Decimal(b)) => {
                return a.compute(op, b, most).map(Number::Decimal);
            }
            (Number::Decimal(a), Number::Int(b)) => {
                let result = a.compute(op, Decimal::whole(b), most);
                return result.map(Number::Decimal);
            }
            (Number::Int(a), Number::Decimal(b)) => {
                let result = Decimal::whole(a).compute(op, b, most);
                return result.map(Number::Decimal);
            }
            // A float counts as Python shows it.
            (Number::Decimal(_), Number::Float(_)) | (Number::Float(_), Number::Decimal(_)) => {
                return None;
            }
            (Number::Float(a), Number::Float(b)) => (a, b),
            (Number::Float(a), Number::Int(b)) => (a, b as f64),
            (Number::Int(a), Number::Float(b)) => (a as f64, b),
        };
        let result = match op {
            Math::Add => a + b,
            Math::Subtract => a - b,
            Math::Multiply => a * b,
            Math::Divide | Math::Mod if b == 0.0 => return None, // an error
            Math::Divide => a / b,
            Math::Mod => {
                let rest = a.abs() % b.abs();
                if a < 0.0 { -rest } else { rest }
            }
        };
        Some(Number::Float(result))
    }

    fn ints(op: Math, a: i128, b: i128) -> Usual<Self> {
        Some(Number::Int(match op {
            Math::Add => a.checked_add(b)?,
            Math::Subtract => a.checked_sub(b)?,
            Math::Multiply => a.checked_mul(b)?,
            Math::Divide => return quotient(a, b).map(Number::Float),
            Math::Mod => {
                let rest = a.unsigned_abs().checked_rem(b.unsigned_abs())?;
                let rest = i128::try_from(rest).ok()?;
                if a < 0 { -rest } else { rest }
            }
        }))
    }

    fn is_true(self) -> bool {
        match self {
            Number::Int(n) => n != 0,
            Number::Float(x) => x != 0.0,
            Number::Decimal(x) => x.digits != 0,
        }
    }

    fn to_python(self, py: Python<'_>) -> Usual<Bound<'_, PyAny>> {
        match self {
            Number::Int(n) => n.into_pyobject(py).ok().map(Bound::into_any),
            Number::Float(x) => Some(PyFloat::new(py, x).into_any()),
            Number::Decimal(x) => decimal(py, &x.text()).ok(),
        }
    }
}

/// `sum + value`, and `lost` with what this addition loses (`totals._plus`).
fn plus(sum: f64, lost: f64, value: f64) -> (f64, f64) {
    let after = sum + value;
    if sum.abs() >= value.abs() {
        (after, lost + ((sum - after) + value))
    } else {
        (after, lost + ((value - after) + sum))
    }
}

/// Adds up numbers, and counts them: `totals.Total`.
#[derive(Clone, Debug, Default)]
struct Total {
    count: u64,
    int: i128,
    float: Option<f64>,
    lost: f64,
    decimal: Option<Box<Decimal>>,
}

impl Total {
    fn add(&mut self, value: Number, most: u128) -> Usual {
        self.count += 1;
        match value {
            Number::Int(n) => self.int = self.int.checked_add(n)?,
            Number::Float(x) => match self.float {
                None => self.float = Some(x),
                Some(sum) => {
                    let (sum, lost) = plus(sum, self.lost, x);
                    (self.float, self.lost) = (Some(sum), lost);
                }
            },
            Number::Decimal(x) => match &mut self.decimal {
                None => self.decimal = Some(Box::new(x)),
                Some(sum) => **sum = sum.compute(Math::Add, x, most)?,
            },
        }
        Some(())
    }

    /// Decimals together with floats are for Python.
    fn sum(&self, most: u128) -> Usual<Number> {
        Some(match (self.float, &self.decimal) {
            (None, None) => Number::Int(self.int),
            (Some(sum), None) => {
                let (sum, lost) = plus(sum, self.lost, self.int as f64);
                // Past the largest float, what was lost is no number any more.
                Number::Float(sum + if lost.is_finite() { lost } else { 0.0 })
            }
            (None, Some(sum)) => {
                Number::Decimal(sum.compute(Math::Add, Decimal::whole(self.int), most)?)
            }
            (Some(_), Some(_)) => return None,
        })
    }

    /// Python divides where that can round in a way of its own.
    fn average<'py>(&self, py: Python<'py>, most: u128) -> Usual<Bound<'py, PyAny>> {
        if self.count == 0 {
            return Some(py.None().into_bound(py));
        }
        let sum = self.sum(most)?;
        let average = match sum {
            Number::Int(n) => quotient(n, i128::from(self.count)),
            Number::Float(x) => Some(x / self.count as f64),
            Number::Decimal(_) => None,
        };
        match average {
            Some(x) => Number::Float(x).to_python(py),
            None => sum.to_python(py)?.div(self.count).ok(),
        }
    }
}

// --- values and expressions ---------------------------------------------------------------

/// The bytes that a value is in.
#[derive(Clone, Copy, Debug)]
enum Place {
    Record,
    /// `Seen::made`: computed for this record.
    Made,
    /// `Program::texts`: the constants.
    Texts,
}

#[derive(Clone, Copy, Debug)]
enum Value {
    Missing,
    Null,
    Bool(bool),
    Number(Number),
    /// Any other, in its stored form: where its type tag is.
    At(Place, usize),
}

impl Value {
    /// The stored value at `pos`.
    fn stored(data: &[u8], place: Place, pos: usize) -> Usual<Self> {
        Some(match *data.get(pos)? {
            T_NONE => Value::Null,
            tag @ (T_FALSE | T_TRUE) => Value::Bool(tag == T_TRUE),
            T_INT => Value::Number(Number::Int(i128::from(i64::from_le_bytes(array(
                data,
                pos + 1,
            )?)))),
            T_FLOAT => Value::Number(Number::Float(f64::from_le_bytes(array(data, pos + 1)?))),
            _ => Value::At(place, pos),
        })
    }

    fn is_null(self) -> bool {
        matches!(self, Value::Missing | Value::Null)
    }
}

/// What a comparison asks of the order of its two sides.
#[derive(Clone, Copy, Debug)]
enum Test {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

impl Test {
    fn holds(self, order: Ordering) -> bool {
        match self {
            Test::Eq => order.is_eq(),
            Test::Ne => order.is_ne(),
            Test::Gt => order.is_gt(),
            Test::Gte => order.is_ge(),
            Test::Lt => order.is_lt(),
            Test::Lte => order.is_le(),
        }
    }
}

/// An expression of `expr.py`.
enum Expr {
    Constant(Value),
    /// The whole record.
    Root,
    /// The value at `Program::paths[i]`.
    Field(usize),
    Dict(Vec<(Vec<u8>, Expr)>),
    List(Vec<Expr>),
    /// `$add` and `$multiply`.
    Fold(Math, Vec<Expr>),
    Math(Math, Box<[Expr; 2]>),
    Abs(Box<Expr>),
    Compare(Test, Box<[Expr; 2]>),
    All(Vec<Expr>),
    Any(Vec<Expr>),
    Not(Box<Expr>),
    Cond(Box<[Expr; 3]>),
    IfNull(Box<[Expr; 2]>),
    Size(Box<Expr>),
}

/// Where a value is in a record.
#[derive(PartialEq)]
struct Path {
    /// `Program::firsts[i]`, or with `None`, the element that `$unwind` is at.
    first: Option<usize>,
    rest: Vec<Vec<u8>>,
}

/// What happens to a value in its group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Count,
    Sum,
    Average,
    Min,
    Max,
    First,
    Last,
    List,
    Distinct,
}

enum Work {
    /// `$group`: its key, and what its accumulators take. Before it, there can be
    /// an `$unwind` of the list at a path, which leaves out records without
    /// elements, or not.
    Stage {
        unwind: Option<(usize, bool)>,
        key: Expr,
        totals: Vec<(Op, Expr)>,
        /// `_id`, and the names of the accumulators.
        names: Vec<Py<PyString>>,
    },
    /// The words of `selection.py`: one group for each value at the paths `by`
    /// (or for each combination, or one for all without a path), and what the
    /// values at the path `value` come to in it. A list counts for each of its
    /// elements.
    Words {
        by: Vec<usize>,
        op: Op,
        value: Option<usize>,
    },
}

struct Program {
    work: Work,
    paths: Vec<Path>,
    /// The first names of the paths, each once.
    firsts: Vec<Vec<u8>>,
    texts: Vec<u8>,
    /// The digits of a decimal that Python's context rounds: ten to the power of
    /// its precision. 0: decimals are for Python.
    most_digits: u128,
    most_groups: usize,
    memory: usize,
}

/// What looking at records needs, kept from one record to the next.
#[derive(Default)]
struct Seen {
    /// Where the value of each of `Program::firsts` is in the record.
    top: Vec<Option<usize>>,
    /// The value at each of `Program::paths`, once it was asked for.
    found: Vec<Option<Value>>,
    made: Vec<u8>,
    compared: Vec<u8>,
}

/// One record being looked at, or one that `$unwind` makes of it.
struct Look<'a> {
    program: &'a Program,
    data: &'a [u8],
    /// Where the element is that `$unwind` is at.
    element: Option<usize>,
    seen: &'a mut Seen,
}

/// Adds the type tag of a list or a dict to `out`, and room for its size, which
/// `close` fills in. Returns where that is.
fn open(out: &mut Vec<u8>, tag: u8) -> usize {
    out.push(tag);
    out.extend_from_slice(&[0; 4]);
    out.len() - 4
}

fn close(out: &mut [u8], size: usize, n: usize) -> Usual {
    let n = u32::try_from(n).ok()?;
    out[size..size + 4].copy_from_slice(&n.to_le_bytes());
    Some(())
}

/// Adds what `expr._walk` finds at `rest` from `pos` to `out`: a list on the way
/// becomes the list of what its elements have there. `false`: it finds nothing.
fn mapped(data: &[u8], pos: usize, rest: &[Vec<u8>], out: &mut Vec<u8>) -> Usual<bool> {
    let Some((part, after)) = rest.split_first() else {
        out.extend_from_slice(&data[pos..skip(data, pos)?]);
        return Some(true);
    };
    match *data.get(pos)? {
        T_DICT => match field(data, pos, part)? {
            Some(value) => mapped(data, value, after, out),
            None => Some(false),
        },
        T_LIST => {
            let size = open(out, T_LIST);
            let mut found = 0;
            let (n, mut element) = count(data, pos + 1)?;
            for _ in 0..n {
                if matches!(data.get(element)?, &T_DICT | &T_LIST) {
                    found += usize::from(mapped(data, element, rest, out)?);
                }
                element = skip(data, element)?;
            }
            close(out, size, found)?;
            Some(true)
        }
        _ => Some(false),
    }
}

/// The elements of the list at `pos`, or `pos` itself if it is no list.
fn elements(data: &[u8], pos: usize, out: &mut Vec<usize>) -> Usual {
    if *data.get(pos)? != T_LIST {
        out.push(pos);
        return Some(());
    }
    let (n, mut element) = count(data, pos + 1)?;
    for _ in 0..n {
        out.push(element);
        element = skip(data, element)?;
    }
    Some(())
}

/// Whether `paths.position` takes a part of a path for a position in a list.
fn is_position(part: &[u8]) -> bool {
    part.len() <= 9 && part.iter().all(u8::is_ascii_digit)
}

/// All values at `rest` from `pos`, a list counting for each of its elements
/// (`selection._values`).
fn each(data: &[u8], pos: usize, rest: &[Vec<u8>], out: &mut Vec<usize>) -> Usual {
    let Some((part, after)) = rest.split_first() else {
        return elements(data, pos, out);
    };
    match *data.get(pos)? {
        T_DICT => match field(data, pos, part)? {
            Some(value) => each(data, value, after, out),
            None => Some(()),
        },
        T_LIST if is_position(part) => None,
        T_LIST => {
            let (n, mut element) = count(data, pos + 1)?;
            for _ in 0..n {
                if *data.get(element)? == T_DICT {
                    each(data, element, rest, out)?;
                }
                element = skip(data, element)?;
            }
            Some(())
        }
        _ => Some(()),
    }
}

impl Look<'_> {
    fn bytes(&self, place: Place) -> &[u8] {
        match place {
            Place::Record => self.data,
            Place::Made => &self.seen.made,
            Place::Texts => &self.program.texts,
        }
    }

    fn field(&mut self, index: usize) -> Usual<Value> {
        if let Some(value) = self.seen.found[index] {
            return Some(value);
        }
        let path = &self.program.paths[index];
        let start = path.first.map_or(self.element, |i| self.seen.top[i]);
        let value = match start {
            None => Value::Missing,
            Some(pos) => match resolve(self.data, pos, &path.rest) {
                Found::Missing => Value::Missing,
                Found::At(pos) => Value::stored(self.data, Place::Record, pos)?,
                Found::Unknown => {
                    let made = self.seen.made.len();
                    if mapped(self.data, pos, &path.rest, &mut self.seen.made)? {
                        Value::At(Place::Made, made)
                    } else {
                        Value::Missing
                    }
                }
            },
        };
        self.seen.found[index] = Some(value);
        Some(value)
    }

    /// The number that `value` is. The inner `None`: it is none.
    fn number(&self, value: Value) -> Usual<Option<Number>> {
        let Value::At(place, pos) = value else {
            return Some(match value {
                Value::Number(number) => Some(number),
                _ => None,
            });
        };
        let data = self.bytes(place);
        match *data.get(pos)? {
            T_DECIMAL if self.program.most_digits > 0 => {
                let number = Decimal::of(sized(data, pos + 1)?.0)?;
                Some(Some(Number::Decimal(number)))
            }
            T_DECIMAL | T_BIGINT => None,
            _ => Some(None),
        }
    }

    /// `expr.truthy`.
    fn is_true(&self, value: Value) -> Usual<bool> {
        Some(match value {
            Value::Missing | Value::Null => false,
            Value::Bool(value) => value,
            _ => self.number(value)?.is_none_or(Number::is_true),
        })
    }

    /// Adds the key of `value` to `out`, that of `None` if it is missing.
    fn key(&self, value: Value, out: &mut Vec<u8>) -> Usual {
        match value {
            Value::Missing | Value::Null => out.push(K_NULL),
            Value::Bool(value) => out.extend_from_slice(&[K_BOOL, u8::from(value)]),
            Value::Number(Number::Int(n)) => int_key(out, n),
            Value::Number(Number::Float(x)) => float_key(out, x),
            Value::Number(Number::Decimal(x)) => x.key(out),
            Value::At(place, pos) => return key_of(self.bytes(place), pos, out, 0),
        }
        Some(())
    }

    /// Adds the stored form of `value` to `out`. `false`: it is missing.
    fn write(&self, value: Value, out: &mut Vec<u8>) -> Usual<bool> {
        match value {
            Value::Missing => return Some(false),
            Value::Null => out.push(T_NONE),
            Value::Bool(value) => out.push(if value { T_TRUE } else { T_FALSE }),
            Value::Number(Number::Int(n)) => {
                out.push(T_INT);
                out.extend_from_slice(&i64::try_from(n).ok()?.to_le_bytes());
            }
            Value::Number(Number::Float(x)) => {
                out.push(T_FLOAT);
                out.extend_from_slice(&x.to_le_bytes());
            }
            Value::Number(Number::Decimal(x)) => {
                let text = x.text();
                out.push(T_DECIMAL);
                out.extend_from_slice(&u32::try_from(text.len()).ok()?.to_le_bytes());
                out.extend_from_slice(text.as_bytes());
            }
            Value::At(place, pos) => {
                let data = self.bytes(place);
                out.extend_from_slice(&data[pos..skip(data, pos)?]);
            }
        }
        Some(true)
    }

    fn eval(&mut self, expr: &Expr) -> Usual<Value> {
        let most = self.program.most_digits;
        Some(match expr {
            Expr::Constant(value) => *value,
            Expr::Root => Value::At(Place::Record, 1),
            Expr::Field(index) => self.field(*index)?,
            Expr::Dict(_) | Expr::List(_) => {
                let mut out = Vec::new();
                self.store(expr, &mut out)?;
                let made = self.seen.made.len();
                self.seen.made.append(&mut out);
                Value::At(Place::Made, made)
            }
            Expr::Fold(op, terms) => {
                // With one that is null, the others make no difference.
                let start = i128::from(*op == Math::Multiply);
                let (mut total, mut null) = (Some(Number::Int(start)), false);
                for term in terms {
                    let value = self.eval(term)?;
                    null |= value.is_null();
                    total = match (total, self.number(value)?) {
                        (Some(total), Some(value)) => total.compute(*op, value, most),
                        _ => None,
                    };
                }
                if null {
                    Value::Null
                } else {
                    Value::Number(total?)
                }
            }
            Expr::Math(op, sides) => {
                let (a, b) = (self.eval(&sides[0])?, self.eval(&sides[1])?);
                if a.is_null() || b.is_null() {
                    return Some(Value::Null);
                }
                let (a, b) = (self.number(a)??, self.number(b)??);
                Value::Number(a.compute(*op, b, most)?)
            }
            Expr::Abs(inner) => {
                let value = self.eval(inner)?;
                if value.is_null() {
                    return Some(Value::Null);
                }
                Value::Number(match self.number(value)?? {
                    Number::Int(n) => Number::Int(n.checked_abs()?),
                    Number::Float(x) => Number::Float(x.abs()),
                    Number::Decimal(x) => Number::Decimal(Decimal {
                        digits: x.digits.checked_abs()?,
                        ..x
                    }),
                })
            }
            Expr::Compare(test, sides) => {
                let (a, b) = (self.eval(&sides[0])?, self.eval(&sides[1])?);
                let mut keys = mem::take(&mut self.seen.compared);
                keys.clear();
                self.key(a, &mut keys)?;
                let end = keys.len();
                self.key(b, &mut keys)?;
                let order = keys[..end].cmp(&keys[end..]);
                self.seen.compared = keys;
                Value::Bool(test.holds(order))
            }
            Expr::All(items) => {
                for item in items {
                    let value = self.eval(item)?;
                    if !self.is_true(value)? {
                        return Some(Value::Bool(false));
                    }
                }
                Value::Bool(true)
            }
            Expr::Any(items) => {
                for item in items {
                    let value = self.eval(item)?;
                    if self.is_true(value)? {
                        return Some(Value::Bool(true));
                    }
                }
                Value::Bool(false)
            }
            Expr::Not(inner) => {
                let value = self.eval(inner)?;
                Value::Bool(!self.is_true(value)?)
            }
            Expr::Cond(parts) => {
                let [test, yes, no] = parts.as_ref();
                let test = self.eval(test)?;
                self.eval(if self.is_true(test)? { yes } else { no })?
            }
            Expr::IfNull(parts) => {
                let value = self.eval(&parts[0])?;
                if value.is_null() {
                    self.eval(&parts[1])?
                } else {
                    value
                }
            }
            Expr::Size(inner) => {
                let Value::At(place, pos) = self.eval(inner)? else {
                    return None; // an error
                };
                let data = self.bytes(place);
                if *data.get(pos)? != T_LIST {
                    return None;
                }
                let n = i128::try_from(count(data, pos + 1)?.0).ok()?;
                Value::Number(Number::Int(n))
            }
        })
    }

    /// Adds the stored form of what `expr` is to `out`. `false`: it is missing.
    fn store(&mut self, expr: &Expr, out: &mut Vec<u8>) -> Usual<bool> {
        match expr {
            Expr::Dict(fields) => {
                let size = open(out, T_DICT);
                let mut n = 0;
                for (name, item) in fields {
                    let before = out.len();
                    out.extend_from_slice(&u32::try_from(name.len()).ok()?.to_le_bytes());
                    out.extend_from_slice(name);
                    if self.store(item, out)? {
                        n += 1;
                    } else {
                        out.truncate(before);
                    }
                }
                close(out, size, n)?;
                Some(true)
            }
            Expr::List(items) => {
                let size = open(out, T_LIST);
                for item in items {
                    if !self.store(item, out)? {
                        out.push(T_NONE);
                    }
                }
                close(out, size, items.len())?;
                Some(true)
            }
            _ => {
                let value = self.eval(expr)?;
                self.write(value, out)
            }
        }
    }

    /// Adds the key of what `expr` is to `out`, for the groups: two of them are the
    /// same if the values are equal. But it does not say which of two comes first,
    /// as the names in a dict are not in order. `false`: it is missing.
    fn key_of(&mut self, expr: &Expr, out: &mut Vec<u8>) -> Usual<bool> {
        match expr {
            Expr::Dict(fields) => {
                out.push(K_DICT);
                for (name, item) in fields {
                    let before = out.len();
                    out.push(K_STR);
                    escaped(out, name);
                    if !self.key_of(item, out)? {
                        out.truncate(before);
                    }
                }
                out.push(END);
                Some(true)
            }
            Expr::List(items) => {
                out.push(K_LIST);
                for item in items {
                    if !self.key_of(item, out)? {
                        out.push(K_NULL);
                    }
                }
                out.push(END);
                Some(true)
            }
            _ => match self.eval(expr)? {
                Value::Missing => Some(false),
                value => self.key(value, out).map(|()| true),
            },
        }
    }
}

// --- groups -----------------------------------------------------------------------------

/// Different values, by their keys: where each is in `values`, their stored
/// forms, in the order in which they came.
#[derive(Default)]
struct Set {
    places: HashMap<Box<[u8]>, usize>,
    values: Vec<u8>,
}

/// What the values of one group come to so far.
enum Cell {
    Count(u64),
    Total(Total),
    /// The stored form of the least or the greatest value, or of the first or the
    /// last one, and its key. Empty: there was none yet.
    One {
        value: Vec<u8>,
        key: Vec<u8>,
    },
    /// The stored forms of the values, one after another.
    List(Vec<u8>),
    Set(Box<Set>),
}

impl Cell {
    fn new(op: Op) -> Self {
        match op {
            Op::Count => Cell::Count(0),
            Op::Sum | Op::Average => Cell::Total(Total::default()),
            Op::Min | Op::Max | Op::First | Op::Last => Cell::One {
                value: Vec::new(),
                key: Vec::new(),
            },
            Op::List => Cell::List(Vec::new()),
            Op::Distinct => Cell::Set(Box::default()),
        }
    }

    /// Takes the next value. `strict`: a sum of anything but numbers is an error,
    /// which Python raises. `held` counts the bytes that all groups keep.
    fn add(
        &mut self,
        look: &Look<'_>,
        op: Op,
        value: Value,
        strict: bool,
        held: &mut usize,
    ) -> Usual {
        match self {
            Cell::Count(n) => *n += 1,
            Cell::Total(total) => match look.number(value)? {
                Some(number) => total.add(number, look.program.most_digits)?,
                None if strict && !value.is_null() => return None,
                None => {}
            },
            Cell::One { value: old, .. } if op == Op::First || op == Op::Last => {
                if op == Op::Last || old.is_empty() {
                    *held -= old.len();
                    old.clear();
                    if !look.write(value, old)? {
                        old.push(T_NONE);
                    }
                    *held += old.len();
                }
            }
            Cell::One { value: old, key } => {
                if value.is_null() {
                    return Some(());
                }
                // The new key goes behind the old one, and then in its place.
                let end = key.len();
                look.key(value, key)?;
                let order = key[end..].cmp(&key[..end]);
                let better = if op == Op::Min {
                    Ordering::Less
                } else {
                    Ordering::Greater
                };
                if end > 0 && order != better {
                    key.truncate(end);
                    return Some(());
                }
                key.drain(..end);
                *held -= old.len();
                old.clear();
                look.write(value, old)?;
                *held += old.len();
            }
            Cell::List(values) => {
                let before = values.len();
                look.write(value, values)?;
                *held += values.len() - before;
            }
            Cell::Set(set) => {
                if matches!(value, Value::Missing) {
                    return Some(());
                }
                let mut key = Vec::new();
                look.key(value, &mut key)?;
                if let Entry::Vacant(place) = set.places.entry(key.into_boxed_slice()) {
                    let before = set.values.len();
                    *held += place.key().len();
                    place.insert(before);
                    look.write(value, &mut set.values)?;
                    *held += set.values.len() - before;
                }
            }
        }
        Some(())
    }

    fn result<'py>(
        &self,
        py: Python<'py>,
        op: Op,
        most: u128,
        sorted: bool,
    ) -> Usual<Bound<'py, PyAny>> {
        match self {
            Cell::Count(n) => n.into_pyobject(py).ok().map(Bound::into_any),
            Cell::Total(total) if op == Op::Sum => total.sum(most)?.to_python(py),
            Cell::Total(total) => total.average(py, most),
            Cell::One { value, .. } if value.is_empty() => Some(py.None().into_bound(py)),
            Cell::One { value, .. } => value_at(py, value, 0),
            Cell::List(values) => {
                let list = PyList::empty(py);
                let mut pos = 0;
                while pos < values.len() {
                    list.append(value_at(py, values, pos)?).ok()?;
                    pos = skip(values, pos)?;
                }
                Some(list.into_any())
            }
            Cell::Set(set) => {
                let mut found: Vec<_> = set.places.iter().collect();
                if sorted {
                    found.sort_unstable();
                } else {
                    found.sort_unstable_by_key(|&(_, &pos)| pos);
                }
                let values = found
                    .iter()
                    .map(|&(_, &pos)| value_at(py, &set.values, pos));
                let list = PyList::new(py, values.collect::<Usual<Vec<_>>>()?);
                list.ok().map(Bound::into_any)
            }
        }
    }
}

/// Why it does not go on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Over {
    /// There is something that only Python knows.
    Unusual,
    /// Too many groups.
    Groups,
    /// They hold too much.
    Memory,
}

/// The groups by the bytes of their keys, numbered in the order in which they came.
#[derive(Default)]
struct Groups {
    places: HashMap<Box<[u8]>, usize>,
    /// The stored forms of what they are named by, one after another, and where
    /// that of each ends.
    names: Vec<u8>,
    ends: Vec<usize>,
    /// As many for each as there are totals.
    cells: Vec<Cell>,
    /// Bytes that all of this keeps, counted as in storage.
    held: usize,
}

impl Groups {
    fn name(&self, group: usize) -> &[u8] {
        let start = group.checked_sub(1).map_or(0, |last| self.ends[last]);
        &self.names[start..self.ends[group]]
    }

    /// A new group, whose name was added to `names` already.
    fn add(&mut self, key: &[u8], size: usize) -> usize {
        let group = self.ends.len();
        self.ends.push(self.names.len());
        self.places.insert(key.into(), group);
        self.held += size;
        group
    }

    /// The groups of the words in the order of the values that they are named by.
    fn in_order(&self) -> Usual<Vec<usize>> {
        let mut order = Vec::with_capacity(self.ends.len());
        for group in 0..self.ends.len() {
            let name = self.name(group);
            let (mut key, mut pos) = (Vec::new(), 0);
            while pos < name.len() {
                key_of(name, pos, &mut key, 0)?;
                pos = skip(name, pos)?;
            }
            order.push((key, group));
        }
        order.sort_unstable();
        Some(order.into_iter().map(|(_, group)| group).collect())
    }
}

/// For the words: the values of a record at one path after another.
#[derive(Default)]
struct Values {
    /// Where the values are that the totals take.
    taken: Vec<usize>,
    /// For the group: where the values at one path are.
    at: Vec<usize>,
    /// The keys and the names of the groups, of all paths one after another.
    keys: Vec<u8>,
    names: Vec<u8>,
    /// Where those of each value are.
    parts: Vec<(Range<usize>, Range<usize>)>,
    /// Where the parts of each path end.
    ends: Vec<usize>,
    /// The part of each path that it is the turn of.
    turn: Vec<usize>,
}

#[derive(Default)]
struct State {
    seen: Seen,
    values: Values,
    key: Vec<u8>,
    name: Vec<u8>,
    groups: Groups,
    /// Records so far.
    taken: u64,
    over: Option<Over>,
}

impl Program {
    /// Takes one record; `checked` if the matcher has looked at it, which goes
    /// through all of its bytes. `false`: it has given up, now or before.
    fn take(&self, state: &mut State, data: &[u8], checked: bool) -> bool {
        if state.over.is_none() {
            let done = self.record(state, data, checked);
            match done.unwrap_or(Err(Over::Unusual)) {
                Ok(()) if state.groups.held <= self.memory => state.taken += 1,
                Ok(()) => state.over = Some(Over::Memory),
                Err(over) => state.over = Some(over),
            }
        }
        state.over.is_none()
    }

    fn record(&self, state: &mut State, data: &[u8], checked: bool) -> Usual<Result<(), Over>> {
        if !fields_of(data, &self.firsts, &mut state.seen.top, !checked) {
            return None;
        }
        let (unwind, key, totals) = match &self.work {
            Work::Words { by, op, value } => return self.words(state, data, by, *op, *value),
            Work::Stage {
                unwind,
                key,
                totals,
                ..
            } => (unwind, key, totals),
        };
        let Some((path, keep)) = unwind else {
            return self.one(state, data, None, key, totals);
        };
        let Path { first, rest } = &self.paths[*path];
        let mut list = None;
        if let Some(pos) = first.and_then(|i| state.seen.top[i]) {
            match resolve(data, pos, rest) {
                Found::At(pos) => list = Some(pos),
                Found::Missing => {}
                Found::Unknown => return None, // through a list: an error
            }
        }
        let (n, mut element) = match list {
            Some(pos) if data[pos] == T_LIST => count(data, pos + 1)?,
            // What is no list is unwound to itself.
            Some(pos) if data[pos] != T_NONE => (1, pos),
            _ => (0, 0),
        };
        if n == 0 && *keep {
            return self.one(state, data, list, key, totals);
        }
        for _ in 0..n {
            if let Err(over) = self.one(state, data, Some(element), key, totals)? {
                return Some(Err(over));
            }
            element = skip(data, element)?;
        }
        Some(Ok(()))
    }

    /// `$group` takes one record, or one of those that `$unwind` made of it.
    fn one(
        &self,
        state: &mut State,
        data: &[u8],
        element: Option<usize>,
        by: &Expr,
        totals: &[(Op, Expr)],
    ) -> Usual<Result<(), Over>> {
        let State {
            seen, key, groups, ..
        } = state;
        seen.found.clear();
        seen.found.resize(self.paths.len(), None);
        seen.made.clear();
        let mut look = Look {
            program: self,
            data,
            element,
            seen,
        };
        key.clear();
        if !look.key_of(by, key)? {
            key.push(K_NULL);
        }
        let group = match groups.places.get(key.as_slice()) {
            Some(&group) => group,
            None if groups.ends.len() >= self.most_groups => return Some(Err(Over::Groups)),
            None => {
                if !look.store(by, &mut groups.names)? {
                    groups.names.push(T_NONE);
                }
                groups
                    .cells
                    .extend(totals.iter().map(|&(op, _)| Cell::new(op)));
                groups.add(key, 2 * key.len() + 9 * totals.len())
            }
        };
        let cells = &mut groups.cells[group * totals.len()..];
        for (cell, (op, expr)) in cells.iter_mut().zip(totals) {
            let value = look.eval(expr)?;
            cell.add(&look, *op, value, false, &mut groups.held)?;
        }
        Some(Ok(()))
    }

    /// Where the values at one of `paths` are in the record.
    fn values(&self, seen: &Seen, data: &[u8], path: usize, out: &mut Vec<usize>) -> Usual {
        let Path { first, rest } = &self.paths[path];
        match first.and_then(|i| seen.top[i]) {
            Some(pos) => each(data, pos, rest, out),
            None => Some(()),
        }
    }

    /// One of the words takes one record.
    fn words(
        &self,
        state: &mut State,
        data: &[u8],
        by: &[usize],
        op: Op,
        value: Option<usize>,
    ) -> Usual<Result<(), Over>> {
        let State {
            seen,
            values,
            key,
            name,
            groups,
            ..
        } = state;
        values.taken.clear();
        if let Some(path) = value {
            self.values(seen, data, path, &mut values.taken)?;
        }
        values.keys.clear();
        values.names.clear();
        values.parts.clear();
        values.ends.clear();
        for &path in by {
            values.at.clear();
            self.values(seen, data, path, &mut values.at)?;
            values.add_parts(data)?;
        }
        values.turn.clear();
        values.turn.resize(by.len(), 0);
        let look = Look {
            program: self,
            data,
            element: None,
            seen,
        };
        loop {
            key.clear();
            name.clear();
            for (path, &turn) in values.turn.iter().enumerate() {
                let (its_key, its_name) = &values.parts[values.start(path) + turn];
                key.extend_from_slice(&values.keys[its_key.clone()]);
                name.extend_from_slice(&values.names[its_name.clone()]);
            }
            let group = match groups.places.get(key.as_slice()) {
                Some(&group) => group,
                None if groups.ends.len() >= self.most_groups => return Some(Err(Over::Groups)),
                None => {
                    groups.names.extend_from_slice(name);
                    groups.cells.push(Cell::new(op));
                    groups.add(key, if by.is_empty() { 0 } else { 2 * name.len() + 9 })
                }
            };
            let cell = &mut groups.cells[group];
            if value.is_none() {
                cell.add(&look, op, Value::Null, true, &mut groups.held)?;
            }
            for &pos in &values.taken {
                let value = Value::stored(data, Place::Record, pos)?;
                cell.add(&look, op, value, true, &mut groups.held)?;
            }
            if !values.next() {
                return Some(Ok(()));
            }
        }
    }
}

impl Values {
    /// Where the parts of a path begin.
    fn start(&self, path: usize) -> usize {
        path.checked_sub(1).map_or(0, |last| self.ends[last])
    }

    /// The groups that the values `at` belong to by one path, each once.
    fn add_parts(&mut self, data: &[u8]) -> Usual {
        let first = self.parts.len();
        if self.at.is_empty() {
            let (key, name) = (self.keys.len(), self.names.len());
            self.keys.push(K_NULL);
            self.names.push(T_NONE);
            self.parts.push((key..key + 1, name..name + 1));
        }
        for &pos in &self.at {
            let (key, name) = (self.keys.len(), self.names.len());
            match *data.get(pos)? {
                T_LIST | T_DICT => return None, // an error
                // To a dict, True is 1.
                tag @ (T_FALSE | T_TRUE) => int_key(&mut self.keys, i128::from(tag == T_TRUE)),
                _ => key_of(data, pos, &mut self.keys, 0)?,
            }
            if self.keys[key..] == [K_NAN] {
                self.names.push(T_FLOAT);
                self.names.extend_from_slice(&f64::NAN.to_le_bytes());
            } else {
                self.names.extend_from_slice(&data[pos..skip(data, pos)?]);
            }
            self.parts
                .push((key..self.keys.len(), name..self.names.len()));
        }
        if self.at.len() > 1 {
            let mut known = HashSet::new();
            let keys = &self.keys;
            let mut last = first;
            for i in first..self.parts.len() {
                if known.insert(&keys[self.parts[i].0.clone()]) {
                    self.parts.swap(last, i);
                    last += 1;
                }
            }
            self.parts.truncate(last);
        }
        self.ends.push(self.parts.len());
        Some(())
    }

    /// Goes on to the next combination of parts. `false`: there is none.
    fn next(&mut self) -> bool {
        for path in 0..self.turn.len() {
            self.turn[path] += 1;
            if self.turn[path] < self.ends[path] - self.start(path) {
                return true;
            }
            self.turn[path] = 0;
        }
        false
    }
}

// --- from Python, and back ----------------------------------------------------------------

/// Makes a program from what Python says about it.
#[derive(Default)]
struct Maker {
    paths: Vec<Path>,
    firsts: Vec<Vec<u8>>,
    texts: Vec<u8>,
}

/// What it has kept was checked, and every sum can be computed, so this is for
/// what cannot happen.
fn unreadable() -> PyErr {
    PyRuntimeError::new_err("a grouper cannot read what it has kept")
}

/// `math.nan`, the name of a group. It is not equal to itself: who looks for this
/// group in a dict finds it only by this very object.
fn math_nan(py: Python<'_>) -> Usual<Bound<'_, PyAny>> {
    py.import(intern!(py, "math"))
        .ok()?
        .getattr(intern!(py, "nan"))
        .ok()
}

fn unknown(what: &str) -> PyErr {
    PyValueError::new_err(format!("a grouper does not know {what:?}"))
}

impl Maker {
    /// A path from the names in the tuple `parts`: in the record, or in the
    /// `element` that `$unwind` is at.
    fn path(&mut self, parts: &Bound<'_, PyAny>, element: bool) -> PyResult<usize> {
        let parts: Vec<String> = parts.extract()?;
        let mut rest: Vec<_> = parts.into_iter().map(String::into_bytes).collect();
        let first = if element {
            None
        } else if rest.is_empty() {
            return Err(PyValueError::new_err("a path needs a name"));
        } else {
            let name = rest.remove(0);
            let known = self.firsts.iter().position(|first| *first == name);
            Some(known.unwrap_or_else(|| {
                self.firsts.push(name);
                self.firsts.len() - 1
            }))
        };
        let path = Path { first, rest };
        if let Some(known) = self.paths.iter().position(|known| *known == path) {
            return Ok(known);
        }
        self.paths.push(path);
        Ok(self.paths.len() - 1)
    }

    fn constant(&mut self, value: &Bound<'_, PyAny>) -> PyResult<Value> {
        Ok(if value.is_none() {
            Value::Null
        } else if value.is_exact_instance_of::<PyBool>() {
            Value::Bool(value.extract()?)
        } else if value.is_exact_instance_of::<PyInt>() {
            Value::Number(Number::Int(i128::from(value.extract::<i64>()?)))
        } else if value.is_exact_instance_of::<PyFloat>() {
            Value::Number(Number::Float(value.extract()?))
        } else {
            let text = value.cast_exact::<PyString>()?.to_str()?;
            let size = u32::try_from(text.len())?;
            let pos = self.texts.len();
            self.texts.push(T_STR);
            self.texts.extend_from_slice(&size.to_le_bytes());
            self.texts.extend_from_slice(text.as_bytes());
            Value::At(Place::Texts, pos)
        })
    }

    fn exprs<const N: usize>(&mut self, items: &Bound<'_, PyAny>) -> PyResult<Box<[Expr; N]>> {
        let items: Box<[Expr]> = self.all(items)?.into();
        items
            .try_into()
            .map_err(|_| PyValueError::new_err("the wrong number of arguments"))
    }

    fn all(&mut self, items: &Bound<'_, PyAny>) -> PyResult<Vec<Expr>> {
        let items = items.cast::<PyList>()?;
        items.iter().map(|item| self.expr(&item)).collect()
    }

    fn one(&mut self, items: &Bound<'_, PyAny>) -> PyResult<Box<Expr>> {
        let [item] = *self.exprs(items)?;
        Ok(Box::new(item))
    }

    /// An expression from a pair: see `expr.described`.
    fn expr(&mut self, spec: &Bound<'_, PyAny>) -> PyResult<Expr> {
        let (kind, arg): (String, Bound<'_, PyAny>) = spec.extract()?;
        let arg = &arg;
        Ok(match kind.as_str() {
            "constant" => Expr::Constant(self.constant(arg)?),
            "root" => Expr::Root,
            "field" => Expr::Field(self.path(arg, false)?),
            "element" => Expr::Field(self.path(arg, true)?),
            "dict" => {
                let mut fields = Vec::new();
                for field in arg.cast::<PyList>()?.iter() {
                    let (name, item): (String, Bound<'_, PyAny>) = field.extract()?;
                    fields.push((name.into_bytes(), self.expr(&item)?));
                }
                Expr::Dict(fields)
            }
            "list" => Expr::List(self.all(arg)?),
            "$add" => Expr::Fold(Math::Add, self.all(arg)?),
            "$multiply" => Expr::Fold(Math::Multiply, self.all(arg)?),
            "$subtract" => Expr::Math(Math::Subtract, self.exprs(arg)?),
            "$divide" => Expr::Math(Math::Divide, self.exprs(arg)?),
            "$mod" => Expr::Math(Math::Mod, self.exprs(arg)?),
            "$abs" => Expr::Abs(self.one(arg)?),
            "$eq" => Expr::Compare(Test::Eq, self.exprs(arg)?),
            "$ne" => Expr::Compare(Test::Ne, self.exprs(arg)?),
            "$gt" => Expr::Compare(Test::Gt, self.exprs(arg)?),
            "$gte" => Expr::Compare(Test::Gte, self.exprs(arg)?),
            "$lt" => Expr::Compare(Test::Lt, self.exprs(arg)?),
            "$lte" => Expr::Compare(Test::Lte, self.exprs(arg)?),
            "$and" => Expr::All(self.all(arg)?),
            "$or" => Expr::Any(self.all(arg)?),
            "$not" => Expr::Not(self.one(arg)?),
            "$cond" => Expr::Cond(self.exprs(arg)?),
            "$ifNull" => Expr::IfNull(self.exprs(arg)?),
            "$size" => Expr::Size(self.one(arg)?),
            _ => return Err(unknown(&kind)),
        })
    }

    fn op(name: &str) -> PyResult<Op> {
        Ok(match name {
            "count" => Op::Count,
            "sum" => Op::Sum,
            "average" => Op::Average,
            "min" => Op::Min,
            "max" => Op::Max,
            "first" => Op::First,
            "last" => Op::Last,
            "list" => Op::List,
            "distinct" => Op::Distinct,
            _ => return Err(unknown(name)),
        })
    }
}

/// `most` groups are the most, and all of them can hold `memory` bytes. `digits`
/// is the precision of Python's decimal context, or 0 if it does more than round
/// to that.
#[pyclass(frozen, name = "Grouper", module = "senorita._core")]
pub struct Grouper {
    program: Program,
    /// Who works with it takes it out, so that nobody waits for the lock.
    state: Mutex<Option<Box<State>>>,
}

/// The state of a grouper, for one call.
pub(crate) struct Taking<'a> {
    grouper: &'a Grouper,
    state: Option<Box<State>>,
}

impl Taking<'_> {
    /// Gives it a record that matches. `false`: it has given up.
    pub(crate) fn take(&mut self, data: &[u8], checked: bool) -> bool {
        match &mut self.state {
            Some(state) => self.grouper.program.take(state, data, checked),
            None => false,
        }
    }
}

impl Drop for Taking<'_> {
    fn drop(&mut self) {
        let state = self.state.take();
        *self
            .grouper
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = state;
    }
}

impl Grouper {
    pub(crate) fn taking(&self) -> PyResult<Taking<'_>> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let state = state.take();
        if state.is_none() {
            return Err(PyRuntimeError::new_err("the grouper is in use"));
        }
        Ok(Taking {
            grouper: self,
            state,
        })
    }

    fn with<T>(&self, work: impl FnOnce(&mut State) -> T) -> PyResult<T> {
        let mut taking = self.taking()?;
        let state = taking.state.as_mut();
        Ok(work(state.ok_or_else(|| {
            PyRuntimeError::new_err("the grouper is in use")
        })?))
    }
}

#[pymethods]
impl Grouper {
    /// For `$group`: `Grouper.stage(unwind, key, totals, ...)`, with an expression
    /// `key` and totals `(name, op, expression)`. `unwind` is the path of the list
    /// that an `$unwind` before it takes apart and whether that keeps records
    /// without elements, or `None`.
    #[staticmethod]
    #[pyo3(signature = (unwind, key, totals, *, most, memory, digits))]
    fn stage(
        py: Python<'_>,
        unwind: Option<(Bound<'_, PyAny>, bool)>,
        key: &Bound<'_, PyAny>,
        totals: &Bound<'_, PyList>,
        most: usize,
        memory: usize,
        digits: u32,
    ) -> PyResult<Self> {
        let mut maker = Maker::default();
        let unwind = match unwind {
            Some((parts, keep)) => Some((maker.path(&parts, false)?, keep)),
            None => None,
        };
        let key = maker.expr(key)?;
        let mut names = vec![intern!(py, "_id").clone().unbind()];
        let mut ops = Vec::new();
        for total in totals.iter() {
            let (name, op, expr): (Bound<'_, PyString>, String, Bound<'_, PyAny>) =
                total.extract()?;
            names.push(name.unbind());
            ops.push((Maker::op(&op)?, maker.expr(&expr)?));
        }
        let work = Work::Stage {
            unwind,
            key,
            totals: ops,
            names,
        };
        Ok(Self::made(maker, work, most, memory, digits))
    }

    /// For the words of `selection.py`: `op` of the values at the path `value`
    /// (`None`: only the records count), for each group by the values at the
    /// paths `by`.
    #[staticmethod]
    #[pyo3(signature = (by, op, value, *, most, memory, digits))]
    fn words(
        by: Vec<Bound<'_, PyAny>>,
        op: &str,
        value: Option<Bound<'_, PyAny>>,
        most: usize,
        memory: usize,
        digits: u32,
    ) -> PyResult<Self> {
        let mut maker = Maker::default();
        let mut path = |parts: &Bound<'_, PyAny>| maker.path(parts, false);
        let by = by.iter().map(&mut path).collect::<PyResult<_>>()?;
        let value = value.as_ref().map(path).transpose()?;
        let op = Maker::op(op)?;
        let work = Work::Words { by, op, value };
        Ok(Self::made(maker, work, most, memory, digits))
    }

    /// Gives it the next records. `False`: it has given up (see `over`), and none
    /// of its results count.
    fn take(&self, records: &Bound<'_, PyList>) -> PyResult<bool> {
        let mut taking = self.taking()?;
        for record in records.iter() {
            if !taking.take(record.cast::<PyBytes>()?.as_bytes(), false) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// It has all records. `False`: it has given up, now or before. (With decimals
    /// and floats in one sum, Python has to add them up.)
    fn finish(&self) -> PyResult<bool> {
        let most = self.program.most_digits;
        self.with(|state| {
            let knows = |cell: &Cell| match cell {
                Cell::Total(total) => total.sum(most).is_some(),
                _ => true,
            };
            if state.over.is_none() && !state.groups.cells.iter().all(knows) {
                state.over = Some(Over::Unusual);
            }
            state.over.is_none()
        })
    }

    /// How many records it has.
    #[getter]
    fn taken(&self) -> PyResult<u64> {
        self.with(|state| state.taken)
    }

    /// Why it has given up: "unusual" (there is something that only Python
    /// knows), "groups" (there are too many) or "memory" (they hold too much).
    #[getter]
    fn over(&self) -> PyResult<Option<&'static str>> {
        self.with(|state| {
            Some(match state.over? {
                Over::Unusual => "unusual",
                Over::Groups => "groups",
                Over::Memory => "memory",
            })
        })
    }

    /// For `$group`, once it has finished: the records that come out, up to `most`
    /// of them from the one with the number `start` on.
    fn rows<'py>(
        &self,
        py: Python<'py>,
        start: usize,
        most: usize,
    ) -> PyResult<Bound<'py, PyList>> {
        let Work::Stage { totals, names, .. } = &self.program.work else {
            return Err(PyValueError::new_err("it is not for $group"));
        };
        self.with(|state| {
            let groups = &state.groups;
            let end = groups.ends.len().min(start.saturating_add(most));
            let rows = PyList::empty(py);
            for group in start..end {
                let row = PyDict::new(py);
                let mut names = names.iter().map(|name| name.bind(py));
                let key = value_at(py, groups.name(group), 0)?;
                row.set_item(names.next()?, key).ok()?;
                let cells = &groups.cells[group * totals.len()..];
                for ((name, (op, _)), cell) in names.zip(totals).zip(cells) {
                    let value = cell.result(py, *op, self.program.most_digits, false)?;
                    row.set_item(name, value).ok()?;
                }
                rows.append(row).ok()?;
            }
            Some(rows)
        })?
        .ok_or_else(unreadable)
    }

    /// For the words, once it has finished: what each group comes to, in the order
    /// of the groups. Its key is what the group is named by: a tuple, except for
    /// one path.
    fn answers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let Work::Words { by, op, .. } = &self.program.work else {
            return Err(PyValueError::new_err("it is not for the words"));
        };
        self.with(|state| {
            let groups = &state.groups;
            let answers = PyDict::new(py);
            for (i, group) in py.detach(|| groups.in_order())?.into_iter().enumerate() {
                if i % 4096 == 4095 {
                    py.detach(|| ()); // another thread's turn, if one waits for the GIL
                }
                let name = groups.name(group);
                let mut parts = Vec::with_capacity(by.len());
                let mut pos = 0;
                while pos < name.len() {
                    let part = value_at(py, name, pos)?;
                    let nan = part
                        .cast_exact()
                        .is_ok_and(|x: &Bound<'_, PyFloat>| x.value().is_nan());
                    parts.push(if nan { math_nan(py)? } else { part });
                    pos = skip(name, pos)?;
                }
                let key = match parts.pop() {
                    Some(part) if parts.is_empty() => part,
                    last => {
                        parts.extend(last);
                        PyTuple::new(py, parts).ok()?.into_any()
                    }
                };
                let answer = groups.cells[group].result(py, *op, self.program.most_digits, true)?;
                answers.set_item(key, answer).ok()?;
            }
            Some(answers)
        })?
        .ok_or_else(unreadable)
    }
}

impl Grouper {
    fn made(maker: Maker, work: Work, most: usize, memory: usize, digits: u32) -> Self {
        Self {
            program: Program {
                work,
                paths: maker.paths,
                firsts: maker.firsts,
                texts: maker.texts,
                most_digits: match digits {
                    0 => 0,
                    _ => 10u128.pow(digits.min(37)),
                },
                most_groups: most,
                memory,
            },
            state: Mutex::new(Some(Box::default())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MOST: u128 = 10u128.pow(28);

    fn of(text: &str) -> Decimal {
        Decimal::of(text.as_bytes()).expect("a usual decimal")
    }

    #[test]
    fn decimals_are_read_as_python_writes_them() {
        for (text, digits, exponent) in [
            ("0", 0, 0),
            ("1.50", 150, -2),
            ("-7.25", -725, -2),
            ("1E+5", 1, 5),
            ("1.5E-10", 15, -11),
            ("0E-7", 0, -7),
        ] {
            assert_eq!(of(text), Decimal { digits, exponent }, "{text}");
        }
        for text in [
            "NaN",
            "sNaN",
            "Infinity",
            "-Infinity",
            "-0",
            "-0.00",
            "1E+501",
            "1E-501",
            "",
            ".",
            "1234567890123456789012345678901234567890",
        ] {
            assert_eq!(Decimal::of(text.as_bytes()), None, "{text}");
        }
    }

    #[test]
    fn decimals_are_computed_exactly_or_not_at_all() {
        let add = |a, b| of(a).compute(Math::Add, of(b), MOST);
        assert_eq!(add("1.5", "2.25"), Some(of("3.75")));
        assert_eq!(add("1E+5", "1"), Some(of("100001")));
        assert_eq!(add("5.00", "-5"), Some(of("0.00")));
        // Python keeps 28 digits.
        assert_eq!(add("9999999999999999999999999999", "1"), None);
        assert_eq!(
            add("9999999999999999999999999998", "1"),
            Some(of("9999999999999999999999999999"))
        );
        assert_eq!(add("1", "1E-28"), None);
        assert_eq!(add("1E+300", "1"), None);
        let times = |a, b| of(a).compute(Math::Multiply, of(b), MOST);
        assert_eq!(times("1.5", "-2.0"), Some(of("-3.00")));
        assert_eq!(times("0.0", "5"), Some(of("0.0")));
        assert_eq!(times("0.0", "-5"), None); // -0.0
        assert_eq!(times("1E+300", "1E+300"), None);
        assert_eq!(of("1").compute(Math::Divide, of("3"), MOST), None);
    }

    #[test]
    fn a_total_adds_up_as_python_does() {
        let mut total = Total::default();
        for _ in 0..10 {
            total.add(Number::Float(0.1), MOST).expect("usual");
        }
        assert_eq!(total.sum(MOST), Some(Number::Float(1.0)));
        total.add(Number::Int(2), MOST).expect("usual");
        assert_eq!(total.sum(MOST), Some(Number::Float(3.0)));
        total.add(Number::Decimal(of("1.5")), MOST).expect("usual");
        assert_eq!(total.sum(MOST), None);
        let mut total = Total::default();
        for n in [i128::from(i64::MAX), i128::from(i64::MAX), 1] {
            total.add(Number::Int(n), MOST).expect("usual");
        }
        assert_eq!(total.sum(MOST), Some(Number::Int((1 << 64) - 1)));
        total
            .add(Number::Decimal(of("0.50")), 1)
            .expect("the first one");
        assert_eq!(
            total.sum(MOST),
            Some(Number::Decimal(of("18446744073709551615.50")))
        );
    }

    #[test]
    fn whole_numbers_divide_as_in_python() {
        assert_eq!(quotient(1, 3), Some(1.0 / 3.0));
        assert_eq!(quotient(0, -5).map(f64::to_bits), Some((-0.0f64).to_bits()));
        assert_eq!(quotient(1, 0), None);
        assert_eq!(quotient(1 << 53, 3), Some(9_007_199_254_740_992.0 / 3.0));
        assert_eq!(quotient((1 << 53) + 1, 3), None);
        let rest = |a, b| Number::Int(a).compute(Math::Mod, Number::Int(b), MOST);
        assert_eq!(rest(-7, 3), Some(Number::Int(-1)));
        assert_eq!(rest(7, -3), Some(Number::Int(1)));
        assert_eq!(rest(7, 0), None);
    }
}
