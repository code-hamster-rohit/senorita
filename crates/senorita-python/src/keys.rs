//! Order-preserving keys: `encode_key` of `python/senorita/_keys.py` in Rust
//! (M6 design, step 1), byte for byte.
//!
//! It does only what is usual. For anything else it returns `None`, and the
//! Python code does the work: it raises the errors, with their messages, and
//! handles what is rare (subclasses, other mappings, naive datetimes and those
//! with a time zone that is not of the standard library, integers beyond 128
//! bits).

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDate, PyDateTime, PyFloat, PyInt, PyString, PyTuple};

use crate::codec::{micros_of, ordinal_of};
use crate::objects::{Items, as_dict, as_list, decimal_text, uuid_bytes};

pub(crate) const K_NULL: u8 = 0x05;
pub(crate) const K_NAN: u8 = 0x0F;
pub(crate) const K_NEG_INF: u8 = 0x10;
pub(crate) const K_NEG: u8 = 0x11;
pub(crate) const K_ZERO: u8 = 0x12;
pub(crate) const K_POS: u8 = 0x13;
pub(crate) const K_POS_INF: u8 = 0x14;
pub(crate) const K_STR: u8 = 0x20;
pub(crate) const K_DICT: u8 = 0x30;
pub(crate) const K_LIST: u8 = 0x40;
pub(crate) const K_BYTES: u8 = 0x50;
pub(crate) const K_UUID: u8 = 0x51;
pub(crate) const K_BOOL: u8 = 0x60;
pub(crate) const K_DATETIME: u8 = 0x70;
pub(crate) const K_DATE: u8 = 0x71;
pub(crate) const END: u8 = 0x00;

/// Deeper values are left to Python, which keeps the stack of a thread safe.
const MAX_DEPTH: usize = 256;

/// `None`: leave this value to the Python code.
type Usual<T = ()> = Option<T>;

/// A natural number as little-endian 32-bit limbs, for the exact decimal
/// digits of a float.
struct Big(Vec<u32>);

impl Big {
    /// Multiply it by `base` to the power of `n`.
    fn mul_power(&mut self, base: u32, n: u32) {
        let step = u32::MAX.ilog(base); // so many at a time
        for _ in 0..n / step {
            self.mul_small(base.pow(step));
        }
        self.mul_small(base.pow(n % step));
    }

    fn mul_small(&mut self, factor: u32) {
        let mut carry = 0u64;
        for limb in &mut self.0 {
            let v = u64::from(*limb) * u64::from(factor) + carry;
            *limb = v as u32;
            carry = v >> 32;
        }
        if carry > 0 {
            self.0.push(carry as u32);
        }
    }

    fn div_small(&mut self, divisor: u32) -> u32 {
        let mut rest = 0u64;
        for limb in self.0.iter_mut().rev() {
            let v = (rest << 32) | u64::from(*limb);
            *limb = (v / u64::from(divisor)) as u32;
            rest = v % u64::from(divisor);
        }
        while self.0.last() == Some(&0) {
            self.0.pop();
        }
        rest as u32
    }

    /// Its decimal digits, most significant first, without leading zeros.
    fn digits(mut self) -> Vec<u8> {
        let mut chunks = Vec::new();
        while !self.0.is_empty() {
            chunks.push(self.div_small(1_000_000_000));
        }
        let mut out = vec![0; 9 * chunks.len()];
        let (places, _) = out.as_chunks_mut::<9>();
        for (place, chunk) in places.iter_mut().zip(chunks.into_iter().rev()) {
            fill(place, u64::from(chunk));
        }
        let zeros = out.iter().take_while(|&&digit| digit == 0).count();
        out.split_off(zeros)
    }
}

/// Fill `place` with the last decimal digits of `n`.
fn fill(place: &mut [u8], mut n: u64) {
    for digit in place.iter_mut().rev() {
        *digit = (n % 10) as u8;
        n /= 10;
    }
}

/// Write the decimal digits of `n`, which is 2^127 at most, to the start of
/// `place`, and return how many they are.
pub(crate) fn digits_of(n: u128, place: &mut [u8]) -> usize {
    const PART: u128 = 10u128.pow(19);
    let len = n.checked_ilog10().map_or(1, |log| log as usize + 1);
    // With 64 bits that goes much faster than with 128.
    if let Ok(n) = u64::try_from(n) {
        fill(&mut place[..len], n);
    } else {
        let (first, last) = place[..len].split_at_mut(len - 19);
        fill(first, (n / PART) as u64);
        fill(last, (n % PART) as u64);
    }
    len
}

/// The exact decimal digits of a finite, non-zero `x`, and the power of ten of
/// the last one: what `Decimal(x).as_tuple()` holds, without the sign.
pub(crate) fn float_digits(x: f64) -> (Vec<u8>, i64) {
    let bits = x.abs().to_bits();
    let biased = ((bits >> 52) & 0x7FF) as i32;
    let fraction = bits & ((1 << 52) - 1);
    // x = mantissa * 2^power
    let (mut mantissa, mut power) = if biased == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1 << 52), biased - 1075)
    };
    let zeros = mantissa.trailing_zeros();
    mantissa >>= zeros;
    power += zeros.cast_signed();
    let mut big = Big(vec![mantissa as u32, (mantissa >> 32) as u32]);
    // m / 2^k = m * 5^k / 10^k
    let base = if power >= 0 { 2 } else { 5 };
    big.mul_power(base, power.unsigned_abs());
    (big.digits(), i64::from(power.min(0)))
}

/// A number from its decimal digits and the power of ten of the last one.
pub(crate) fn number(out: &mut Vec<u8>, negative: bool, mut digits: &[u8], mut exponent: i64) {
    while let [0, rest @ ..] = digits {
        digits = rest;
    }
    while let [rest @ .., 0] = digits {
        digits = rest;
        exponent += 1;
    }
    if digits.is_empty() {
        out.push(K_ZERO); // 0, -0, 0.0 and Decimal("0E+5") are all equal
        return;
    }
    let adjusted = exponent + i64::try_from(digits.len()).expect("few digits") - 1;
    out.push(if negative { K_NEG } else { K_POS });
    let body = out.len();
    out.extend_from_slice(&((adjusted as u64) ^ (1 << 63)).to_be_bytes());
    out.extend(digits.iter().map(|d| d + 1));
    out.push(0);
    if negative {
        // A bigger magnitude sorts first.
        for byte in &mut out[body..] {
            *byte = !*byte;
        }
    }
}

/// The key of a float: NaN first, then the numbers with their exact value.
pub(crate) fn float_key(out: &mut Vec<u8>, x: f64) {
    if x.is_nan() {
        out.push(K_NAN);
    } else if x.is_infinite() {
        out.push(if x > 0.0 { K_POS_INF } else { K_NEG_INF });
    } else if x.fract() == 0.0 && x.abs() < 1e38 {
        int_key(out, x as i128);
    } else if x.abs() >= FRACTIONS && x.abs() < 1e38 {
        fraction_key(out, x);
    } else {
        let (digits, exponent) = float_digits(x);
        number(out, x < 0.0, &digits, exponent);
    }
}

/// `fraction_key` has the room for floats of this size and more.
const FRACTIONS: f64 = 1e-13;

/// The key of a float that has a fraction, and that is not tiny: several times
/// faster than with [`float_digits`].
fn fraction_key(out: &mut Vec<u8>, x: f64) {
    let bits = x.abs().to_bits();
    let mantissa = u128::from((bits & ((1 << 52) - 1)) | (1 << 52));
    // x = mantissa / 2^point, and from 1e-13 on, the point is 96 at most.
    let point = 1075 - ((bits >> 52) & 0x7FF);
    let below = (1 << point) - 1;
    let mut digits = [0; 16 + 99];
    let whole = digits_of(mantissa >> point, &mut digits);
    // Times 10^9, the next nine digits of the fraction are above the point. It
    // has nine binary digits less each time, so this ends.
    let mut fraction = mantissa & below;
    let mut len = whole;
    while fraction != 0 {
        fraction *= 1_000_000_000;
        fill(&mut digits[len..len + 9], (fraction >> point) as u64);
        fraction &= below;
        len += 9;
    }
    number(out, x < 0.0, &digits[..len], whole as i64 - len as i64);
}

/// The key of a `Decimal`, from its text as `str()` writes it. `None` for other
/// texts, also for those that `Decimal()` would take.
pub(crate) fn decimal_key(out: &mut Vec<u8>, text: &[u8]) -> Usual {
    let (negative, text) = match text {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, text),
    };
    if text == b"Infinity" {
        out.push(if negative { K_NEG_INF } else { K_POS_INF });
        return Some(());
    }
    if text.starts_with(b"NaN") || text.starts_with(b"sNaN") {
        out.push(K_NAN);
        return Some(());
    }
    let mut digits = Vec::with_capacity(32);
    let mut exponent = 0;
    let (mut any_digit, mut in_fraction) = (false, false);
    for (i, &byte) in text.iter().enumerate() {
        match byte {
            b'0'..=b'9' => {
                any_digit = true;
                exponent -= i64::from(in_fraction);
                digits.push(byte - b'0');
            }
            b'.' if !in_fraction => in_fraction = true,
            b'E' | b'e' => {
                let written = std::str::from_utf8(&text[i + 1..]).ok()?;
                let written: i64 = written.parse().ok()?;
                // The least that a Decimal can have is about -2 * 10**18.
                if written.unsigned_abs() >= 1 << 61 {
                    return None;
                }
                exponent += written;
                break;
            }
            _ => return None,
        }
    }
    if !any_digit {
        return None;
    }
    number(out, negative, &digits, exponent);
    Some(())
}

/// The key of an integer.
pub(crate) fn int_key(out: &mut Vec<u8>, n: i128) {
    let mut digits = [0; 39];
    let len = digits_of(n.unsigned_abs(), &mut digits);
    number(out, n < 0, &digits[..len], 0);
}

pub(crate) fn escaped(out: &mut Vec<u8>, data: &[u8]) {
    if data.contains(&0) {
        for &b in data {
            out.push(b);
            if b == 0 {
                out.push(0xFF);
            }
        }
    } else {
        out.extend_from_slice(data);
    }
    out.extend_from_slice(&[0x00, 0x01]);
}

fn key(out: &mut Vec<u8>, v: &Bound<'_, PyAny>, depth: usize) -> Usual {
    if depth > MAX_DEPTH {
        return None;
    }
    if v.is_none() {
        out.push(K_NULL);
    } else if v.is_exact_instance_of::<PyBool>() {
        out.push(K_BOOL);
        out.push(u8::from(v.extract::<bool>().ok()?));
    } else if v.is_exact_instance_of::<PyInt>() {
        int_key(out, v.extract::<i128>().ok()?);
    } else if v.is_exact_instance_of::<PyFloat>() {
        float_key(out, v.extract::<f64>().ok()?);
    } else if let Ok(text) = v.cast_exact::<PyString>() {
        out.push(K_STR);
        escaped(out, text.to_str().ok()?.as_bytes());
    } else if let Some(dict) = as_dict(v) {
        let mut items = Items::of(dict);
        let mut fields = Vec::with_capacity(items.count());
        while let Some((name, item)) = items.next()? {
            let name = name.cast_exact::<PyString>().ok()?.to_str().ok()?;
            fields.push((name.to_owned(), item));
        }
        // UTF-8 bytes sort like the code points that Python compares.
        fields.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        out.push(K_DICT);
        for (name, item) in fields {
            out.push(K_STR);
            escaped(out, name.as_bytes());
            key(out, &item, depth + 1)?;
        }
        out.push(END);
    } else if let Some(list) = as_list(v) {
        out.push(K_LIST);
        for item in list.iter() {
            key(out, &item, depth + 1)?;
        }
        out.push(END);
    } else if let Ok(tuple) = v.cast_exact::<PyTuple>() {
        out.push(K_LIST);
        for item in tuple.iter() {
            key(out, &item, depth + 1)?;
        }
        out.push(END);
    } else if let Ok(bytes) = v.cast_exact::<PyBytes>() {
        out.push(K_BYTES);
        escaped(out, bytes.as_bytes());
    } else if let Ok(at) = v.cast_exact::<PyDateTime>() {
        let micros = micros_of(at)?;
        out.push(K_DATETIME);
        out.extend_from_slice(&((micros as u64) ^ (1 << 63)).to_be_bytes());
    } else if let Ok(date) = v.cast_exact::<PyDate>() {
        let ordinal = u32::try_from(ordinal_of(date)?).ok()?;
        out.push(K_DATE);
        out.extend_from_slice(&ordinal.to_be_bytes());
    } else if let Some(bytes) = uuid_bytes(v) {
        out.push(K_UUID);
        out.extend_from_slice(&bytes);
    } else {
        decimal_key(out, decimal_text(v)?.to_str().ok()?.as_bytes())?;
    }
    Some(())
}

/// The key of a value that identifies a record. `None` also for those that must not:
/// `None`, a bool, a list, a dict, or NaN.
pub(crate) fn id_key(out: &mut Vec<u8>, v: &Bound<'_, PyAny>) -> Usual {
    key(out, v, 0)?;
    (!matches!(out.first()?, &(K_NULL | K_BOOL | K_LIST | K_DICT | K_NAN))).then_some(())
}

/// The key of one value, or `None` to leave it to the Python code.
#[pyfunction]
pub fn encode_key<'py>(py: Python<'py>, value: &Bound<'py, PyAny>) -> Option<Bound<'py, PyBytes>> {
    let mut out = Vec::with_capacity(64);
    key(&mut out, value, 0)?;
    Some(PyBytes::new(py, &out))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digits(text: &str) -> Vec<u8> {
        text.bytes().map(|b| b - b'0').collect()
    }

    #[test]
    fn floats_have_their_exact_digits() {
        assert_eq!(float_digits(0.5), (digits("5"), -1));
        assert_eq!(float_digits(3.0), (digits("3"), 0));
        assert_eq!(float_digits(1024.0), (digits("1024"), 0));
        // Decimal(0.1) = 0.1000000000000000055511151231257827021181583404541015625
        let exact = digits("1000000000000000055511151231257827021181583404541015625");
        assert_eq!(float_digits(0.1), (exact, -55));
        let (smallest, exponent) = float_digits(5e-324);
        assert_eq!((smallest.len(), exponent), (751, -1074));
        // Python: int(sys.float_info.max)
        let largest = format!("{:.0}", f64::MAX);
        assert_eq!(float_digits(f64::MAX), (digits(&largest), 0));
    }

    /// The short way gives the keys that the long one gives.
    #[test]
    fn usual_floats_have_the_keys_of_their_digits() {
        let same = |x: f64| {
            let (mut quick, mut exact) = (Vec::new(), Vec::new());
            float_key(&mut quick, x);
            let (digits, exponent) = float_digits(x);
            number(&mut exact, x < 0.0, &digits, exponent);
            assert_eq!(quick, exact, "{x:e}");
        };
        for power in -60..130 {
            let edge = 2f64.powi(power);
            for x in [edge, edge.next_up(), edge.next_down(), edge * 1.5] {
                same(x);
                same(-x);
            }
        }
        for x in [0.1, 0.05, 19.99, 123_456.789, 1e15 + 0.5, FRACTIONS, 1e38] {
            for x in [x, x.next_up(), x.next_down()] {
                same(x);
            }
        }
        let mut random = 1u64;
        for _ in 0..20_000 {
            random = random.wrapping_mul(6_364_136_223_846_793_005) + 1;
            let power = (random >> 20) % 200 + 1023 - 70;
            same(f64::from_bits(
                random >> 63 << 63 | power << 52 | random >> 12,
            ));
        }
    }

    #[test]
    fn integers_of_any_size_have_the_keys_of_their_digits() {
        let around = |n: i128| [n - 1, n, n + 1];
        let twos = (0..=126).flat_map(|power| around(1 << power));
        let tens = (0..=38).flat_map(|power| around(10i128.pow(power)));
        for n in twos.chain(tens).chain([i128::MAX, i128::MIN]) {
            for n in [n, n.wrapping_neg()] {
                let (mut key, mut exact) = (Vec::new(), Vec::new());
                int_key(&mut key, n);
                number(&mut exact, n < 0, &digits(&n.unsigned_abs().to_string()), 0);
                assert_eq!(key, exact, "{n}");
            }
        }
    }

    #[test]
    fn decimals_have_the_keys_of_their_values() {
        let decimal = |text: &str| {
            let mut out = Vec::new();
            decimal_key(&mut out, text.as_bytes()).map(|()| out)
        };
        let int = |n| {
            let mut out = Vec::new();
            int_key(&mut out, n);
            Some(out)
        };
        let float = |x| {
            let mut out = Vec::new();
            float_key(&mut out, x);
            Some(out)
        };
        for text in [
            "12", "12.0", "012", "+12", "1.2E+1", "120E-1", "0.12E2", "1200e-2",
        ] {
            assert_eq!(decimal(text), int(12), "{text}");
        }
        for text in ["0", "-0", "0.000", "0E+7", "-0E-9"] {
            assert_eq!(decimal(text), int(0), "{text}");
        }
        assert_eq!(decimal("-0.375"), float(-0.375));
        assert_eq!(decimal("-1E+3"), int(-1000));
        assert_eq!(decimal("Infinity"), float(f64::INFINITY));
        assert_eq!(decimal("-Infinity"), float(f64::NEG_INFINITY));
        for text in ["NaN", "-NaN", "sNaN", "NaN123"] {
            assert_eq!(decimal(text), float(f64::NAN), "{text}");
        }
        assert!(decimal("9E+999999999999999999") > decimal("9E+999999999999999998"));
        for text in [
            "", ".", "1.2.3", "1_000", " 1", "E5", ".E5", "1E", "1E5E5", "x",
        ] {
            assert_eq!(decimal(text), None, "{text}");
        }
    }
}
