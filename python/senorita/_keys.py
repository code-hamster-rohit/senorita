"""Order-preserving ("memcomparable") key encoding (plan section 8.2).

``encode_key(a) < encode_key(b)`` (plain byte comparison) exactly when ``a`` sorts
before ``b`` in Senorita's value order, and the encodings are equal exactly when
the values are equal. The same order is used for ``_id`` keys, index keys,
comparisons in queries and ``sort()``.

Cross-type order (MongoDB-compatible)::

    null < numbers < strings < dicts < lists < bytes < UUID < bool < datetime < date

* All numbers (``int``, ``float``, ``Decimal``, big ints) share one encoding, so
  ``1 == 1.0 == Decimal("1")`` and ``2**53 + 1 > 2.0**53``. NaN sorts below every
  other number.
* Dicts compare with their keys sorted, so ``{"a": 1, "b": 2} == {"b": 2, "a": 1}``.
* Every encoding is prefix-free (no encoding is a proper prefix of another), so
  concatenations order like tuples and inverting all bytes reverses the order.
"""

from __future__ import annotations

import datetime as _dt
import math
import uuid
from collections.abc import Mapping
from decimal import Decimal
from operator import itemgetter
from typing import Any

from . import _core
from ._codec import NaivePolicy, to_utc_micros, to_utf8
from .errors import ResourceLimitExceeded, ValidationError

__all__ = ["encode_key", "invert", "tuple_key", "type_class"]

K_NULL = 0x05
K_NAN = 0x0F
K_NEG_INF = 0x10
K_NEG = 0x11
K_ZERO = 0x12
K_POS = 0x13
K_POS_INF = 0x14
K_STR = 0x20
K_DICT = 0x30
K_LIST = 0x40
K_BYTES = 0x50
K_UUID = 0x51
K_BOOL = 0x60
K_DATETIME = 0x70
K_DATE = 0x71
_END = 0x00

_NUMBER_TAGS = range(K_NAN, K_POS_INF + 1)
_BIAS64 = 2**63
_MAX_DEPTH = 500
_INVERT_TABLE = bytes(range(255, -1, -1))


def encode_key(value: Any, naive: NaivePolicy = "reject") -> bytes:
    """Encode one value into an order-preserving byte string."""
    # The usual values go through Rust (M6). It leaves everything else, errors
    # and naive datetimes included, to the Python code.
    key: bytes | None = _core.encode_key(value)
    return key if key is not None else python_encode_key(value, naive)


def python_encode_key(value: Any, naive: NaivePolicy = "reject") -> bytes:
    """:func:`encode_key` in Python: the reference for the Rust code."""
    out = bytearray()
    _key(value, out, naive, 0)
    return bytes(out)


def tuple_key(*parts: Any) -> bytes:
    """Concatenated encodings: orders exactly like the tuple ``parts``."""
    out = bytearray()
    for part in parts:
        key = _core.encode_key(part)  # as in encode_key; naive datetimes count as UTC here
        if key is None:
            _key(part, out, "utc", 0)
        else:
            out += key
    return bytes(out)


def invert(key: bytes) -> bytes:
    """Reverse the order of prefix-free keys (used for descending sorts)."""
    return key.translate(_INVERT_TABLE)


def type_class(key: bytes) -> int:
    """Comparison bracket of an encoded value: all numbers share one class."""
    tag = key[0]
    return K_POS if tag in _NUMBER_TAGS else tag


def _escaped(data: bytes, out: bytearray) -> None:
    out += data.replace(b"\x00", b"\x00\xff")
    out += b"\x00\x01"


def _key(v: Any, out: bytearray, naive: NaivePolicy, depth: int) -> None:
    if depth > _MAX_DEPTH:
        raise ResourceLimitExceeded("value nesting too deep to encode as a key")
    if v is None:
        out.append(K_NULL)
    elif isinstance(v, bool):
        out.append(K_BOOL)
        out.append(1 if v else 0)
    elif isinstance(v, (int, float, Decimal)):
        _number(v, out)
    elif isinstance(v, str):
        out.append(K_STR)
        _escaped(to_utf8(v), out)
    elif isinstance(v, Mapping):
        out.append(K_DICT)
        try:
            # Both at once: another thread may change the dict meanwhile.
            fields = sorted(v.items(), key=itemgetter(0))
        except TypeError:
            raise ValidationError("dict keys must be str") from None
        for name, value in fields:
            if not isinstance(name, str):
                raise ValidationError(f"dict keys must be str, got {type(name).__name__}")
            out.append(K_STR)
            _escaped(to_utf8(name), out)
            _key(value, out, naive, depth + 1)
        out.append(_END)
    elif isinstance(v, (list, tuple)):
        out.append(K_LIST)
        for item in v:
            _key(item, out, naive, depth + 1)
        out.append(_END)
    elif isinstance(v, (bytes, bytearray, memoryview)):
        out.append(K_BYTES)
        _escaped(bytes(v), out)
    elif isinstance(v, uuid.UUID):
        out.append(K_UUID)
        out += v.bytes
    elif isinstance(v, _dt.datetime):
        out.append(K_DATETIME)
        out += (to_utc_micros(v, naive) + _BIAS64).to_bytes(8, "big")
    elif isinstance(v, _dt.date):
        out.append(K_DATE)
        out += v.toordinal().to_bytes(4, "big")
    else:
        raise ValidationError(f"unsupported type {type(v).__name__} in a key or comparison")


def _number(v: int | float | Decimal, out: bytearray) -> None:
    if isinstance(v, float):
        if math.isnan(v):
            out.append(K_NAN)
            return
        if math.isinf(v):
            out.append(K_POS_INF if v > 0 else K_NEG_INF)
            return
        d = Decimal(v)  # exact conversion
    elif isinstance(v, Decimal):
        if v.is_nan():
            out.append(K_NAN)
            return
        if v.is_infinite():
            out.append(K_NEG_INF if v.is_signed() else K_POS_INF)
            return
        d = v
    else:
        d = Decimal(int(v))  # exact for ints of any size
    sign, digit_tuple, exponent = d.as_tuple()
    assert isinstance(exponent, int)
    digits = list(digit_tuple)
    while digits and digits[-1] == 0:  # canonical form: no trailing zeros
        digits.pop()
        exponent += 1
    while digits and digits[0] == 0:  # and no leading zeros
        digits.pop(0)
    if not digits:
        out.append(K_ZERO)  # 0, -0, 0.0, Decimal("0E+5") are all equal
        return
    adjusted = exponent + len(digits) - 1  # position of the most significant digit
    body = (adjusted + _BIAS64).to_bytes(8, "big") + bytes(d + 1 for d in digits) + b"\x00"
    if sign:
        out.append(K_NEG)
        out += body.translate(_INVERT_TABLE)  # bigger magnitude sorts first
    else:
        out.append(K_POS)
        out += body
