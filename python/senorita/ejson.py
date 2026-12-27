"""Extended JSON: Senorita records as plain JSON, losslessly (plan 8.14).

Types plain JSON lacks become one-key objects:

=====================  ===========================================
``datetime`` (UTC)     ``{"$date": "2026-12-10T10:00:00.000000Z"}``
``date``               ``{"$dateOnly": "2026-12-10"}``
``Decimal``            ``{"$decimal": "12.50"}``
``bytes``              ``{"$binary": "<base64>"}``
``UUID``               ``{"$uuid": "0193...-..."}``
int beyond ±2**53      ``{"$bigint": "123..."}`` (JavaScript would round it)
NaN, ±Infinity         ``{"$float": "NaN"}``
=====================  ===========================================

This cannot be ambiguous: record field names never start with ``$``, so a
one-key object whose key starts with ``$`` is always one of these types.

What ``mongoexport`` writes can be read as well, in both of its forms:
``$oid`` becomes a text, ``$numberInt`` and ``$numberLong`` an int,
``$numberDouble`` a float, ``$numberDecimal`` a ``Decimal``, and a ``$binary``
with a ``subType`` is bytes or, for subtype 4, a ``UUID``.
"""

from __future__ import annotations

import base64
import binascii
import datetime as _dt
import json
import math
import re
import uuid
from collections.abc import Callable, Iterable, Mapping
from decimal import Decimal, InvalidOperation
from typing import Any

from .errors import ValidationError, shown

__all__ = ["dumps", "from_json", "loads", "to_json"]

_SAFE_INT = 2**53 - 1
_UTC = _dt.UTC
_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=_UTC)
_OBJECT_ID = re.compile("[0-9a-fA-F]{24}")
_OURS = {"$date", "$dateOnly", "$decimal", "$binary", "$uuid", "$bigint", "$float"}
_MONGODB = {"$oid", "$numberInt", "$numberLong", "$numberDouble", "$numberDecimal"}


def to_json(value: Any) -> Any:
    """Convert a record value into something ``json.dumps`` accepts."""
    return _TO_JSON.get(type(value), _other)(value)


def _same(value: Any) -> Any:
    return value


def _mapping(value: Mapping[Any, Any]) -> dict[str, Any]:
    # to_json() of each value, without a call for texts, which most values are.
    return {
        k if isinstance(k, str) else str(k): v
        if (kind := type(v)) is str
        else _TO_JSON.get(kind, _other)(v)
        for k, v in value.items()
    }


def _list(value: Iterable[Any]) -> list[Any]:
    return [v if (kind := type(v)) is str else _TO_JSON.get(kind, _other)(v) for v in value]


def _int(value: int) -> Any:
    return value if -_SAFE_INT <= value <= _SAFE_INT else {"$bigint": str(int(value))}


def _float(value: float) -> Any:
    if math.isfinite(value):
        return value
    return {"$float": "NaN" if math.isnan(value) else "Infinity" if value > 0 else "-Infinity"}


def _datetime(value: _dt.datetime) -> Any:
    if value.tzinfo is not _UTC:
        value = value.replace(tzinfo=_UTC) if value.tzinfo is None else value.astimezone(_UTC)
    # isoformat() always pads the year to 4 digits, which strftime("%Y")
    # does not promise (year 999 could become "999-...").
    return {"$date": value.isoformat(timespec="microseconds").removesuffix("+00:00") + "Z"}


def _bytes(value: Any) -> Any:
    return {"$binary": base64.b64encode(bytes(value)).decode("ascii")}


#: By the type of a value. ``_other`` goes through it in this order: a class
#: comes before the one it is made from (a ``bool`` is an ``int``, too).
_TO_JSON: dict[type, Callable[[Any], Any]] = {
    str: _same,
    type(None): _same,
    bool: _same,
    int: _int,
    float: _float,
    dict: _mapping,
    list: _list,
    tuple: _list,
    _dt.datetime: _datetime,
    _dt.date: lambda value: {"$dateOnly": value.isoformat()},
    Decimal: lambda value: {"$decimal": str(value)},
    uuid.UUID: lambda value: {"$uuid": str(value)},
    bytes: _bytes,
    bytearray: _bytes,
    memoryview: _bytes,
}


def _other(value: Any) -> Any:
    """A value of a class made from one of those, or a mapping that is no ``dict``."""
    for kind, convert in _TO_JSON.items():
        if isinstance(value, kind):
            return convert(value)
    if isinstance(value, Mapping):
        return _mapping(value)
    raise ValidationError(f"cannot convert {type(value).__name__} to extended JSON")


def _bad(kind: str) -> ValidationError:
    return ValidationError(f"invalid {shown(kind)} value in extended JSON")


def _special(key: str, raw: Any) -> Any:
    if key not in _OURS | _MONGODB:
        raise ValidationError(f"unknown extended JSON type {shown(key)}")
    try:
        match key, raw:
            case "$date", {"$numberLong": str(since)} if len(raw) == 1:
                return _EPOCH + _dt.timedelta(milliseconds=int(since))
            case "$binary", {"base64": str(text), "subType": str(kind)} if len(raw) == 2:
                data = base64.b64decode(text, validate=True)
                return uuid.UUID(bytes=data) if int(kind, 16) == 4 else data
        if not isinstance(raw, str):
            raise _bad(key)
        if key == "$date":
            parsed = _dt.datetime.fromisoformat(raw)
            if parsed.tzinfo is None:
                raise ValueError("needs a time zone, such as Z for UTC")
            return parsed.astimezone(_UTC)
        if key == "$dateOnly":
            return _dt.date.fromisoformat(raw)
        if key == "$decimal":
            return Decimal(raw)
        if key == "$binary":
            return base64.b64decode(raw, validate=True)
        if key == "$uuid":
            return uuid.UUID(raw)
        if key == "$bigint":
            return int(raw)
        if key == "$float":
            if raw not in ("NaN", "Infinity", "-Infinity"):
                raise ValueError("expected NaN, Infinity or -Infinity")
            return float(raw)
        if key == "$oid":
            if not _OBJECT_ID.fullmatch(raw):
                raise ValueError("expected 24 hexadecimal digits")
            return raw.lower()
        if key == "$numberDouble":
            return float(raw)
        if key == "$numberDecimal":
            return Decimal(raw)
        return int(raw)  # $numberInt or $numberLong
    except ValueError, OverflowError, InvalidOperation, binascii.Error:
        raise _bad(key) from None  # the original error quotes the value


def from_json(value: Any) -> Any:
    """Convert parsed JSON back into record values."""
    if isinstance(value, dict):
        if len(value) == 1:
            ((key, raw),) = value.items()
            if key.startswith("$"):
                return _special(key, raw)
        return {k: from_json(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_json(v) for v in value]
    return value


_encode = json.JSONEncoder(
    ensure_ascii=False,
    separators=(",", ":"),
    allow_nan=False,
    check_circular=False,  # to_json() made a new object, which cannot hold itself
).encode


def dumps(record: Mapping[str, Any]) -> str:
    """One record as one line of extended JSON (no trailing newline)."""
    try:
        return _encode(to_json(record))
    except RecursionError:
        raise ValidationError("the record is nested too deeply for JSON") from None


def loads(text: str) -> dict[str, Any]:
    """Parse one line of extended JSON into a record."""
    try:
        record = _read(text)
    except json.JSONDecodeError as exc:
        raise ValidationError(f"invalid JSON: {exc.msg} at column {exc.colno}") from None
    except RecursionError:
        raise ValidationError("the JSON is nested too deeply") from None
    except ValueError:  # Python refuses to read numbers of thousands of digits
        raise ValidationError("a number in the JSON has too many digits") from None
    if not isinstance(record, dict):
        kind = type(record).__name__
        raise ValidationError(f"each line must be a JSON object (one record), got {kind}")
    return record


def _read(text: str) -> Any:
    if isinstance(text, str) and '"$oid"' not in text:  # mongoexport writes it in every line
        try:
            return _decode_ours(text)
        except _NotOurs:
            pass
    return from_json(json.loads(text, parse_constant=_reject_constant))


class _NotOurs(Exception):
    """The text has a type in another form than the one ``dumps`` writes."""


def _ours(value: dict[str, Any]) -> Any:
    """What ``from_json`` makes of an object, while the text is still read.

    The objects in it have been converted already, which ``from_json`` does not do
    for the types: ``{"$date": {"$numberLong": "0"}}``. So only what ``dumps`` writes
    is read this way, which takes half the time: a type with a text, and no type
    becomes a text itself.
    """
    if len(value) == 1:
        ((key, raw),) = value.items()
        if key.startswith("$"):
            if key in _OURS and type(raw) is str:
                return _special(key, raw)
            raise _NotOurs
    return value


def _reject_constant(name: str) -> Any:
    raise ValidationError(f'bare {name} is not valid JSON; use {{"$float": "{name}"}}')


_decode_ours = json.JSONDecoder(object_hook=_ours, parse_constant=_reject_constant).decode
