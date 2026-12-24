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
from collections.abc import Mapping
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
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value if -_SAFE_INT <= value <= _SAFE_INT else {"$bigint": str(value)}
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return {
                "$float": "NaN" if math.isnan(value) else ("Infinity" if value > 0 else "-Infinity")
            }
        return value
    if isinstance(value, Mapping):
        return {str(k): to_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_json(v) for v in value]
    if isinstance(value, _dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=_UTC)
        utc = value.astimezone(_UTC).replace(tzinfo=None)
        # isoformat() always pads the year to 4 digits, which strftime("%Y")
        # does not promise (year 999 could become "999-...").
        return {"$date": utc.isoformat(timespec="microseconds") + "Z"}
    if isinstance(value, _dt.date):
        return {"$dateOnly": value.isoformat()}
    if isinstance(value, Decimal):
        return {"$decimal": str(value)}
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$binary": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, uuid.UUID):
        return {"$uuid": str(value)}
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


def dumps(record: Mapping[str, Any]) -> str:
    """One record as one line of extended JSON (no trailing newline)."""
    return json.dumps(to_json(record), ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def loads(text: str) -> dict[str, Any]:
    """Parse one line of extended JSON into a record."""
    try:
        record = from_json(json.loads(text, parse_constant=_reject_constant))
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


def _reject_constant(name: str) -> Any:
    raise ValidationError(f'bare {name} is not valid JSON; use {{"$float": "{name}"}}')
