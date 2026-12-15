"""Extended JSON: Senorita records as plain JSON, losslessly (readme 8.14).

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
"""

from __future__ import annotations

import base64
import binascii
import datetime as _dt
import json
import math
import uuid
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from typing import Any

from .errors import ValidationError, shown

__all__ = ["dumps", "from_json", "loads", "to_json"]

_SAFE_INT = 2**53 - 1
_UTC = _dt.UTC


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
        # isoformat() always pads the year to 4 digits; strftime("%Y") does
        # not on every platform (year 999 would become "999-...").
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
    if not isinstance(raw, str):
        raise _bad(key)
    try:
        if key == "$date":
            if not raw.endswith("Z"):
                raise ValueError("needs a Z (UTC) suffix")
            parsed = _dt.datetime.fromisoformat(raw[:-1])
            return parsed.replace(tzinfo=_UTC)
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
            return float(raw.lower().replace("infinity", "inf"))
    except ValueError, InvalidOperation, binascii.Error:
        raise _bad(key) from None  # the original error quotes the value
    raise ValidationError(f"unknown extended JSON type {shown(key)}")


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
