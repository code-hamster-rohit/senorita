"""Record codec, format version 1 (plan section 8.3).

A compact, tagged binary format. It never uses pickle or eval, so decoding
untrusted bytes cannot run code. Version 1 is the record format of 1.0: the
Rust codec (``crates/senorita-python/src/codec.rs``) writes the same bytes,
and this module is its reference. The leading version byte lets a later
format exist beside it; ``docs/format.md`` specifies this one.

Layout: ``[u8 format_version][value]`` where the top-level value is a dict.
"""

from __future__ import annotations

import datetime as _dt
import struct
import uuid
from collections.abc import Callable, Mapping
from decimal import Decimal
from typing import Any, Literal

from . import _core
from .errors import (
    CorruptionError,
    IncompatibleFormatError,
    ResourceLimitExceeded,
    ValidationError,
    shown,
)

__all__ = ["FORMAT_VERSION", "decode_record", "encode_record", "to_utc_micros"]

FORMAT_VERSION = 1

NaivePolicy = Literal["reject", "utc"]

UTC = _dt.UTC
_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=UTC)

(
    T_NONE,
    T_FALSE,
    T_TRUE,
    T_INT,
    T_BIGINT,
    T_FLOAT,
    T_STR,
    T_BYTES,
    T_LIST,
    T_DICT,
    T_DATETIME,
    T_DATE,
    T_DECIMAL,
    T_UUID,
) = range(14)

_I64 = struct.Struct("<q")
_I32 = struct.Struct("<i")
_U32 = struct.Struct("<I")
_F64 = struct.Struct("<d")
_INT64_MIN, _INT64_MAX = -(2**63), 2**63 - 1


def to_utc_micros(value: _dt.datetime, naive: NaivePolicy) -> int:
    """Microseconds since 1970-01-01, in UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        if naive == "reject":
            raise ValidationError(
                "a naive datetime has no timezone; use an aware datetime "
                "(e.g. datetime.now(UTC)) or set naive_datetime='utc'"
            )
        value = value.replace(tzinfo=UTC)
    delta = value - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _from_utc_micros(micros: int) -> _dt.datetime:
    return _EPOCH + _dt.timedelta(microseconds=micros)


#: What a datetime can hold, in UTC. One in another timezone can lie outside.
_FIRST_MICROS = to_utc_micros(_dt.datetime.min, "utc")
_LAST_MICROS = to_utc_micros(_dt.datetime.max, "utc")


def check_field_name(name: object) -> str:
    """Field names: non-empty str, no leading ``$``, no ``.``, no NUL."""
    if not isinstance(name, str):
        raise ValidationError(f"field names must be str, got {type(name).__name__}")
    if not name or name.startswith("$") or "." in name or "\x00" in name:
        raise ValidationError(
            f"invalid field name {shown(name)}: must be non-empty, must not start with '$' "
            "and must not contain '.' or NUL"
        )
    return name


def to_utf8(text: str) -> bytes:
    try:
        return text.encode("utf-8")
    except UnicodeEncodeError:  # its message and attributes hold the text
        raise ValidationError(
            "text holds half of a surrogate pair, which is not valid Unicode"
        ) from None


class _Encoder:
    __slots__ = ("check_names", "max_depth", "max_size", "naive", "out")

    def __init__(
        self, max_size: int, max_depth: int, naive: NaivePolicy, check_names: bool
    ) -> None:
        self.out = bytearray((FORMAT_VERSION,))
        self.max_size = max_size
        self.max_depth = max_depth
        self.naive = naive
        self.check_names = check_names

    def _text(self, tag: int, data: bytes) -> None:
        out = self.out
        out.append(tag)
        out += _U32.pack(len(data))
        out += data

    def value(self, v: Any, depth: int) -> None:
        out = self.out
        if v is None:
            out.append(T_NONE)
        elif isinstance(v, bool):
            out.append(T_TRUE if v else T_FALSE)
        elif isinstance(v, int):
            if _INT64_MIN <= v <= _INT64_MAX:
                out.append(T_INT)
                out += _I64.pack(v)
            else:
                self._text(
                    T_BIGINT, int(v).to_bytes((v.bit_length() + 8) // 8, "little", signed=True)
                )
        elif isinstance(v, float):
            out.append(T_FLOAT)
            out += _F64.pack(v)
        elif isinstance(v, str):
            self._text(T_STR, to_utf8(v))
        elif isinstance(v, (bytes, bytearray, memoryview)):
            self._text(T_BYTES, bytes(v))
        elif isinstance(v, Mapping):
            self._enter(depth)
            items = tuple(v.items())  # another thread may change it meanwhile
            out.append(T_DICT)
            out += _U32.pack(len(items))
            for key, item in items:
                if self.check_names:
                    check_field_name(key)
                elif not isinstance(key, str):
                    raise ValidationError(f"keys must be str, got {type(key).__name__}")
                data = to_utf8(key)
                self.out += _U32.pack(len(data))
                self.out += data
                self.value(item, depth + 1)
        elif isinstance(v, (list, tuple)):
            self._enter(depth)
            v = tuple(v)
            out.append(T_LIST)
            out += _U32.pack(len(v))
            for item in v:
                self.value(item, depth + 1)
        elif isinstance(v, _dt.datetime):
            micros = to_utc_micros(v, self.naive)
            if not _FIRST_MICROS <= micros <= _LAST_MICROS:
                # Stored, it could never be read back, nor could its record.
                raise ValidationError(
                    "a datetime is out of range: in UTC it is before year 1 or after year 9999"
                )
            out.append(T_DATETIME)
            out += _I64.pack(micros)
        elif isinstance(v, _dt.date):
            out.append(T_DATE)
            out += _I32.pack(v.toordinal())
        elif isinstance(v, Decimal):
            self._text(T_DECIMAL, str(v).encode("ascii"))
        elif isinstance(v, uuid.UUID):
            out.append(T_UUID)
            out += v.bytes
        else:
            raise ValidationError(
                f"unsupported type {type(v).__name__}; supported: None, bool, int, float, str, "
                "bytes, list, tuple, dict, datetime, date, Decimal, UUID"
            )
        if len(self.out) > self.max_size:
            raise ResourceLimitExceeded(f"record exceeds max_record_size ({self.max_size} bytes)")

    def _enter(self, depth: int) -> None:
        if depth >= self.max_depth:
            raise ResourceLimitExceeded(
                f"record nesting exceeds max_nesting_depth ({self.max_depth})"
            )


def encode_record(
    doc: Mapping[str, Any],
    *,
    max_size: int = 16 * 2**20,
    max_depth: int = 100,
    naive: NaivePolicy = "reject",
    check_names: bool = True,
) -> bytes:
    """Encode a record (a mapping) to bytes, enforcing size, depth and type rules."""
    # The usual records go through the Rust codec (M6). It leaves everything
    # else to the Python one, which raises the errors.
    data = _core.encode_record(doc, max_size, max_depth, check_names)
    if data is not None:
        return data
    return python_encode_record(
        doc, max_size=max_size, max_depth=max_depth, naive=naive, check_names=check_names
    )


def python_encode_record(
    doc: Mapping[str, Any],
    *,
    max_size: int = 16 * 2**20,
    max_depth: int = 100,
    naive: NaivePolicy = "reject",
    check_names: bool = True,
) -> bytes:
    """:func:`encode_record` in Python: the reference for the Rust codec."""
    if not isinstance(doc, Mapping):
        raise ValidationError(f"a record must be a mapping (dict), got {type(doc).__name__}")
    enc = _Encoder(max_size, max_depth, naive, check_names)
    enc.value(doc, 0)
    return bytes(enc.out)


#: ``decode_record(data)`` decodes the bytes that :func:`encode_record` made. It
#: raises CorruptionError for others. As above, Rust decodes the usual records (M6),
#: and calls :func:`python_decode_record` for everything else.
decode_record: Callable[[bytes], dict[str, Any]] = _core.Decoder().decode


def python_decode_record(data: bytes) -> dict[str, Any]:
    """``decode_record`` in Python: the reference for the Rust codec."""
    if not data:
        raise CorruptionError("empty record")
    if data[0] != FORMAT_VERSION:
        raise IncompatibleFormatError(f"unknown record format version {data[0]}")
    try:
        value, pos = _decode(data, 1)
    except (
        struct.error,
        IndexError,
        UnicodeDecodeError,
        ValueError,
        ArithmeticError,  # OverflowError, decimal.InvalidOperation
        RecursionError,
    ) as exc:
        raise CorruptionError(f"malformed record: {exc}") from None
    if pos != len(data) or not isinstance(value, dict):
        raise CorruptionError("malformed record: trailing bytes or non-dict top level")
    return value


def _take(data: bytes, pos: int) -> tuple[bytes, int]:
    (length,) = _U32.unpack_from(data, pos)
    start = pos + 4
    end = start + length
    if end > len(data):
        raise ValueError("length runs past end of record")
    return data[start:end], end


def _decode(data: bytes, pos: int) -> tuple[Any, int]:
    tag = data[pos]
    pos += 1
    if tag == T_NONE:
        return None, pos
    if tag == T_FALSE:
        return False, pos
    if tag == T_TRUE:
        return True, pos
    if tag == T_INT:
        return _I64.unpack_from(data, pos)[0], pos + 8
    if tag == T_FLOAT:
        return _F64.unpack_from(data, pos)[0], pos + 8
    if tag == T_STR:
        raw, pos = _take(data, pos)
        return raw.decode("utf-8"), pos
    if tag == T_BYTES:
        return _take(data, pos)
    if tag == T_DICT:
        (count,) = _U32.unpack_from(data, pos)
        pos += 4
        result: dict[str, Any] = {}
        for _ in range(count):
            raw, pos = _take(data, pos)
            result[raw.decode("utf-8")], pos = _decode(data, pos)
        return result, pos
    if tag == T_LIST:
        (count,) = _U32.unpack_from(data, pos)
        pos += 4
        items = []
        for _ in range(count):
            item, pos = _decode(data, pos)
            items.append(item)
        return items, pos
    if tag == T_DATETIME:
        return _from_utc_micros(_I64.unpack_from(data, pos)[0]), pos + 8
    if tag == T_DATE:
        return _dt.date.fromordinal(_I32.unpack_from(data, pos)[0]), pos + 4
    if tag == T_DECIMAL:
        raw, pos = _take(data, pos)
        return Decimal(raw.decode("ascii")), pos
    if tag == T_UUID:
        end = pos + 16
        if end > len(data):
            raise ValueError("truncated UUID")
        return uuid.UUID(bytes=data[pos:end]), end
    if tag == T_BIGINT:
        raw, pos = _take(data, pos)
        return int.from_bytes(raw, "little", signed=True), pos
    raise ValueError(f"unknown type tag {tag}")
