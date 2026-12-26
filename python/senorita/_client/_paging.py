"""Keyset pagination tokens (plan section 6.3).

A token marks a position in a sorted result: the sort key of the last record
returned plus its primary key (the tie-breaker). The next page holds the
records strictly after that position. Unlike ``skip``, the cost does not grow
with the page number, and records inserted between pages are never repeated.

Tokens are opaque but **not secret**: they carry the last record's sort-field
values. Do not hand them to untrusted clients if those values are sensitive.
A client can also make one up. That is harmless: whatever a token says, a page
holds only records that the query matches.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import re
from typing import Any

from .._codec import decode_record, encode_record
from ..errors import SenoritaError, ValidationError

__all__ = ["make_token", "read_token"]

_VERSION = 1
#: Checked here, because ``urlsafe_b64decode`` passes over other characters.
_BASE64 = re.compile(r"[A-Za-z0-9_-]+")

Position = tuple[tuple[bytes, ...], bytes]  # (sort key, primary key)


def _signature(sort_fields: Any) -> bytes:
    """Ties a token to the sort it was made for."""
    return hashlib.sha256(repr(sort_fields).encode()).digest()[:8]


def make_token(sort_fields: Any, position: Position) -> str:
    key, pk = position
    raw = encode_record(
        {"v": _VERSION, "s": _signature(sort_fields), "k": list(key), "p": pk},
        check_names=False,
        naive="utc",
    )
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def read_token(token: object, sort_fields: Any) -> Position:
    if not isinstance(token, str):
        raise ValidationError(f"a pagination token is a str, got {type(token).__name__}")
    position = _read(token) if _BASE64.fullmatch(token) else None
    if position is None:
        raise ValidationError("invalid pagination token")
    signature, key, pk = position
    if signature != _signature(sort_fields) or len(key) != len(sort_fields):
        raise ValidationError(
            "this pagination token was made for a different sort; use the same sort as the "
            "page it came from"
        )
    return key, pk


def _read(token: str) -> tuple[bytes, tuple[bytes, ...], bytes] | None:
    """The signature, sort key and primary key in ``token``; ``None`` if it is not one."""
    try:
        data = decode_record(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)))
    except binascii.Error, SenoritaError:
        return None
    signature, key, pk = data.get("s"), data.get("k"), data.get("p")
    if (
        data.get("v") == _VERSION
        and isinstance(signature, bytes)
        and isinstance(key, list)
        and all(isinstance(part, bytes) for part in key)
        and isinstance(pk, bytes)
    ):
        return signature, tuple(key), pk
    return None
