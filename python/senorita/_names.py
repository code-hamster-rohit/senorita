"""Validation of database and collection names.

They are plain ASCII, so that they need no quotes in a log, in the setup file or
in the metrics, and that nobody mistakes one for another that looks the same.
Database names could name a file, too: no dots, and no device of Windows, such as
``CON`` or ``LPT1``.
"""

from __future__ import annotations

import re

from .errors import ValidationError, shown

__all__ = ["validate_collection_name", "validate_database_name"]

_DB_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,63}")
_COLL_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,119}")
_RESERVED_DB = {"system"}
_WINDOWS_DEVICES = {
    "con",
    "prn",
    "aux",
    "nul",
    *(f"com{i}" for i in range(10)),
    *(f"lpt{i}" for i in range(10)),
}


def validate_database_name(name: object) -> str:
    if not isinstance(name, str) or not _DB_RE.fullmatch(name):
        raise ValidationError(
            f"invalid database name {shown(name)}: use 1-64 characters from A-Z, a-z, 0-9, '_' "
            "and '-', not starting with '-'"
        )
    lowered = name.lower()
    if lowered in _RESERVED_DB or lowered in _WINDOWS_DEVICES:
        raise ValidationError(f"database name {shown(name)} is reserved")
    return name


def validate_collection_name(name: object) -> str:
    if (
        not isinstance(name, str)
        or not _COLL_RE.fullmatch(name)
        or name.endswith(".")
        or ".." in name
    ):
        raise ValidationError(
            f"invalid collection name {shown(name)}: use 1-120 characters from A-Z, a-z, 0-9, "
            "'_', '-' and '.', not starting with '-' or '.', without '..' or a trailing '.'"
        )
    if name.lower().startswith("system."):
        raise ValidationError(
            f"collection names starting with 'system.' are reserved: {shown(name)}"
        )
    return name
