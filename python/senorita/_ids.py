"""Ids for new records: UUIDv7 (RFC 9562) for ``_id``, and a short text for ``id``.

``crates/senorita-python/src/ids.rs`` makes them, and says how.
"""

from __future__ import annotations

import uuid

from . import _core

__all__ = ["new_id", "uuid7"]


def uuid7() -> uuid.UUID:
    """Return a new UUIDv7, strictly increasing within this process."""
    return _core.uuid7()


def new_id() -> str:
    """Return a new id, as records get it that are added without one: 16 letters
    and digits, such as ``"CotS5hxPSXeng4EH"``.

    An id starts with the time at which it was made, and ends at random. So
    records sort by age, and nobody can guess the next id.
    """
    return _core.new_id()
