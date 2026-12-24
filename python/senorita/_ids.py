"""Ids for new records: UUIDv7 (RFC 9562) for ``_id``, and a short text for ``id``.

Both start with the time, so new records land at the right edge of the primary
tree. Within one millisecond, or if the wall clock goes backwards, a counter
(or a random distance, for the text) keeps every id strictly greater than the
previous one from this process.
"""

from __future__ import annotations

import secrets
import threading
import time
import uuid

from . import _core

__all__ = ["new_id", "uuid7"]

_lock = threading.Lock()
_last_ms = 0
_counter = 0
_COUNTER_MAX = 0xFFF  # 12-bit rand_a field used as a counter


def uuid7() -> uuid.UUID:
    """Return a new UUIDv7, strictly increasing within this process."""
    global _last_ms, _counter
    with _lock:
        now_ms = time.time_ns() // 1_000_000
        if now_ms > _last_ms:
            _last_ms = now_ms
            _counter = secrets.randbits(11)  # start in the lower half: room to increment
        else:
            _counter += 1
            if _counter > _COUNTER_MAX:
                _last_ms += 1
                _counter = secrets.randbits(11)
        ms, counter = _last_ms, _counter
    value = (
        (ms & 0xFFFF_FFFF_FFFF) << 80
        | 0x7 << 76  # version 7
        | counter << 64
        | 0b10 << 62  # RFC 9562 variant
        | secrets.randbits(62)
    )
    return uuid.UUID(int=value)


def new_id() -> str:
    """Return a new id, as records get it that are added without one: 16 letters
    and digits, such as ``"CotS5hxPSXeng4EH"``.

    An id starts with the time at which it was made, and ends at random. So
    records sort by age, and nobody can guess the next id.
    """
    return _core.new_id()
