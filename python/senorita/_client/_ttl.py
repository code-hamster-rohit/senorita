"""Records that expire (M5 design, section 8).

An index on a date field can say ``expire_after``. A record is expired once the
field is that old: a plain date and time, or the earliest one in an array. From
that moment nobody sees it, and the maintenance thread deletes it soon after.

The index finds expired records without looking at the others, because they are
all at one end of it.
"""

from __future__ import annotations

import datetime as _dt
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any

from .._keys import encode_key
from .._query import Predicate
from ..storage import Snapshot
from ._indexes import IndexSpec, _field_values
from ._planner import Bounds, _range_bytes

__all__ = ["count_expired", "expired_keys", "expiring", "is_expired", "unexpired"]

_CHUNK = 1000


def expiring(specs: Sequence[IndexSpec]) -> list[IndexSpec]:
    """The indexes that make records expire, also while they are being built."""
    return [spec for spec in specs if spec.expire_after is not None]


def _cutoff(spec: IndexSpec, now: _dt.datetime) -> _dt.datetime | None:
    """Dates up to this one are expired. ``None``: none can be."""
    assert spec.expire_after is not None
    try:
        return now - _dt.timedelta(seconds=spec.expire_after)
    except OverflowError:
        return None


def is_expired(specs: Sequence[IndexSpec], doc: Mapping[str, Any], now: _dt.datetime) -> bool:
    """Whether one of ``specs`` (from :func:`expiring`) says so."""
    for spec in specs:
        cutoff = _cutoff(spec, now)
        if cutoff is None:
            continue
        values = _field_values(doc, spec.fields[0][0])[0]
        if any(isinstance(value, _dt.datetime) and value <= cutoff for value in values):
            return True
    return False


def unexpired(pred: Predicate, specs: Sequence[IndexSpec], now: _dt.datetime) -> Predicate:
    """``pred``, for records that are not expired."""
    return lambda doc: pred(doc) and not is_expired(specs, doc, now)


def _range(spec: IndexSpec, now: _dt.datetime) -> tuple[bytes, bytes] | None:
    """Where the index ``spec`` has the entries of expired records."""
    cutoff = _cutoff(spec, now)
    if cutoff is None:
        return None
    bounds = Bounds()
    bounds.add_range("$lte", encode_key(cutoff, "utc"))
    return _range_bytes(b"", bounds, spec.fields[0][1], False)


def count_expired(
    view: Snapshot, specs: Sequence[IndexSpec], now: _dt.datetime, check: Callable[[], None]
) -> int:
    """How many records are expired. ``check`` is called now and then."""
    if len(specs) > 1 or specs[0].multikey:  # one can be there more than once
        return len({pk for spec in specs for pk in expired_keys(view, spec, now, check)})
    part = _range(specs[0], now)
    return 0 if part is None else view.count(specs[0].tree, check, lo=part[0], hi=part[1])


def expired_keys(
    view: Snapshot, spec: IndexSpec, now: _dt.datetime, check: Callable[[], None] | None = None
) -> Iterator[bytes]:
    """The primary keys of the records that ``spec`` says are expired, from its
    index, the longest expired first. An array can give one twice."""
    part = _range(spec, now)
    if part is None:
        return
    lo: bytes | None
    hi: bytes | None
    lo, hi = part
    reverse = spec.fields[0][1] < 0
    while True:
        rows, resume = view.chunk(spec.tree, lo, hi, reverse=reverse, limit=_CHUNK)
        for _, pk in rows:
            yield pk
        if resume is None:
            return
        if check is not None:
            check()
        if reverse:
            hi = resume
        else:
            lo = resume
