"""Dot-notation field paths (``"address.city"``, ``"items.0.sku"``)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from functools import lru_cache
from typing import Any

from ..errors import ValidationError, shown

__all__ = ["DICT", "candidates", "position", "resolve", "split_path"]

#: For ``isinstance()``: a ``Mapping``. That it is one of those is quickly told of a
#: ``dict``, as nearly all are, but not whether it is a ``Mapping``.
DICT = (dict, Mapping)


def split_path(path: object) -> tuple[str, ...]:
    """The parts of ``path``, or an error if it is none."""
    if type(path) is str and len(path) <= _SHORT:
        return _split(path)
    return _split.__wrapped__(path)


#: Paths up to this length are kept. (Longer ones are no names of fields.)
_SHORT = 200


@lru_cache(maxsize=2048)
def _split(path: object) -> tuple[str, ...]:
    if not isinstance(path, str) or not path:
        raise ValidationError(f"field path must be a non-empty str, got {shown(path)}")
    parts = tuple(path.split("."))
    for part in parts:
        if not part or part.startswith("$"):
            raise ValidationError(f"invalid field path {shown(path)}")
    try:
        path.encode()
    except UnicodeEncodeError:  # no record can have it, and JSON can bring it
        raise ValidationError(
            f"invalid field path {shown(path)}: it holds half of a surrogate pair, which is not "
            "valid Unicode"
        ) from None
    return parts


def position(part: str) -> int | None:
    """The array position that a path part names (``"0"``, ``"12"``), or ``None``."""
    # isdigit() alone also accepts digits that int() refuses, such as "²", and
    # int() refuses numbers of thousands of digits. No array is that long.
    return int(part) if len(part) <= 9 and part.isascii() and part.isdigit() else None


def resolve(doc: Any, parts: tuple[str, ...]) -> list[Any]:
    """All values found at ``parts``; empty when the field is missing.

    Arrays are traversed: ``"items.sku"`` collects ``sku`` from every dict in
    ``items``, and a numeric part such as ``"items.0"`` also indexes the array.
    A tuple is one, too: a record on its way in may hold tuples, which are
    stored as lists.
    """
    value = doc
    for part in parts:
        if type(value) is not dict:
            break
        if part not in value:
            return []
        value = value[part]
    else:
        return [value]
    found: list[Any] = []
    _walk(doc, parts, 0, found, None)
    return found


def _walk(
    value: Any, parts: tuple[str, ...], i: int, found: list[Any], seen: set[tuple[int, int]] | None
) -> None:
    if i == len(parts):
        found.append(value)
        return
    part = parts[i]
    if isinstance(value, DICT):
        if part in value:
            _walk(value[part], parts, i + 1, found, seen)
    elif isinstance(value, (list, tuple)):
        index = position(part)
        if index is not None and index < len(value):
            # The element with this position is searched twice, once for the rest of
            # the path and once for a field with this name. In lists in lists, the
            # ways to a place would double with every level: go only once from each.
            if seen is None:
                seen = set()
            elif (id(value), i) in seen:
                return
            seen.add((id(value), i))
            _walk(value[index], parts, i + 1, found, seen)
        for element in value:
            if isinstance(element, DICT):
                _walk(element, parts, i, found, seen)


def candidates(values: list[Any]) -> Iterator[Any]:
    """Values to compare against: each value, plus the elements of each array."""
    for value in values:
        yield value
        if isinstance(value, (list, tuple)):
            yield from value
