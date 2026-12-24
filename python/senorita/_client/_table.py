"""Records as a table of text, for ``show()``."""

from __future__ import annotations

import datetime as _dt
from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
from typing import Any
from unicodedata import combining, east_asian_width

__all__ = ["table"]

_MOST = 200  # characters of a value that are looked at: it can have millions
_WIDEST = 40  # characters of a column, at first
_NARROWEST = 8  # and at least, however little room there is
_GAP = "  "
_CUT = "..."


def table(records: Sequence[Mapping[str, Any]], width: int) -> list[str]:
    """The lines of a table with a column for each field, at most ``width``
    characters wide. What does not fit is cut, the first column last: it is
    usually the key. If there are too many columns, the last ones are left out,
    and the last line names them."""
    names = list(dict.fromkeys(name for record in records for name in record))
    if not names:
        return []
    columns = []
    for name in names:
        values = [record.get(name) for record in records]
        cells = [_cell(record[name]) if name in record else "" for record in records]
        known = [value for value in values if value is not None]
        numbers = bool(known) and all(map(_is_number, known))
        columns.append((_printable(name), cells, numbers))
    widths = [min(max(map(_width, [name, *cells])), _WIDEST) for name, cells, _ in columns]
    while sum(widths) + len(_GAP) * (len(widths) - 1) > width:
        widest = max(widths[1:], default=0)
        if widest > _NARROWEST:
            widths[widths.index(widest, 1)] -= 1
        elif len(widths) > 1:
            widths.pop()
        elif widths[0] > _NARROWEST:
            widths[0] -= 1
        else:
            break
    left_out = [name for name, _, _ in columns[len(widths) :]]
    shown = list(zip(columns, widths, strict=False))
    lines = [
        _line([name for (name, _, _), _ in shown], shown),
        _GAP.join("-" * wide for wide in widths),
        *(_line([cells[row] for (_, cells, _), _ in shown], shown) for row in range(len(records))),
    ]
    if left_out:
        names_of_them = ", ".join(left_out[:10]) + (_CUT if len(left_out) > 10 else "")
        lines += ["", f"no room for: {names_of_them}"]
    return lines


def _line(cells: list[str], columns: list[tuple[tuple[str, list[str], bool], int]]) -> str:
    padded = []
    for cell, ((_, _, numbers), wide) in zip(cells, columns, strict=True):
        cell = _cut(cell, wide)
        room = " " * (wide - _width(cell))
        padded.append(room + cell if numbers else cell + room)
    return _GAP.join(padded).rstrip()


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def _cell(value: Any) -> str:
    if isinstance(value, _dt.datetime):
        text = value.isoformat(" ", "seconds")
    elif isinstance(value, str):
        text = value[:_MOST]
    elif isinstance(value, (list, dict, bytes)):
        text = _start_of(value)
    else:
        text = _text(value, str)
    return _printable(text)


def _start_of(value: Any) -> str:
    """``repr(value)``, or the beginning of it."""
    if isinstance(value, (str, bytes)):
        return repr(value[:_MOST])
    if not isinstance(value, (list, dict)):
        return _text(value, repr)
    named = isinstance(value, dict)
    text = "{" if named else "["
    for item in value:
        if len(text) > 1:
            text += ", "
        text += f"{_start_of(item)}: {_start_of(value[item])}" if named else _start_of(item)
        if len(text) > _MOST:
            return text  # no column shows where it ends
    return text + ("}" if named else "]")


def _text(value: Any, make: Callable[[Any], str]) -> str:
    try:
        return make(value)
    except ValueError:  # Python writes out no int of more than 4,300 digits
        return hex(value)


def _printable(text: str) -> str:
    """``text`` without line breaks, and without anything else that could do
    something to the terminal: a value may come from outside."""
    if text.isprintable():
        return text
    return "".join(
        char if char.isprintable() else char.encode("unicode_escape").decode("ascii")
        for char in text
    )


def _width(text: str) -> int:
    """How many places ``text`` takes in a terminal."""
    if text.isascii():
        return len(text)
    return sum(
        0 if combining(char) else 2 if east_asian_width(char) in "WF" else 1 for char in text
    )


def _cut(text: str, wide: int) -> str:
    if _width(text) <= wide:
        return text
    room = wide - len(_CUT)
    kept = ""
    for char in text:
        room -= _width(char)
        if room < 0:
            break
        kept += char
    return kept + _CUT
