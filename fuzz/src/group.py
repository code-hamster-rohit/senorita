"""The Python side of the fuzz target ``group`` (M7 design, step 10). ``extension.rs``
runs it in the target's interpreter, with the grouper that is compiled into the target
in the place of the installed one.

The input is some records as they are stored, and a query, made from the rest of it: a
``$group``, after an ``$unwind`` or not, or one of the words (``group("a").sum("b")``).
It is asked twice: with the grouper, and in Python alone. Either both say the same, or
the grouper leaves the query to Python.
"""

from __future__ import annotations

import struct
from collections.abc import Iterator
from contextlib import nullcontext, suppress
from decimal import Decimal
from typing import Any

from senorita import SenoritaError
from senorita._client import selection
from senorita._codec import python_decode_record
from senorita._config import Config
from senorita._query import aggregate
from senorita._query.limits import Budget

#: The operators of expressions, and how many arguments each takes at least and at most.
OPERATORS = {
    **dict.fromkeys(("$add", "$multiply", "$and", "$or"), (0, 3)),
    **dict.fromkeys(("$subtract", "$divide", "$mod", "$ifNull"), (2, 2)),
    **dict.fromkeys(("$eq", "$ne", "$gt", "$gte", "$lt", "$lte"), (2, 2)),
    **dict.fromkeys(("$abs", "$not", "$size", "$toLower"), (1, 1)),
    "$cond": (3, 3),
}
CONSTANTS = (0, 1, 2, -1, 0.5, 1e16, None, True, "", "a", 2**63 - 1)
WORDS = ("count", "sum", "average", "min", "max", "distinct")


class Input:
    """The input, read from the front (``input.rs``)."""

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._at = 0

    def take(self, n: int) -> bytes:
        self._at += n
        return self._data[self._at - n : self._at]

    def below(self, n: int) -> int:
        return (self.take(1) or b"\0")[0] % n

    def piece(self, most: int) -> bytes:
        n = int.from_bytes(self.take(2), "little")
        return self.take(n % (most + 1))


def use(grouper: Any) -> None:
    """From now on, queries take this one."""
    for module in (aggregate, selection):
        module.Grouper = grouper  # type: ignore[attr-defined]


def paths_in(value: Any, before: str = "") -> Iterator[str]:
    if isinstance(value, dict):
        for name, item in value.items():
            yield before + name
            yield from paths_in(item, f"{before}{name}.")
    elif isinstance(value, list):
        for item in value:
            yield from paths_in(item, before)


class Maker:
    """Makes the parts of a query from the input."""

    def __init__(self, data: Input, paths: list[str]) -> None:
        self._data = data
        #: A field that a record has is found more often than by chance.
        self._paths = [*paths[:200], "missing"]

    def path(self) -> str:
        if self._data.below(8):
            return self._paths[self._data.below(len(self._paths))]
        return self._data.piece(12).decode(errors="replace")

    def expr(self, depth: int = 0) -> Any:
        data = self._data
        kind = data.below(5 if depth >= 3 else 11)
        if kind < 3:
            return "$" + self.path()
        if kind == 3:
            return CONSTANTS[data.below(len(CONSTANTS))]
        if kind == 4:
            return "$$ROOT" if data.below(2) else {"$literal": "$" + self.path()}
        some = range(data.below(4))
        if kind == 5:
            return [self.expr(depth + 1) for _ in some]
        if kind == 6:
            return {"xyz"[i]: self.expr(depth + 1) for i in some}
        name, (least, most) = list(OPERATORS.items())[data.below(len(OPERATORS))]
        args = [self.expr(depth + 1) for _ in range(min(max(len(some), least), most))]
        return {name: args[0] if most == 1 else args}

    def stages(self) -> list[tuple[str, Any]]:
        data = self._data
        stages: list[tuple[str, Any]] = []
        if data.below(2):
            keep = bool(data.below(2))
            path = "$" + self.path()
            stages.append(("$unwind", {"path": path, "preserveNullAndEmptyArrays": keep}))
        group = {"_id": self.expr()}
        for name in "abc"[: data.below(4)]:
            op = list(aggregate._ACCUMULATORS)[data.below(len(aggregate._ACCUMULATORS))]
            group[name] = {op: {} if op == "$count" else self.expr()}
        return [*stages, ("$group", group)]

    def words(self) -> tuple[tuple[str, ...], str, str | None]:
        data = self._data
        by = tuple(self.path() for _ in range(data.below(3)))
        word = WORDS[data.below(len(WORDS))]
        return by, word, None if word == "count" else self.path()


class Records:
    """Stands for what a query finds."""

    def __init__(self, raws: list[bytes], grouping: bool) -> None:
        self._raws = raws
        self._grouping = grouping
        #: Whether a grouper has answered.
        self.answered = False

    def _reading(self, kind: str, reads: Any, timeout: Any = None) -> tuple[Any, Records]:
        return nullcontext(Budget(60, 2**30)), self

    def _given(self, grouper: Any) -> bool:
        self.answered = self._grouping and grouper.take(self._raws) and grouper.finish()
        return self.answered

    def _resume(self) -> Iterator[dict[str, Any]]:
        return map(python_decode_record, self._raws)


def staged(records: Records, stages: list[tuple[str, Any]]) -> list[dict[str, Any]]:
    budget = Budget(60, 2**30)
    compiled = aggregate.compile_stages(stages, Config(), budget, lambda *_: [])
    if compiled.grouping is not None:
        docs = compiled.grouping.run(records._given, budget)
        if docs is not None:
            return list(docs)
    docs = records._resume()
    for _, stage in compiled.run:
        docs = stage(docs)
    return list(docs)


def worded(records: Records, by: tuple[str, ...], word: str, field: str | None) -> Any:
    if by:
        return selection.Groups(records, by)._answers(word, field)  # type: ignore[arg-type]
    return selection.Selection._answer(records, word, field or "a")  # type: ignore[arg-type]


def same(a: Any, b: Any) -> bool:
    """The same values of the same types, in the same order; one NaN is as good as
    another."""
    if type(a) is not type(b):
        return False
    if isinstance(a, float):
        return (a != a and b != b) or struct.pack("<d", a) == struct.pack("<d", b)
    if isinstance(a, Decimal):
        return bool(a.as_tuple() == b.as_tuple())
    if isinstance(a, dict):
        return same([*a], [*b]) and same([*a.values()], [*b.values()])
    if isinstance(a, (list, tuple)):
        return len(a) == len(b) and all(map(same, a, b, strict=True))
    return bool(a == b)


def agree(given: bytes) -> bool:
    """Whether both ways say the same about the query that ``given`` makes."""
    data = Input(given)
    raws = [data.piece(1000) for _ in range(1 + data.below(3))]
    paths: list[str] = []
    for raw in raws:
        with suppress(SenoritaError):
            paths += paths_in(python_decode_record(raw))
    maker = Maker(data, paths)
    query, ask = (maker.words(), worded) if data.below(3) == 0 else ((maker.stages(),), staged)
    records = Records(raws, True)
    try:
        said = ask(records, *query)
    except SenoritaError:
        return not records.answered  # Python refuses the query, or one of the records
    return not records.answered or same(said, ask(Records(raws, False), *query))
