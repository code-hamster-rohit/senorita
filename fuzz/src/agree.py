"""The Python side of the fuzz targets ``group`` and ``entries`` (M7 design, step 10).
``extension.rs`` runs it in the target's interpreter, with the classes that are compiled
into the target. What they find in stored records is what the code in Python says about
the decoded ones, or they leave it to that code.

``group``: the input is some records as they are stored, and a query, made from the rest
of it: a ``$group``, after an ``$unwind`` or not, or one of the words
(``group("a").sum("b")``). It is asked twice: with the grouper, and in Python alone.

``entries``: the input is some fields, each with a direction, and a record. They ask for
its entries in an index on these fields, and for its place in a sort by them.
"""

from __future__ import annotations

import struct
from collections.abc import Iterator
from contextlib import nullcontext, suppress
from decimal import Decimal
from typing import Any

from senorita import SenoritaError
from senorita._client import selection
from senorita._client._indexes import IndexSpec, index_keys
from senorita._codec import python_decode_record
from senorita._config import Config
from senorita._query import aggregate
from senorita._query.limits import Budget
from senorita._query.shape import compile_sort, normalize_sort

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
MUCH = 2**30

IndexKeys: Any = None
Sorter: Any = None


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

    def rest(self) -> bytes:
        return self._data[self._at :]


def use(grouper: Any, index_keys: Any, sorter: Any) -> None:
    """From now on, these are the classes to use."""
    global IndexKeys, Sorter
    for module in (aggregate, selection):
        module.Grouper = grouper  # type: ignore[attr-defined]
    IndexKeys, Sorter = index_keys, sorter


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
        return nullcontext(Budget(60, MUCH)), self

    def _given(self, grouper: Any) -> bool:
        self.answered = self._grouping and grouper.take(self._raws) and grouper.finish()
        return self.answered

    def _flow(self) -> Iterator[dict[str, Any]]:
        return map(python_decode_record, self._raws)


def staged(records: Records, stages: list[tuple[str, Any]]) -> list[dict[str, Any]]:
    budget = Budget(60, MUCH)
    compiled = aggregate.compile_stages(stages, Config(), budget, lambda *_: [])
    if compiled.grouping is not None:
        docs = compiled.grouping.run(records._given, budget)
        if docs is not None:
            return list(docs)
    docs = records._flow()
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


def group(given: bytes) -> bool:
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


def entries(given: bytes) -> bool:
    """Whether the record in ``given`` has the same entries and the same place for both."""
    data = Input(given)
    raw = data.piece(4000)
    record = None
    with suppress(SenoritaError):
        record = python_decode_record(raw)
    maker = Maker(data, [*paths_in(record)])
    fields = tuple((maker.path(), 1 - 2 * data.below(2)) for _ in range(1 + data.below(3)))
    unique, pk = bool(data.below(2)), b"\x02"
    try:
        order = normalize_sort([*fields])
    except SenoritaError:
        return True  # there is no such index, and no such sort
    found = IndexKeys(fields, unique).change(pk, None, raw)
    if record is None:
        return found is None and not Sorter(order, None, MUCH).take(pk, raw)
    try:
        keys, several, texts = index_keys(IndexSpec("x", fields, unique, tree=5), record, pk)
    except SenoritaError:  # two of the fields have lists
        alike = found is None
    else:
        alike = found in (None, ([], sorted(keys), several, texts))
    return alike and in_place(order, raw, b"".join(compile_sort(order)(record)))


def in_place(order: Any, raw: bytes, place: bytes) -> bool:
    """Whether a ``Sorter`` has this ``place`` for a record, too: another one at the same
    place is before it or after it, as their primary keys are."""
    after = []
    for pk in (b"\x01", b"\x03"):
        sorter = Sorter(order, None, MUCH, place + b"\x02")
        if not sorter.take(pk, raw):
            return True  # it asks Python
        sorter.finish(0)
        after.append(bool(sorter.rows(1)))
    return after == [False, True]
