"""Selections: some records of a collection, and what can be asked of them or
done to them in one word (M7 design, step 7b)::

    db.products.where(t"price < 200 and stock > 0").sort("-price").limit(10)
    db.orders.group("product").sum("pieces")
    db.products.where(t"stock == 0").delete()

They are a shorter way to what the methods of :class:`Collection` do. The same
code finds the records, and plans, limits, counts and logs it.
"""

from __future__ import annotations

import datetime as _dt
import math
import shutil
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from decimal import Decimal
from functools import partial
from itertools import product
from typing import TYPE_CHECKING, Any, NoReturn, Protocol, cast

from .._core import Grouper
from .._keys import encode_key
from .._query import (
    DESC,
    Condition,
    Literal,
    Only,
    Order,
    compiled_projection,
    normalize_sort,
)
from .._query.aggregate import MAX_GROUPS
from .._query.builder import Descending, Field, _operand
from .._query.limits import Budget, size_of
from .._query.paths import resolve, split_path
from .._query.text import Template, changes, condition, refuse_text
from .._query.totals import Total, exact_digits, is_number
from .._query.update import Steps
from ..errors import ResourceLimitExceeded, ValidationError, shown, types_of
from ._metrics import Timed
from ._table import table
from .cursor import Cursor, _count_arg, _positive_arg
from .records import Record

if TYPE_CHECKING:
    from .collection import Collection

__all__ = ["Groups", "Records", "Selection", "every_record", "steps_of"]

#: Values that stand for themselves in a filter: nothing in them could be read
#: as an operator.
_PLAIN = frozenset(
    {str, int, float, bool, type(None), bytes, Decimal, uuid.UUID, _dt.date, _dt.datetime}
)
#: What a condition may be. A dict is none: from outside, it could name any field.
_Condition = Template | Condition


# --- conditions and changes -------------------------------------------------------------------


def names_and_values(given: Mapping[str, Any]) -> dict[str, Any]:
    """The filter for ``where(name=value)``: every field has this value."""
    spec = {}
    for name, value in given.items():
        if not name or "." in name or "$" in name:
            split_path(name)  # where(**names) takes any text: no operators
        if type(value) not in _PLAIN:
            if isinstance(value, Template):
                raise ValidationError(
                    f"{name}= takes a value. A condition stands alone, without a name: "
                    f'where(t"{name} < {{limit}}")'
                )
            value = _operand(value)
        spec[name] = value
    return spec


def _checked(what: object) -> _Condition:
    """``what`` as given to ``where()``."""
    if isinstance(what, (Template, Condition)):
        return what
    if isinstance(what, str):
        raise refuse_text("a condition", 't"price < {limit}"')
    if isinstance(what, Field):
        raise ValidationError(f"{shown(str(what))} is a field. Compare it with a value")
    if isinstance(what, Mapping):
        raise ValidationError(
            "where() takes no dict. For fields and their values write "
            'where(city="Pune", age=30), and for everything else a t-string: '
            'where(t"age > {limit}"). (find() takes a filter as a dict.)'
        )
    raise ValidationError(
        'a condition is a t-string, such as t"price < {limit}", or a name with its value, such '
        f'as where(name="Desk lamp"). Got {types_of(what)}'
    )


def _spec_of(part: _Condition | dict[str, Any]) -> Mapping[str, Any]:
    if type(part) is dict:
        return part
    spec = (condition(part) if type(part) is Template else cast(Condition, part)).spec
    if len(spec) == 1:
        # t"name == {value}" asks for a record by its key as name=value does.
        [(name, value)] = spec.items()
        if type(value) is Literal and type(value.value) in _PLAIN:
            return {name: value.value}
    return spec


def _filter_of(parts: tuple[_Condition | dict[str, Any], ...]) -> Mapping[str, Any]:
    """All of ``parts`` as one filter."""
    if len(parts) == 1:
        return _spec_of(parts[0])
    return {"$and": [one for part in parts for one in Condition(_spec_of(part))._parts("$and")]}


def filter_of(what: _Condition | None, values: Mapping[str, Any]) -> Mapping[str, Any]:
    """The filter for ``get(what, **values)``: a condition, or values, or both."""
    if what is None:
        return names_and_values(values)
    return _filter_of((what, names_and_values(values)) if values else (what,))


def _tell_the_time(parts: tuple[object, ...]) -> bool:
    """Whether one of ``parts`` may have ``now()`` in it, which is another moment
    each time a selection is used."""
    for part in parts:
        if type(part) is Template:
            for text in part.strings:
                if "now" in text:
                    return True
            for given in part.interpolations:  # a condition can stand in braces
                if type(given.value) is Template and _tell_the_time((given.value,)):
                    return True
    return False


def steps_of(given: tuple[object, ...], values: Mapping[str, Any]) -> Steps:
    """What ``update(*given, **values)`` does, one step after another."""
    steps = Steps()
    for change in given:
        if isinstance(change, Template):
            steps += changes(change)
        elif isinstance(change, str):
            raise refuse_text("a change", 't"price *= {factor}"')
        elif isinstance(change, Mapping):
            raise ValidationError(
                "update() takes no dict. For fields and their new values write "
                "update(price=30, stock=5), or update(**values). (update_many() takes operators "
                "such as $set.)"
            )
        elif callable(change):
            raise ValidationError(
                "a function goes with the collection, in the line above it: "
                "@db.<collection>.update. After that, call the function itself with the condition"
            )
        else:
            raise ValidationError(
                'a change is a t-string, such as t"price *= {factor}", or a name with its new '
                f"value, such as update(price=30). Got {types_of(change)}"
            )
    if values:
        new = {}
        for name, value in values.items():
            split_path(name)
            if type(value) is Template:
                raise ValidationError(
                    f"{name}= takes a value. A change in a t-string stands alone, without a name: "
                    f'update(t"{name} += {{n}}")'
                )
            new[name] = _operand(value)
        steps.append({"$set": new})
    if not steps:
        raise ValidationError(
            'update() needs a change: update(price=30), or update(t"price *= {factor}")'
        )
    return steps


# --- what can be asked of some records --------------------------------------------------------


class _Memory:
    """What an operation keeps in memory, all groups together."""

    __slots__ = ("_budget", "_held")

    def __init__(self, budget: Budget) -> None:
        self._budget = budget
        self._held = 0

    def take(self, size: int, what: str) -> None:
        self._held += size
        if self._held > self._budget.memory:
            raise self._budget.out_of_memory(what)


class _Answer(Protocol):
    """Takes values one by one, and then says what they come to."""

    def add(self, value: Any) -> None: ...
    def answer(self) -> Any: ...


class _Count:
    __slots__ = ("_count",)

    def __init__(self) -> None:
        self._count = 0

    def add(self, value: Any) -> None:
        self._count += 1

    def answer(self) -> int:
        return self._count


class _Sum:
    __slots__ = ("_field", "_total", "_word")

    def __init__(self, word: str, field: str) -> None:
        self._word = word
        self._field = field
        self._total = Total()

    def add(self, value: Any) -> None:
        if value is None:
            return
        if not is_number(value):
            raise ValidationError(
                f"{self._word}() adds numbers, but {shown(self._field)} is of type "
                f"{type(value).__name__} in one of the records"
            )
        try:
            self._total.add(value)
        except ArithmeticError:
            raise self._out_of_range() from None

    def answer(self) -> Any:
        try:
            return self._total.sum() if self._word == "sum" else self._total.average()
        except ArithmeticError:
            raise self._out_of_range() from None

    def _out_of_range(self) -> ValidationError:
        return ValidationError(f"the {self._word} of {shown(self._field)} is out of range")


class _Least:
    """The least value, in the order in which ``sort()`` puts them."""

    __slots__ = ("_key", "_memory", "_value")
    _greatest = False

    def __init__(self, memory: _Memory) -> None:
        self._memory = memory
        self._key: bytes | None = None
        self._value: Any = None

    def add(self, value: Any) -> None:
        if value is None:
            return
        key = encode_key(value, "utc")
        old = self._key
        if old is None or (key > old if self._greatest else key < old):
            # Twice: the key, and the value it stands for.
            self._memory.take(
                2 * (len(key) - len(old or b"")), "max()" if self._greatest else "min()"
            )
            self._key, self._value = key, value

    def answer(self) -> Any:
        return self._value


class _Greatest(_Least):
    __slots__ = ()
    _greatest = True


class _Distinct:
    __slots__ = ("_memory", "_values")

    def __init__(self, memory: _Memory) -> None:
        self._memory = memory
        self._values: dict[bytes, Any] = {}

    def add(self, value: Any) -> None:
        key = encode_key(value, "utc")
        if key not in self._values:
            self._memory.take(2 * len(key), "distinct()")  # the key, and what it stands for
            self._values[key] = value

    def answer(self) -> list[Any]:
        return [self._values[key] for key in sorted(self._values)]


#: What each word answers with: made with the name of the field, and what the
#: operation keeps in memory.
_ANSWERS: dict[str, Callable[[str, _Memory], _Answer]] = {
    "count": lambda field, memory: _Count(),
    "sum": lambda field, memory: _Sum("sum", field),
    "average": lambda field, memory: _Sum("average", field),
    "min": lambda field, memory: _Least(memory),
    "max": lambda field, memory: _Greatest(memory),
    "distinct": lambda field, memory: _Distinct(memory),
}


def _quickly(
    records: Cursor,
    by: tuple[tuple[str, ...], ...],
    word: str,
    value: tuple[str, ...] | None,
    budget: Budget,
) -> dict[Any, Any] | None:
    """What ``word`` says about the field ``value`` in each group, found out without
    decoding the records (M7 design, step 10). ``None``: they have something that only
    the code here knows, which is also the one that raises errors about them."""
    grouper = Grouper.words(
        list(by),
        word,
        value,
        most=MAX_GROUPS,
        memory=budget.memory,
        digits=exact_digits(),
    )
    if records._given(grouper):
        return grouper.answers()
    if grouper.over == "groups":
        raise _too_many_groups()
    if grouper.over == "memory":
        raise budget.out_of_memory("group()" if by else f"{word}()")
    return None


def _too_many_groups() -> ResourceLimitExceeded:
    return ResourceLimitExceeded(f"group() found more than {MAX_GROUPS} groups")


def _values(doc: Mapping[str, Any], parts: tuple[str, ...]) -> list[Any]:
    """What a record has in a field. A list counts for each of its elements."""
    if len(parts) == 1:
        [name] = parts
        if name not in doc:
            return []
        value = doc[name]
        return value if type(value) is list else [value]
    found: list[Any] = []
    for value in resolve(doc, parts):
        if isinstance(value, list):
            found += value
        else:
            found.append(value)
    return found


class Records:
    """What a collection and a :class:`Selection` of its records have in common:
    ``db.products.count()`` is about every record, and
    ``db.products.where(...).count()`` about those that match."""

    __slots__ = ()

    def _selected(self) -> Selection:
        """These records, to read."""
        raise NotImplementedError

    def _copy(self) -> Selection:
        """The same as a new selection, to change."""
        raise NotImplementedError

    # --- which records ----------------------------------------------------------------

    def where(self, /, *conditions: Template | Condition, **values: Any) -> Selection:
        """The records that match: ``where(t"price < {limit} and stock > 0")``, or
        ``where(name="Desk lamp")`` for fields with their values.

        A condition is Python in a t-string: the text names fields, and what
        stands in braces is a value. (Conditions made with ``F`` work as well.)
        If there are several, a record has to meet all of them. Nothing is read
        before the selection is used.
        """
        found = self._copy()
        parts = found._parts
        for one in conditions:
            parts += (one if type(one) is Template else _checked(one),)
        if values:
            parts += (names_and_values(values),)
        if parts is not found._parts:
            found._parts = parts
            found._filter = _filter_of(parts)  # also finds the mistakes in it
            if _tell_the_time(parts):
                found._filter = partial(_filter_of, parts)
            found._changeable = True
        return found

    def all(self) -> Selection:
        """Every record. Reading does not need it: ``db.products.count()`` is
        enough. ``update()`` and ``delete()`` do, so that a forgotten ``where()``
        cannot change everything: ``db.products.all().delete()``."""
        found = self._copy()
        found._changeable = True
        return found

    def sort(self, /, *fields: str | Field | Descending) -> Selection:
        """In the order of a field: ``sort("price")``, or ``sort("-price")`` for the
        highest first. With several, ``sort("city", "-age")``, the later ones
        decide where the earlier ones are equal."""
        order: list[Any] = []
        for field in fields:
            if isinstance(field, str):
                order.append((field[1:], DESC) if field.startswith("-") else field)
            elif isinstance(field, (Field, Descending)):
                order.append(field)
            else:
                order.clear()
                break
        if not order:
            raise ValidationError(
                'sort() takes names of fields: sort("price"), or sort("-price") for the highest '
                'first, and sort("city", "-age") for several'
            )
        found = self._copy()
        found._order = normalize_sort(order)
        return found

    def limit(self, count: int) -> Selection:
        """At most ``count`` records."""
        found = self._copy()
        found._limit = _count_arg("limit", count)
        return found

    def skip(self, count: int) -> Selection:
        """Without the first ``count`` records."""
        found = self._copy()
        found._skip = _count_arg("skip", count)
        return found

    def only(self, /, *fields: str) -> Selection:
        """Records with nothing but these fields: ``only("name", "price")``. The
        rest is not even read into Python, which is faster with big records."""
        if not fields or not all(isinstance(field, str) for field in fields):
            raise ValidationError('only() takes names of fields: only("name", "price")')
        found = self._copy()
        found._only = Only(fields)
        compiled_projection(found._only)  # finds the mistakes in it
        return found

    # --- the records ------------------------------------------------------------------

    def __iter__(self) -> Iterator[Record]:
        return cast("Iterator[Record]", self._selected()._cursor()._each())

    def __bool__(self) -> bool:
        return self.first() is not None

    def __contains__(self, key: object) -> NoReturn:
        # Without this, Python would compare it with every record.
        raise TypeError(
            "to ask whether there is a record, write: if db.<collection>.get(key), or "
            "if db.<collection>.where(...)"
        )

    def first(self) -> Record | None:
        """The first record, or ``None`` if there is none."""
        found = self._selected()
        if found._limit == 0:
            return None
        record: Record | None = found._collection._find_one(
            found._spec(), found._only, found._order, found._skip, None, None, "record"
        )
        return record

    def show(self, count: int = 20) -> None:
        """Print the first ``count`` records as a table, and how many more there
        are."""
        count = _positive_arg("count", count)
        found = self._selected()
        most = count + 1 if found._limit is None else min(count + 1, found._limit)
        records = list(found.limit(most))
        # There is one more at least, also if some were deleted in the meantime.
        more = max(found._count() - count, 1) if len(records) > count else 0
        lines = table(records[:count], shutil.get_terminal_size((120, 24)).columns)
        if more:
            end = f"... and {more:,} more"
        else:
            end = {0: "no records", 1: "1 record"}.get(len(records), f"{len(records)} records")
        print("\n".join([*lines, "", end] if lines else [end]))

    # --- numbers ----------------------------------------------------------------------

    def count(self) -> int:
        """How many records there are."""
        return self._selected()._count()

    def sum(self, field: str) -> Any:
        """The sum of the numbers in ``field``, 0 if there are none. A record
        without the field does not count, a list counts for each of its elements,
        and anything else that is no number is an error."""
        return self._selected()._answer("sum", field)

    def average(self, field: str) -> Any:
        """The average of the numbers in ``field``, or ``None`` if there are none
        (see :meth:`sum`)."""
        return self._selected()._answer("average", field)

    def min(self, field: str) -> Any:
        """The least value of ``field``, the first in the order of :meth:`sort`, or
        ``None`` if no record has one. A list counts for each of its elements."""
        return self._selected()._answer("min", field)

    def max(self, field: str) -> Any:
        """The greatest value of ``field``, or ``None`` if no record has one (see
        :meth:`min`)."""
        return self._selected()._answer("max", field)

    def distinct(self, field: str) -> list[Any]:
        """The different values of ``field``, in order. A list counts for each of
        its elements."""
        found: list[Any] = self._selected()._answer("distinct", field, "distinct")
        return found

    def group(self, /, *fields: str) -> Groups:
        """The records by the value of a field, to count or add up each group:
        ``db.orders.group("product").sum("pieces")`` is a dict from each product to
        the sum of its pieces.

        With several fields, the keys are tuples. A record with a list in the
        field is in the group of each of its elements. One that has no value there
        is in the group ``None``. Values that are the same for a dict, such as 1, 1.0
        and ``True``, are one group; with ``$group`` in :meth:`Collection.aggregate`,
        ``True`` has its own.
        """
        if not fields or not all(isinstance(field, str) for field in fields):
            raise ValidationError('group() takes names of fields: group("product").count()')
        return Groups(self._selected(), fields)


class Selection(Records):
    """Some records of a collection: what :meth:`Collection.where` gives.

    It reads nothing before it is used, and can be used again, each time on the
    records as they are then::

        cheap = db.products.where(t"price < 100").sort("price")
        for product in cheap.limit(10):
            print(product.name, product.price)
        print(cheap.count())

    ``where()``, ``sort()``, ``limit()``, ``skip()`` and ``only()`` give a new
    selection each, and it does not matter in which order they are written: first
    come the conditions, then the order, then ``skip()`` and ``limit()``. All other
    words are about the records that are left. ``if selection:`` asks whether
    there is any.
    """

    __slots__ = (
        "_changeable",
        "_collection",
        "_filter",
        "_limit",
        "_only",
        "_order",
        "_parts",
        "_skip",
    )

    def __init__(
        self,
        collection: Collection,
        parts: tuple[_Condition | dict[str, Any], ...] = (),
        filter: Any = None,
        order: Order | None = None,
        skip: int = 0,
        limit: int | None = None,
        only: Only | None = None,
        changeable: bool = False,
    ) -> None:
        self._collection = collection
        #: What ``where()`` got.
        self._parts = parts
        #: The same as a filter. A function if it is another one each time.
        self._filter = filter
        self._order = order
        self._skip = skip
        #: ``None``: no limit. 0: no records.
        self._limit = limit
        self._only = only
        #: It has a condition, or ``all()`` said that every record is meant.
        self._changeable = changeable

    def _copy(self) -> Selection:
        return Selection(
            self._collection,
            self._parts,
            self._filter,
            self._order,
            self._skip,
            self._limit,
            self._only,
            self._changeable,
        )

    def _on(self, collection: Collection) -> Selection:
        """The same on another handle of the collection."""
        twin = self._copy()
        twin._collection = collection
        return twin

    def _selected(self) -> Selection:
        return self

    def __repr__(self) -> str:
        return f"<Selection of {self._collection.full_name}>"

    # --- changes ----------------------------------------------------------------------

    def update(self, /, *changes: Template, **values: Any) -> int:
        """Change these records, all of them in one commit, and return how many
        they are: ``update(price=30)`` for new values, or
        ``update(t"price *= {factor}; tags.append('sale')")``.

        A change is Python in a t-string: the text names fields, and what stands
        in braces is a value. If there are several, each record gets them one
        after another, the new values last. A record that would not change is
        left alone, and counted.
        """
        steps = steps_of(changes, values)
        if not self._changeable:
            raise every_record(self._collection, "change", "update(...)")
        if self._limit == 0:
            return 0
        filter = self._spec()
        return self._collection._update(
            {} if filter is None else filter,
            steps,
            many=True,
            upsert=False,
            sort=self._order,
            timeout=None,
            returning=False,
            skip=self._skip,
            limit=self._limit,
        ).matched

    def delete(self) -> int:
        """Delete these records, all of them in one commit, and return how many
        they were."""
        if not self._changeable:
            raise every_record(self._collection, "delete", "delete()")
        if self._limit == 0:
            return 0
        filter = self._spec()
        deleted, _ = self._collection._delete(
            {} if filter is None else filter,
            many=True,
            sort=self._order,
            timeout=None,
            skip=self._skip,
            limit=self._limit,
        )
        return deleted

    # --- internals --------------------------------------------------------------------

    def _spec(self) -> Mapping[str, Any] | None:
        """The filter, now."""
        found = self._filter
        return found() if callable(found) else found  # type: ignore[no-any-return]

    def _cursor(self) -> Cursor:
        """For who reads the records: each is a :class:`Record`."""
        coll = self._collection
        return self._limited(
            Cursor(
                coll,
                self._spec(),
                self._only,
                sort=self._order,
                skip=self._skip,
                limit=self._limit or 0,
                budget=coll._budget(None),
                shape="record",
            )
        )

    def _reading(
        self, kind: str, reads: Iterable[str], timeout: float | str | None = None
    ) -> tuple[Timed, Cursor]:
        """For an operation on all of these records: its clock, and the records as
        plain dicts, with the fields ``reads``."""
        coll = self._collection
        budget = coll._budget(timeout)
        # If it takes all of them, their order makes no difference.
        some = self._skip or self._limit is not None
        cursor = Cursor(
            coll,
            self._spec(),
            sort=self._order if some else None,
            skip=self._skip,
            limit=self._limit or 0,
            budget=budget,
            running=True,
            reads=frozenset(reads),
        )
        return Timed(coll, kind, budget, filter=cursor._filter), self._limited(cursor)

    def _limited(self, cursor: Cursor) -> Cursor:
        if self._limit == 0:  # no records. To a cursor, 0 means that there is no limit
            cursor.close()
        return cursor

    def _count(self) -> int:
        if self._limit == 0:
            return 0
        if not self._skip and self._limit is None:
            return self._collection.count(self._spec())
        clock, records = self._reading("count", ())
        with clock:
            return records._count()

    def _answer(
        self,
        word: str,
        field: str,
        kind: str = "aggregate",
        timeout: float | str | None = None,
    ) -> Any:
        """What ``word`` says about all values of ``field``."""
        parts = split_path(field)
        clock, records = self._reading(kind, parts[:1], timeout)
        with clock as budget:
            answer = _ANSWERS[word](field, _Memory(budget))
            answers = _quickly(records, (), word, parts, budget)
            if answers is not None:
                return answers[()] if answers else answer.answer()
            add = answer.add
            for doc in records._resume():
                for value in _values(doc, parts):
                    add(value)
            return answer.answer()


def every_record(collection: Collection, what: str, call: str) -> ValidationError:
    """The error for a change without a condition."""
    name = f"db.{collection.name}"
    return ValidationError(
        f"this would {what} every record of {collection.name}. Say which ones with "
        f"{name}.where(...).{call}, or {name}.all().{call} if you mean every one"
    )


class Groups:
    """Records by the value of a field: what ``group()`` gives. Each word answers
    with a dict, from the value to what it comes to in its group, in the order of
    the values::

        db.orders.group("product").sum("pieces")  # {"Desk lamp": 5, "Mug": 12}
        db.orders.group("city", "product").count()  # {("Pune", "Mug"): 3, ...}
    """

    __slots__ = ("_fields", "_selection")

    def __init__(self, selection: Selection, fields: tuple[str, ...]) -> None:
        self._selection = selection
        self._fields = tuple(split_path(field) for field in fields)

    def _on(self, collection: Collection) -> Groups:
        """The same on another handle of the collection."""
        twin = Groups(self._selection._on(collection), ())
        twin._fields = self._fields
        return twin

    def __repr__(self) -> str:
        names = ", ".join(shown(".".join(parts)) for parts in self._fields)
        return f"<Groups of {self._selection._collection.full_name} by {names}>"

    def count(self) -> dict[Any, int]:
        """How many records each group has."""
        return self._answers("count", None)

    def sum(self, field: str) -> dict[Any, Any]:
        """The sum of the numbers in ``field`` (see :meth:`Selection.sum`)."""
        return self._answers("sum", field)

    def average(self, field: str) -> dict[Any, Any]:
        """The average of the numbers in ``field`` (see
        :meth:`Selection.average`)."""
        return self._answers("average", field)

    def min(self, field: str) -> dict[Any, Any]:
        """The least value of ``field`` (see :meth:`Selection.min`)."""
        return self._answers("min", field)

    def max(self, field: str) -> dict[Any, Any]:
        """The greatest value of ``field`` (see :meth:`Selection.max`)."""
        return self._answers("max", field)

    def distinct(self, field: str) -> dict[Any, list[Any]]:
        """The different values of ``field`` (see :meth:`Selection.distinct`)."""
        return self._answers("distinct", field)

    def _answers(self, word: str, field: str | None) -> dict[Any, Any]:
        parts = () if field is None else split_path(field)
        reads = {path[0] for path in self._fields} | set(parts[:1])
        clock, records = self._selection._reading("aggregate", reads)
        groups: dict[Any, _Answer] = {}
        with clock as budget:
            answers = _quickly(records, self._fields, word, parts or None, budget)
            if answers is not None:
                return answers
            make, memory = _ANSWERS[word], _Memory(budget)
            for doc in records._resume():
                values = _values(doc, parts) if parts else (None,)
                for key in self._keys(doc):
                    group = groups.get(key)
                    if group is None:
                        if len(groups) >= MAX_GROUPS:
                            raise _too_many_groups()
                        memory.take(2 * size_of(key) + 9, "group()")
                        group = groups[key] = make(field or "", memory)
                    for value in values:
                        group.add(value)
            in_order = sorted(groups, key=lambda key: encode_key(key, "utc"))
            return {key: groups[key].answer() for key in in_order}

    def _keys(self, doc: Mapping[str, Any]) -> Iterable[Any]:
        """The groups that a record belongs to."""
        if len(self._fields) == 1:
            return self._of_one(doc, self._fields[0])
        return product(*(self._of_one(doc, parts) for parts in self._fields))

    def _of_one(self, doc: Mapping[str, Any], parts: tuple[str, ...]) -> Iterable[Any]:
        """The groups that a record belongs to by one field, each once."""
        values = _values(doc, parts)
        if not values:
            return (None,)
        if len(values) == 1:
            return (_group_key(values[0], parts),)
        return dict.fromkeys(_group_key(value, parts) for value in values)


def _group_key(value: Any, parts: tuple[str, ...]) -> Any:
    """``value`` as the name of a group: a key of a dict."""
    if isinstance(value, (dict, list)):
        name = ".".join(parts)
        example = ""
        if isinstance(value, dict) and value:
            example = f", such as group({shown(f'{name}.{next(iter(value))}')})"
        raise ValidationError(
            f"group() needs a field with single values, but {shown(name)} is of type "
            f"{type(value).__name__} in one of the records. Name a field inside it{example}"
        )
    if (isinstance(value, float) and value != value) or (
        isinstance(value, Decimal) and value.is_nan()
    ):
        return math.nan  # "not a number" is not equal to itself, and is one group all the same
    return value
