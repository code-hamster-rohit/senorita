"""Records as the short words give them (M7 design, step 7b): dicts whose fields
are attributes, too.

What a query returns is a copy of what is stored. A change to it would be lost
without a word, so a :class:`Record` refuses every change, also in the dicts and
lists inside it, and says how to change the stored one.
"""

from __future__ import annotations

import keyword
from collections.abc import Iterable, Mapping
from typing import Any, NoReturn

from .._query.update import own_copy
from ..errors import shown

__all__ = ["Draft", "Record", "RecordList", "RecordPart", "plain"]

_BY_FUNCTION = "a function with @db.<collection>.update above it"


def _would_be_lost(way: str) -> str:
    return (
        "this is a copy of what is stored, so the change would be lost. Use "
        f"where(...).{way}, or {_BY_FUNCTION}. (copy() makes a dict of your own.)"
    )


def _fixed(value: Any) -> Any:
    """``value``, of a record that was just decoded, as a part of a Record."""
    kind = type(value)
    if kind is dict:
        return RecordPart(value)
    if kind is list:
        return RecordList(value)
    return value


class Record(dict[str, Any]):
    """A record as :meth:`Collection.get`, :meth:`Collection.where` and the other
    short words give it: a dict whose fields are attributes, too. ``lamp.price``
    is ``lamp["price"]``, and ``user.address.city`` works as well. (A field that
    is named like a method of dicts, such as ``items``, needs the brackets.)

    It is a copy of what is stored. A change to it would be lost, so it refuses
    every change, also in the lists and dicts inside it. To change the record that
    is stored, use ``where(...).update(...)``. ``copy()`` makes a plain dict, to do
    with as you like.
    """

    __slots__ = ()

    def __init__(
        self, fields: Mapping[str, Any] | Iterable[tuple[str, Any]] = (), /, **more: Any
    ) -> None:
        super().__init__(fields, **more)
        for name, value in self.items():
            fixed = _fixed(value)
            if fixed is not value:
                super().__setitem__(name, fixed)  # the name is there, so the size stays

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError:
            # Python adds what may have been meant, from dir().
            message = f"this record has no field {shown(name)}"
            raise AttributeError(message, name=name, obj=self) from None

    def __dir__(self) -> list[str]:
        return [*super().__dir__(), *self]

    # --- changes ----------------------------------------------------------------------

    def _new_value(self, name: object) -> str:
        """How to give the stored record's field ``name`` another value."""
        if isinstance(name, str) and name.isidentifier() and not keyword.iskeyword(name):
            return f"update({name}=...)"
        return "update(**{name: value})"

    def _without(self, name: object) -> str:
        """How to take the field ``name`` out of the stored record."""
        if isinstance(name, str) and name.isidentifier() and not keyword.iskeyword(name):
            return f'update(t"del {name}")'
        return "update(...)"

    def __setattr__(self, name: str, value: object) -> NoReturn:
        raise AttributeError(_would_be_lost(self._new_value(name)))

    def __delattr__(self, name: str) -> NoReturn:
        raise AttributeError(_would_be_lost(self._without(name)))

    def __setitem__(self, name: str, value: object) -> NoReturn:
        raise TypeError(_would_be_lost(self._new_value(name)))

    def __delitem__(self, name: str) -> NoReturn:
        raise TypeError(_would_be_lost(self._without(name)))

    def _refuse(self, /, *_: object, **__: object) -> NoReturn:
        raise TypeError(_would_be_lost("update(...)"))

    # --- copies -----------------------------------------------------------------------

    def copy(self) -> dict[str, Any]:
        """A plain dict with the same fields, to change as you like, and so are
        the dicts and lists in it."""
        copied: dict[str, Any] = own_copy(self)
        return copied

    def __copy__(self) -> dict[str, Any]:
        return self.copy()

    def __deepcopy__(self, memo: object) -> dict[str, Any]:
        return self.copy()

    def __reduce__(self) -> tuple[Any, ...]:
        return Record, (self.copy(),)

    def __reduce_ex__(self, protocol: object) -> tuple[Any, ...]:
        return self.__reduce__()


# Pickles name the class by the place where users find it.
Record.__module__ = "senorita"


class RecordPart(Record):
    """A dict inside a record."""

    __slots__ = ()

    def _new_value(self, name: object) -> str:
        if isinstance(name, str) and name.isidentifier() and not keyword.iskeyword(name):
            return f'update(t"<field>.{name} = {{value}}")'
        return "update(...)"

    def _without(self, name: object) -> str:
        if isinstance(name, str) and name.isidentifier() and not keyword.iskeyword(name):
            return f'update(t"del <field>.{name}")'
        return "update(...)"


class RecordList(list[Any]):
    """A list inside a record."""

    __slots__ = ()

    def __init__(self, values: Iterable[Any] = (), /) -> None:
        super().__init__(map(_fixed, values))

    def _refuse(self, /, *_: object, **__: object) -> NoReturn:
        raise TypeError(_would_be_lost('update(...), such as t"<field>.append({value})"'))

    def copy(self) -> list[Any]:
        """A plain list with the same elements, to change as you like."""
        copied: list[Any] = own_copy(self)
        return copied

    def __copy__(self) -> list[Any]:
        return self.copy()

    def __deepcopy__(self, memo: object) -> list[Any]:
        return self.copy()

    def __reduce__(self) -> tuple[Any, ...]:
        return RecordList, (self.copy(),)

    def __reduce_ex__(self, protocol: object) -> tuple[Any, ...]:
        return self.__reduce__()


# --- records that can be changed ----------------------------------------------------------

_METHODS = frozenset(dir(dict))


def _open(value: Any) -> Any:
    """``value`` as a part of a Draft."""
    kind = type(value)
    if kind is dict:
        return Draft(value)
    if kind is list and any(type(item) in (dict, list) for item in value):
        return [_open(item) for item in value]
    return value


def plain(value: Any) -> Any:
    """``value`` without the Drafts in it, as the encoder likes it best."""
    kind = type(value)
    if kind is Draft:
        made = dict(value)
        for name, item in made.items():
            if type(item) in (Draft, list):
                made[name] = plain(item)
        return made
    if kind is list and any(type(item) in (Draft, list) for item in value):
        return [plain(item) for item in value]
    return value


class Draft(dict[str, Any]):
    """The record that a function below ``@db.<collection>.update`` gets: a dict
    whose fields are attributes, too, and which it can change as it likes. What it
    has changed is stored when it returns."""

    __slots__ = ()

    def __init__(self, fields: Mapping[str, Any]) -> None:
        super().__init__(fields)
        for name, value in self.items():
            if type(value) in (dict, list):
                super().__setitem__(name, _open(value))  # the name is there already

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError:
            raise self._has_no(name) from None

    def _has_no(self, name: str) -> AttributeError:
        # Python adds what may have been meant, from dir().
        return AttributeError(f"this record has no field {shown(name)}", name=name, obj=self)

    def __dir__(self) -> list[str]:
        return [*super().__dir__(), *self]

    def __setattr__(self, name: str, value: Any) -> None:
        if name in _METHODS:
            raise AttributeError(
                f"every dict has a method {shown(name)}, so a field of this name needs brackets: "
                f"record[{shown(name)}] = ..."
            )
        self[name] = value

    def __delattr__(self, name: str) -> None:
        try:
            del self[name]
        except KeyError:
            raise self._has_no(name) from None

    def __setitem__(self, name: str, value: Any) -> None:
        super().__setitem__(name, _open(value))

    def setdefault(self, name: str, default: Any = None, /) -> Any:
        if name not in self:
            self[name] = default
        return self[name]

    def update(self, /, *fields: Any, **more: Any) -> None:
        for name, value in dict(*fields, **more).items():
            self[name] = value

    def __ior__(self, fields: Any) -> Draft:  # type: ignore[override,misc]
        self.update(fields)
        return self

    def copy(self) -> dict[str, Any]:
        """A plain dict with the same fields. Changing it changes nothing here."""
        copied: dict[str, Any] = own_copy(self)
        return copied


for _name in ("clear", "pop", "popitem", "setdefault", "update", "__ior__"):
    setattr(Record, _name, Record._refuse)
for _name in (
    "__delitem__",
    "__iadd__",
    "__imul__",
    "__setitem__",
    "append",
    "clear",
    "extend",
    "insert",
    "pop",
    "remove",
    "reverse",
    "sort",
):
    setattr(RecordList, _name, RecordList._refuse)
