"""Records as the short words give them (M7 design, step 7b): dicts whose fields
are attributes, too.

What a query returns is a copy of what is stored. A change to it would be lost
without a word, so a :class:`Record` refuses every change, also in the dicts and
lists inside it, and says how to change the stored one.
"""

from __future__ import annotations

import keyword
from collections.abc import Callable, Iterable, Mapping
from typing import Any, NoReturn

from .._core import Decoder, FieldsAsAttributes, use_classes
from .._query.update import check_depth, own_copy
from ..errors import shown

__all__ = ["Draft", "Record", "RecordList", "RecordPart", "read_draft", "read_record"]

_BY_FUNCTION = "a function with @db.<collection>.update above it"


def _would_be_lost(way: str) -> str:
    return (
        "this is a copy of what is stored, so the change would be lost. Use "
        f"where(...).{way}, or {_BY_FUNCTION}. (copy() makes a dict of your own.)"
    )


def _has_no_field(record: Any, name: str) -> AttributeError:
    # Python adds what may have been meant, from dir().
    return AttributeError(f"this record has no field {shown(name)}", name=name, obj=record)


def _fixed(value: Any) -> Any:
    """``value`` as a part of a Record."""
    kind = type(value)
    if kind is dict:
        return RecordPart(value)
    if kind is list:
        return RecordList(value)
    return value


class Record(FieldsAsAttributes):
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


#: Dicts and lists that the parts of a Draft are made of. (Those of a stored record
#: refuse changes, and the ones in a Draft are there to be changed.)
_DICTS = frozenset({dict, Record, RecordPart})
_INSIDE = _DICTS | {list, RecordList}


def _open(value: Any, depth: int = 1) -> Any:
    """``value`` as a part of a Draft."""
    kind = type(value)
    if kind in _DICTS:
        check_depth(depth)
        draft = Draft.__new__(Draft)  # its __init__ would go through the parts again
        dict.update(draft, {name: _open(item, depth + 1) for name, item in value.items()})
        return draft
    if kind is RecordList or (kind is list and any(type(item) in _INSIDE for item in value)):
        check_depth(depth)
        return [_open(item, depth + 1) for item in value]
    return value


class Draft(FieldsAsAttributes):
    """The record that a function below ``@db.<collection>.update`` gets: a dict
    whose fields are attributes, too, and which it can change as it likes. What it
    has changed is stored when it returns."""

    __slots__ = ()

    def __init__(self, fields: Mapping[str, Any]) -> None:
        super().__init__(fields)
        for name, value in self.items():
            if type(value) in _INSIDE:
                super().__setitem__(name, _open(value))  # the name is there already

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
            raise _has_no_field(self, name) from None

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

# Rust makes them when it decodes a record, faster than their own __init__ does it.
use_classes(Record, RecordPart, Draft, RecordList, _has_no_field)

#: A stored record as a :class:`Record`, and as a :class:`Draft`.
read_record: Callable[[bytes], Record] = Decoder(shape="record").decode
read_draft: Callable[[bytes], Draft] = Decoder(shape="draft").decode
