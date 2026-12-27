"""Projection and sort specifications."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any, NamedTuple

from .._keys import encode_key, invert
from ..errors import ValidationError, shown, types_of
from .builder import Descending, Field
from .paths import DICT, resolve, split_path

__all__ = [
    "ASC",
    "DESC",
    "Only",
    "Order",
    "Projection",
    "Projector",
    "SortKey",
    "compile_projection",
    "compile_sort",
    "compiled_projection",
]

ASC = 1
DESC = -1

Projector = Callable[[dict[str, Any]], dict[str, Any]]
SortKey = Callable[[Mapping[str, Any]], tuple[bytes, ...]]


# --- projection ---------------------------------------------------------------


class Only(tuple[str, ...]):
    """A projection that keeps the named fields and no other: the key, too, only
    if it is one of them."""

    __slots__ = ()


def compile_projection(
    spec: Mapping[str, Any] | Sequence[str] | None, key: str = "_id"
) -> Projector | None:
    """``{"name": 1, "price": 1}`` keeps fields; ``{"secret": 0}`` drops them.

    ``key``, the field that identifies a record of the collection, is kept
    unless ``{"_id": 0}``, and ``{"_id": 1}`` keeps only that. A list of names
    means inclusion, also an empty one. Inclusion and exclusion cannot be mixed
    (except for ``key``).
    """
    parsed = _parse_projection(spec, key)
    if parsed is None:
        return None
    keep_key, flags = parsed
    modes = set(flags.values())
    tree = _path_tree(flags)
    if not flags:
        if keep_key:
            return lambda doc: {k: v for k, v in doc.items() if k == key}
        return lambda doc: {k: v for k, v in doc.items() if k != key}
    if modes == {True}:

        def include(doc: dict[str, Any]) -> dict[str, Any]:
            out: dict[str, Any] = _include(doc, tree)
            if keep_key and key in doc:
                out = {key: doc[key], **out}
            return out

        return include

    def exclude(doc: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = _exclude(doc, tree)
        if not keep_key:
            out.pop(key, None)
        return out

    return exclude


class Projection(NamedTuple):
    """A projection, compiled for the records of a collection."""

    #: Makes of a record what the projection says.
    project: Projector
    #: The top-level fields that it looks at (M6 design, step 8): it keeps only those,
    #: or with ``keep`` false, all but those. A record decoded with only its fields
    #: projects as the whole record does.
    names: frozenset[str]
    keep: bool
    #: That is all it does: a record with only its fields is what it makes.
    flat: bool


#: Projections compiled before, by their exact spec (``_projection_key``):
#: the same projection comes with every call of an endpoint.
_compiled: dict[tuple[Any, ...], Projection | None] = {}
#: Projections kept. When it is full, the cache starts again, empty.
_KEPT = 256
#: One with more names than this, or with more characters in them, is compiled every
#: time: it would take much memory.
_LONGEST, _TEXT = 200, 8192
_NOTHING = object()


def compiled_projection(
    spec: Mapping[str, Any] | Sequence[str] | None, key: str = "_id"
) -> Projection | None:
    """``spec`` compiled for a collection with this ``key``, and kept for the next
    call with the same one. It is shared: the projector only reads what it was made
    from. ``None``: records stay as they are."""
    if spec is None:
        return None
    same = _projection_key(spec, key)
    if same is not None:
        kept: Any = _compiled.get(same, _NOTHING)
        if kept is not _NOTHING:
            return kept  # type: ignore[no-any-return]
    project = compile_projection(spec, key)
    compiled = None if project is None else Projection(project, *_fields_of(spec, key))
    if same is not None and sum(map(len, spec)) <= _TEXT:
        if len(_compiled) >= _KEPT:
            _compiled.clear()
        _compiled[same] = compiled
    return compiled


def _projection_key(spec: Any, key: str) -> tuple[Any, ...] | None:
    """The spec (for ``key``) as a key of ``_compiled``, if it is one of the
    usual kinds: a dict of names and ints or bools, or a list or tuple of names.
    ``1`` and ``True`` share one, as they do the same. ``None``: not kept."""
    if type(spec) not in (dict, list, tuple, Only) or len(spec) > _LONGEST:
        return None
    if type(spec) is dict:
        items = tuple(spec.items())
        if all(type(name) is str and type(flag) in (int, bool) for name, flag in items):
            return (key, "dict", *items)
    elif all(type(name) is str for name in spec):
        return (key, "only" if type(spec) is Only else "list", *spec)
    return None


def _fields_of(
    spec: Mapping[str, Any] | Sequence[str], key: str
) -> tuple[frozenset[str], bool, bool]:
    """``names``, ``keep`` and ``flat`` of a :class:`Projection`, for a valid
    ``spec``: ``compile_projection`` checks it."""
    parsed = _parse_projection(spec, key)
    assert parsed is not None
    keep_key, flags = parsed
    if not flags:  # {"_id": 1} keeps only _id, {"_id": 0} all the rest
        return frozenset({key}), keep_key, True
    flat = all(len(parts) == 1 for parts in flags)
    if all(flags.values()):
        names = {parts[0] for parts in flags}
        if keep_key:
            names.add(key)
        return frozenset(names), True, flat
    # Only a field excluded whole can be left out: of one excluded in part,
    # the rest is kept.
    names = {parts[0] for parts in flags if len(parts) == 1}
    if not keep_key:
        names.add(key)
    return frozenset(names), False, flat


def _parse_projection(
    spec: Mapping[str, Any] | Sequence[str] | None, key: str
) -> tuple[bool, dict[tuple[str, ...], bool]] | None:
    """Whether ``spec`` keeps ``key``, and its other paths, each with whether
    it is kept; ``None`` without a projection."""
    if spec is None or spec == {}:
        return None
    keep_key = not isinstance(spec, Only) or key in spec
    if isinstance(spec, (list, tuple)):
        if not all(isinstance(name, str) for name in spec):
            raise ValidationError("a projection given as a list must hold field names")
        spec = dict.fromkeys(spec, 1)
    if not isinstance(spec, Mapping):
        raise ValidationError("projection must be a dict such as {'name': 1} or a list of names")
    flags: dict[tuple[str, ...], bool] = {}
    for path, flag in spec.items():
        if flag not in (0, 1) or not isinstance(flag, (bool, int)):
            raise ValidationError("projection values must be 0/1 or True/False")
        if path == key:
            keep_key = bool(flag)
            continue
        flags[split_path(path)] = bool(flag)
    if flags.get(("_id",)) is False and (any(flags.values()) or spec.get(key)):
        # In a collection with another key, too, {"_id": 0, "name": 1} is a habit of
        # those who know MongoDB. What is not named is left out anyway.
        del flags[("_id",)]
    if len(set(flags.values())) > 1:
        raise ValidationError(
            f"projection cannot mix inclusion and exclusion (except for {shown(key)}, the key)"
        )
    return keep_key, flags


def _path_tree(flags: Mapping[tuple[str, ...], bool]) -> dict[str, Any]:
    tree: dict[str, Any] = {}
    for parts in sorted(flags, key=len):
        node = tree
        for part in parts[:-1]:
            child = node.setdefault(part, {})
            if child is True:
                raise ValidationError(f"projection paths collide at {shown('.'.join(parts))}")
            node = child
        if parts[-1] in node:
            raise ValidationError(f"projection paths collide at {shown('.'.join(parts))}")
        node[parts[-1]] = True
    return tree


def _include(value: Any, tree: dict[str, Any]) -> Any:
    if isinstance(value, list):
        return [_include(v, tree) for v in value if isinstance(v, DICT)]
    out: dict[str, Any] = {}
    for name, item in value.items():
        sub = tree.get(name)
        if sub is True:
            out[name] = item
        elif sub is not None and isinstance(item, (list, *DICT)):
            out[name] = _include(item, sub)
    return out


def _exclude(value: Any, tree: dict[str, Any]) -> Any:
    if isinstance(value, list):
        return [_exclude(v, tree) if isinstance(v, DICT) else v for v in value]
    out: dict[str, Any] = {}
    for name, item in value.items():
        sub = tree.get(name)
        if sub is True:
            continue
        out[name] = _exclude(item, sub) if sub and isinstance(item, (list, *DICT)) else item
    return out


# --- sort ---------------------------------------------------------------------


class Order(list[tuple[tuple[str, ...], int]]):
    """What ``normalize_sort`` makes. It takes one as it is."""

    __slots__ = ()


def normalize_sort(spec: Any, direction: int | None = None) -> Order:
    """Accepts ``"price"``, or ``"-price"`` for the highest first, ``("price", -1)``,
    ``["a", "-b"]`` or ``{"a": 1}``, and with ``F``: ``F.price``, ``-F.price`` or
    ``[F.city, -F.price]``. A name that comes with a direction, or from ``F``, can begin
    with a minus sign itself."""
    if type(spec) is Order and direction is None:
        return spec
    items: list[Any]
    if direction is not None:
        if not isinstance(spec, (str, Field)):
            raise ValidationError("direction is only allowed with a single field name")
        items = [(str(spec), direction)]
    elif isinstance(spec, Mapping):
        items = list(spec.items())
    elif isinstance(spec, (str, Field, Descending)) or _is_pair(spec):
        items = [_pair(spec)]
    elif isinstance(spec, (list, tuple)):
        items = [_pair(item) for item in spec]
    else:
        raise ValidationError(f"invalid sort specification: {types_of(spec)}")
    result = Order()
    for item in items:
        if not (isinstance(item, (list, tuple)) and len(item) == 2):
            raise ValidationError("invalid sort item; use (field, 1 or -1)")
        path, way = item
        if way not in (ASC, DESC) or isinstance(way, bool):
            raise ValidationError("sort direction must be 1 or -1")
        result.append((split_path(path), int(way)))
    if not result:
        raise ValidationError("sort specification is empty")
    return result


def _is_pair(item: Any) -> bool:
    """Whether this is one field and its direction, and not two fields."""
    return isinstance(item, (tuple, list)) and len(item) == 2 and isinstance(item[1], int)


def _pair(item: Any) -> Any:
    """One part of an order as a (field name, direction) pair, if it can be one."""
    if isinstance(item, str):
        return (item[1:], DESC) if item.startswith("-") else (item, ASC)
    if isinstance(item, Field):
        return str(item), ASC
    if isinstance(item, Descending):
        return str(item.field), DESC
    if _is_pair(item) and isinstance(item[0], Field):
        return str(item[0]), item[1]
    return item


_NULL_KEY = encode_key(None)


def compile_sort(fields: list[tuple[tuple[str, ...], int]]) -> SortKey:
    """Sort key: missing fields sort as null; arrays sort by their min (asc) or max (desc)."""

    def field_key(doc: Mapping[str, Any], parts: tuple[str, ...], way: int) -> bytes:
        keys: list[bytes] = []
        for value in resolve(doc, parts):
            if isinstance(value, list) and value:
                keys.extend(encode_key(v, "utc") for v in value)
            else:
                keys.append(encode_key(value, "utc"))
        if not keys:
            return _NULL_KEY if way == ASC else invert(_NULL_KEY)
        return min(keys) if way == ASC else invert(max(keys))

    def key(doc: Mapping[str, Any]) -> tuple[bytes, ...]:
        return tuple(field_key(doc, parts, way) for parts, way in fields)

    return key
