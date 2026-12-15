"""Projection and sort specifications."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any

from ..errors import ValidationError, shown, types_of
from ..keys import encode_key, invert
from .builder import Descending, Field
from .paths import resolve, split_path

__all__ = ["ASC", "DESC", "Projector", "SortKey", "compile_projection", "compile_sort"]

ASC = 1
DESC = -1

Projector = Callable[[dict[str, Any]], dict[str, Any]]
SortKey = Callable[[Mapping[str, Any]], tuple[bytes, ...]]


# --- projection ---------------------------------------------------------------


def compile_projection(spec: Mapping[str, Any] | Sequence[str] | None) -> Projector | None:
    """``{"name": 1, "price": 1}`` keeps fields; ``{"secret": 0}`` drops them.

    ``_id`` is kept unless ``{"_id": 0}``, and ``{"_id": 1}`` keeps only that.
    A list of names means inclusion, also an empty one. Inclusion and exclusion
    cannot be mixed (except for ``_id``).
    """
    if spec is None or spec == {}:
        return None
    if isinstance(spec, (list, tuple)):
        spec = dict.fromkeys(spec, 1)
    if not isinstance(spec, Mapping):
        raise ValidationError("projection must be a dict such as {'name': 1} or a list of names")
    keep_id = True
    flags: dict[tuple[str, ...], bool] = {}
    for path, flag in spec.items():
        if flag not in (0, 1) or not isinstance(flag, (bool, int)):
            raise ValidationError("projection values must be 0/1 or True/False")
        if path == "_id":
            keep_id = bool(flag)
            continue
        flags[split_path(path)] = bool(flag)
    modes = set(flags.values())
    if len(modes) > 1:
        raise ValidationError("projection cannot mix inclusion and exclusion (except for _id)")
    tree = _path_tree(flags)
    if not flags:
        if keep_id:
            return lambda doc: {k: v for k, v in doc.items() if k == "_id"}
        return lambda doc: {k: v for k, v in doc.items() if k != "_id"}
    if modes == {True}:

        def include(doc: dict[str, Any]) -> dict[str, Any]:
            out: dict[str, Any] = _include(doc, tree)
            if keep_id and "_id" in doc:
                out = {"_id": doc["_id"], **out}
            return out

        return include

    def exclude(doc: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = _exclude(doc, tree)
        if not keep_id:
            out.pop("_id", None)
        return out

    return exclude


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
        return [_include(v, tree) for v in value if isinstance(v, Mapping)]
    out: dict[str, Any] = {}
    for name, item in value.items():
        sub = tree.get(name)
        if sub is True:
            out[name] = item
        elif sub is not None and isinstance(item, (Mapping, list)):
            out[name] = _include(item, sub)
    return out


def _exclude(value: Any, tree: dict[str, Any]) -> Any:
    if isinstance(value, list):
        return [_exclude(v, tree) if isinstance(v, Mapping) else v for v in value]
    out: dict[str, Any] = {}
    for name, item in value.items():
        sub = tree.get(name)
        if sub is True:
            continue
        out[name] = _exclude(item, sub) if sub and isinstance(item, (Mapping, list)) else item
    return out


# --- sort ---------------------------------------------------------------------


def normalize_sort(spec: Any, direction: int | None = None) -> list[tuple[tuple[str, ...], int]]:
    """Accepts ``"price"``, ``("price", -1)``, ``[("a", 1), ("b", -1)]`` or ``{"a": 1}``,
    and with ``F``: ``F.price``, ``-F.price`` or ``[F.city, -F.price]``."""
    items: list[Any]
    spec = _plain(spec)
    if isinstance(spec, str):
        items = [(spec, ASC if direction is None else direction)]
    elif direction is not None:
        raise ValidationError("direction is only allowed with a single field name")
    elif isinstance(spec, Mapping):
        items = list(spec.items())
    elif isinstance(spec, tuple) and len(spec) == 2 and isinstance(spec[0], str):
        items = [spec]
    elif isinstance(spec, (list, tuple)):
        items = [(s, ASC) if isinstance(s, str) else s for s in map(_plain, spec)]
    else:
        raise ValidationError(f"invalid sort specification: {types_of(spec)}")
    result = []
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


def _plain(item: Any) -> Any:
    """A sort key built with ``F``, as a field name or a (field name, direction) pair."""
    if isinstance(item, Field):
        return str(item)
    if isinstance(item, Descending):
        return str(item.field), DESC
    if isinstance(item, (tuple, list)) and len(item) == 2:
        field, way = item
        if isinstance(field, Field) and isinstance(way, int):
            return str(field), way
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
