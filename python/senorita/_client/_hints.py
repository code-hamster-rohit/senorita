"""Queries that an index would make fast (M7 design, step 7b).

A query that reads many records to find a few is noted, by the fields of its
condition. If such queries keep coming, ``doctor()`` and the log say so, with the
line for the setup file.
"""

from __future__ import annotations

import json
import logging
import threading
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .. import _logs as logs
from .._query import filter_spec
from ..errors import SenoritaError, shown
from . import _catalog, _indexes
from ._planner import Bounds, extract_bounds
from ._setup import CONFIG_FILE, section_of

if TYPE_CHECKING:
    from .cluster import Cluster
    from .collection import Collection

__all__ = ["MANY", "Hints"]

#: Fewer records are read in less than a millisecond, with or without an index.
MANY = 1000
#: Few: at most one of so many matches.
_FEW = 10
#: So many queries are no exception.
_OFTEN = 10
#: Fields of an index that is suggested, at most.
_FIELDS = 3
#: Suggestions kept.
_ENTRIES = 256


@dataclass(slots=True)
class _Missing:
    """An index that is missing, and what the queries did that asked for it."""

    database: str
    collection: str
    fields: _indexes.Fields
    queries: int = 0
    examined: int = 0
    returned: int = 0
    told: bool = False


class Hints:
    """The indexes that a cluster lacks."""

    def __init__(self) -> None:
        # Re-entrant, and no other lock is taken while it is held: see ``Metrics``.
        self._lock = threading.RLock()
        self._missing: dict[tuple[str, str, _indexes.Fields], _Missing] = {}
        self._new = False  # there may be some to tell

    def note(self, coll: Collection, details: Mapping[str, Any], stats: Any) -> None:
        """A query on ``coll`` read ``MANY`` records or more."""
        if stats.records_examined < _FEW * (stats.returned + 1):
            return
        asked = details.get("find", details)  # what a pipeline begins with
        naive = coll._db.cluster.config.naive_datetime
        try:
            spec = filter_spec(asked["filter"]) if asked.get("filter") is not None else {}
            fields = _best_fields(extract_bounds(spec, naive), asked.get("sort"), coll._key)
        except SenoritaError, TypeError:  # it was refused
            return
        # A name can come from outside, and has to fit into a line for people.
        if not fields or not all(path.isprintable() and len(path) <= 80 for path, _ in fields):
            return
        key = (coll._db.name, coll.name, fields)
        with self._lock:
            missing = self._missing.get(key)
            if missing is None:
                if len(self._missing) >= _ENTRIES:
                    self._missing.clear()  # those that matter come again
                missing = self._missing[key] = _Missing(*key)
            missing.queries += 1
            missing.examined += stats.records_examined
            missing.returned += stats.returned
            if missing.queries == _OFTEN:
                self._new = True

    def tell(self, cluster: Cluster) -> None:
        """Log those that nobody was told yet."""
        if not self._new:
            return
        self._new = False
        for missing in self._found(cluster):
            if not missing.told:
                missing.told = True
                logs.log(
                    logging.WARNING,
                    "missing index",
                    _advice(cluster, missing),
                    collection=f"{missing.database}.{missing.collection}",
                    fields=[path for path, _ in missing.fields],
                )

    def advice(self, cluster: Cluster) -> list[str]:
        """What is missing, that which costs most first."""
        found = sorted(self._found(cluster), key=lambda missing: missing.examined, reverse=True)
        return [_advice(cluster, missing) for missing in found]

    def _found(self, cluster: Cluster) -> Iterator[_Missing]:
        """Those that are still missing, and wanted often."""
        with self._lock:
            often = [(k, m) for k, m in self._missing.items() if m.queries >= _OFTEN]
        for key, missing in often:
            with cluster._snapshot() as view:
                meta = _catalog.get_coll(view, missing.database, missing.collection)
            if meta is None or _is_there(meta, missing.fields):
                with self._lock:
                    self._missing.pop(key, None)
            else:
                yield missing


def _best_fields(
    found: Mapping[str, Bounds], sort: Mapping[str, int] | None, key: str
) -> _indexes.Fields:
    """The fields of the index that serves such a query best: first those with one
    value, then the order or one with a range. ``key`` is the one of the records."""
    fields = [
        (path, 1) for path, b in found.items() if b.points is not None or b.element is not None
    ]
    pinned = {path for path, _ in fields}
    ranges = [path for path, b in found.items() if path not in pinned and b.has_range]
    order = [(path, way) for path, way in (sort or {}).items() if path not in pinned]
    if any(found[path].element is not None for path in pinned):
        pass  # an index of lists has no order
    elif order and (not ranges or order[0][0] in ranges):
        first = order[0][1]
        fields += [(path, way * first) for path, way in order]  # it can be read backwards
    elif ranges:
        fields.append((ranges[0], 1))
    if len(fields) > 1 and fields[-1] == (key, 1):
        fields.pop()  # an index has those with the same values in this order anyway
    return tuple(fields[:_FIELDS])


def _is_there(meta: dict[str, Any], fields: _indexes.Fields) -> bool:
    """Whether a collection has such an index. If a query does not use it, it has its
    reasons."""
    paths = {path for path, _ in fields}
    if paths <= {_catalog.key_of(meta)}:
        return True  # the records themselves are in its order
    return any(
        {path for path, _ in spec.fields[: len(paths)]} == paths for spec in _indexes.specs_of(meta)
    )


def _advice(cluster: Cluster, missing: _Missing) -> str:
    count, name = missing.queries, missing.collection
    paths = [shown(path) for path, _ in missing.fields]
    by = " and ".join([", ".join(paths[:-1]), paths[-1]] if len(paths) > 1 else paths)
    return (
        f"{count} queries of {name} by {by} read {missing.examined // count:,} records each to "
        f"find {missing.returned // count:,}. {_how_to_add(cluster, missing)}"
    )


def _how_to_add(cluster: Cluster, missing: _Missing) -> str:
    setup, name = cluster._setup, missing.collection
    if setup is None or setup.name != missing.database:
        fields: Any = missing.fields[0][0] if len(missing.fields) == 1 else list(missing.fields)
        return (
            f"An index makes them fast: cluster[{shown(missing.database)}][{shown(name)}]"
            f".create_index({shown(fields) if isinstance(fields, str) else fields})"
        )
    words = [path if way > 0 else f"-{path}" for path, way in missing.fields]
    entry = json.dumps(words[0] if len(words) == 1 else words, ensure_ascii=False)
    where = f"under {section_of(name)} in {setup.file or CONFIG_FILE}"
    there = (setup.collections or {}).get(name)
    if there is not None and any(not line.unique for line in there.indexes):
        return f"To make them fast, add {entry} to the list index {where}"
    return f"To make them fast, write index = [{entry}] {where}"
