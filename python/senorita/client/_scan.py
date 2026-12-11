"""Record selection shared by cursors and write operations (a minimal M0 planner).

Plans: a point lookup when the filter pins ``_id`` (``{"_id": v}``,
``{"_id": {"$eq": v}}`` or ``{"_id": {"$in": [...]}}``), otherwise a full
collection scan. The rest of the filter is always checked by the predicate.
Secondary indexes and a real planner arrive in M2.
"""

from __future__ import annotations

import heapq
from collections.abc import Iterator, Mapping
from itertools import islice
from typing import Any

from ..codec import NaivePolicy, decode_record
from ..keys import encode_key
from ..query import Literal, Predicate
from ..query.filter import is_operator_dict
from ..query.shape import SortKey
from ..storage import Snapshot, TreeId

Match = tuple[bytes, bytes, dict[str, Any]]  # (key, raw bytes, decoded record)


def id_keys(spec: Mapping[str, Any] | None, naive: NaivePolicy) -> list[bytes] | None:
    """Sorted primary keys to look up, or None when a scan is needed."""
    if not isinstance(spec, Mapping) or "_id" not in spec:
        return None
    cond = spec["_id"]
    values: list[Any]
    if isinstance(cond, Literal):
        values = [cond.value]
    elif is_operator_dict(cond):
        if set(cond) == {"$eq"}:
            value = cond["$eq"]
            values = [value.value if isinstance(value, Literal) else value]
        elif set(cond) == {"$in"} and isinstance(cond["$in"], (list, tuple, set, frozenset)):
            values = list(cond["$in"])
        else:
            return None
    elif isinstance(cond, (Mapping, list, tuple)):
        return None
    else:
        values = [cond]
    return sorted({encode_key(v, naive) for v in values})


def iter_matches(
    view: Snapshot, tree: TreeId, pred: Predicate, keys: list[bytes] | None
) -> Iterator[Match]:
    if keys is not None:
        for key in keys:
            raw = view.get(tree, key)
            if raw is not None:
                doc = decode_record(raw)
                if pred(doc):
                    yield key, raw, doc
        return
    for key, raw in view.scan(tree):
        doc = decode_record(raw)
        if pred(doc):
            yield key, raw, doc


def select(
    view: Snapshot,
    tree: TreeId | None,
    pred: Predicate,
    keys: list[bytes] | None,
    sort_key: SortKey | None,
    limit: int | None,
) -> list[Match]:
    """Matches in ``_id`` order, or sorted by ``sort_key``; at most ``limit`` of them."""
    if tree is None:
        return []
    matches = iter_matches(view, tree, pred, keys)
    if sort_key is not None:
        if limit is not None:
            return heapq.nsmallest(limit, matches, key=lambda m: sort_key(m[2]))
        return sorted(matches, key=lambda m: sort_key(m[2]))
    return list(islice(matches, limit))
