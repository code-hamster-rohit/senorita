"""Lazy query cursors."""

from __future__ import annotations

import heapq
from collections.abc import Iterator, Mapping, Sequence
from itertools import islice
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

from ..errors import InvalidOperation, ValidationError
from ..query import compile_filter, compile_projection, compile_sort, normalize_sort
from ._scan import id_keys, iter_matches

if TYPE_CHECKING:
    from .collection import Collection

__all__ = ["Cursor"]


def _count_arg(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValidationError(f"{name} must be a non-negative int, got {value!r}")
    return value


class Cursor:
    """Iterates over matching records.

    The query is validated when the cursor is created. It runs on first
    iteration, against a consistent snapshot: writes made after that are not
    visible to this cursor. ``sort``, ``skip`` and ``limit`` can be chained
    before iteration starts.
    """

    def __init__(
        self,
        collection: Collection,
        filter: Mapping[str, Any] | None,
        projection: Mapping[str, Any] | Sequence[str] | None,
        sort: Any,
        skip: int,
        limit: int,
    ) -> None:
        self._collection = collection
        naive = collection.database.cluster.config.naive_datetime
        self._pred = compile_filter(filter, naive=naive)
        self._keys = id_keys(filter, naive)
        self._project = compile_projection(projection)
        self._sort: list[tuple[tuple[str, ...], int]] | None = None
        self._skip = _count_arg("skip", skip)
        self._limit = _count_arg("limit", limit)
        self._iter: Iterator[dict[str, Any]] | None = None
        self._closed = False
        if sort is not None:
            self._sort = normalize_sort(sort)

    def _check_not_started(self) -> None:
        if self._iter is not None or self._closed:
            raise InvalidOperation("cannot change a cursor after iteration has started")

    def sort(self, key_or_list: Any, direction: int | None = None) -> Self:
        self._check_not_started()
        self._sort = normalize_sort(key_or_list, direction)
        return self

    def skip(self, count: int) -> Self:
        self._check_not_started()
        self._skip = _count_arg("skip", count)
        return self

    def limit(self, count: int) -> Self:
        """Return at most ``count`` records; 0 means no limit."""
        self._check_not_started()
        self._limit = _count_arg("limit", count)
        return self

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> dict[str, Any]:
        if self._closed:
            raise StopIteration
        self._collection.database.cluster._check_open()
        if self._iter is None:
            self._iter = self._execute()
        return next(self._iter)

    def to_list(self) -> list[dict[str, Any]]:
        return list(self)

    def close(self) -> None:
        self._closed = True
        self._iter = None

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def _execute(self) -> Iterator[dict[str, Any]]:
        coll = self._collection
        snapshot = coll.database.cluster._snapshot()
        tree = coll._tree(snapshot)
        if tree is None:
            return
        docs: Iterator[dict[str, Any]] = (
            doc for _, _, doc in iter_matches(snapshot, tree, self._pred, self._keys)
        )
        skip, limit = self._skip, self._limit
        if self._sort is not None:
            key = compile_sort(self._sort)
            ordered = (
                heapq.nsmallest(skip + limit, docs, key=key) if limit else sorted(docs, key=key)
            )
            docs = iter(ordered[skip:])
        else:
            docs = islice(docs, skip, skip + limit if limit else None)
        project = self._project
        for doc in docs:
            yield project(doc) if project is not None else doc

    def __repr__(self) -> str:
        return f"<Cursor on {self._collection.full_name}>"
