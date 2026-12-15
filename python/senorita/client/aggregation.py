"""Aggregation cursors: a pushed-down find() followed by compiled stages."""

from __future__ import annotations

from collections.abc import Generator, Iterator
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

from ..names import validate_collection_name
from ..query import trusted
from ..query.aggregate import Doc, compile_stages, split_pipeline
from .cursor import close_generator

if TYPE_CHECKING:
    from .collection import Collection

__all__ = ["AggregationCursor"]


class AggregationCursor:
    """Iterates over a pipeline's output.

    The pipeline is validated when the cursor is created. Its leading
    ``$match``/``$sort``/``$skip``/``$limit`` stages run as one ``find()``
    through the planner, so they use indexes; ``explain()`` shows that part.
    Without a ``$sort``, output order is unspecified.
    """

    def __init__(self, collection: Collection, pipeline: Any, hint: str | None = None) -> None:
        self._collection = collection
        push, rest = split_pipeline(pipeline)
        config = collection.database.cluster.config
        self._stages = compile_stages(
            rest, config.naive_datetime, config.strict_values, self._lookup
        )
        self._find = collection.find(
            push.filter, sort=push.sort, skip=push.skip, limit=push.limit, hint=hint
        )
        self._iter: Generator[Doc] | None = None
        self._closed = False

    def _lookup(self, name: str, field: str, values: list[Any]) -> list[Doc]:
        other = self._collection.database[validate_collection_name(name)]
        return other.find({field: trusted({"$in": values})}).to_list()

    def _run(self) -> Generator[Doc]:
        docs: Iterator[Doc] = iter(self._find)
        for _, stage in self._stages:
            docs = stage(docs)
        yield from docs

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> Doc:
        if self._closed:
            raise StopIteration
        if self._iter is None:
            self._iter = self._run()
        return next(self._iter)

    def to_list(self) -> list[Doc]:
        return list(self)

    def close(self) -> None:
        """Stop iterating and release the snapshot the pushed-down find() reads, at once."""
        self._closed = True
        gen, self._iter = self._iter, None
        close_generator(gen)
        self._find.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def explain(self) -> dict[str, Any]:
        """The plan of the pushed-down find() and the stages that follow it."""
        return {
            "find": self._find.explain().to_dict(),
            "stages": [name for name, _ in self._stages],
        }
