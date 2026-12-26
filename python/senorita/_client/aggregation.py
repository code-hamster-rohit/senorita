"""Aggregation cursors: a pushed-down find() followed by compiled stages."""

from __future__ import annotations

from collections.abc import Generator, Iterator
from time import monotonic
from typing import TYPE_CHECKING, Any, Self

from .._core import NotAtOnce
from .._names import validate_collection_name
from .._query import trusted
from .._query.aggregate import Doc, compile_stages, split_pipeline
from .._query.limits import Budget
from .cursor import Cursor, Results

if TYPE_CHECKING:
    from .collection import Collection

__all__ = ["AggregationCursor"]


class AggregationCursor(Results):
    """What a pipeline returns, one record after another.

    The pipeline is checked when the cursor is created. ``$match``, ``$sort``,
    ``$skip`` and ``$limit`` at its start run as one ``find()``, so they use
    indexes; ``explain()`` shows that part. Without a ``$sort`` the order is
    unspecified. The whole pipeline, its lookups included, shares one time
    limit.
    """

    def __init__(
        self, collection: Collection, pipeline: Any, hint: str | None, budget: Budget
    ) -> None:
        super().__init__(collection, budget)
        self._pipeline = pipeline
        push, rest = split_pipeline(pipeline)
        config = collection.database.cluster.config
        self._stages = compile_stages(rest, config, budget, self._lookup)
        self._find = Cursor(
            collection,
            push.filter,
            sort=push.sort,
            skip=push.skip,
            limit=push.limit,
            hint=hint,
            budget=budget,
            running=True,
            reads=self._stages.reads,
        )

    def _on(self, collection: Collection) -> Self:
        if any(name == "$lookup" for name, _ in self._stages.run):
            raise NotAtOnce  # that reads other collections, and not on this handle
        twin = object.__new__(type(self))
        twin.__dict__.update(self.__dict__)
        twin._collection, twin._find = collection, self._find._on(collection)
        return twin

    def _move_to(self, collection: Collection) -> None:
        self._collection = collection
        self._find._move_to(collection)

    def batch_size(self, count: int) -> Self:
        """How many records the ``find()`` at the start reads at a time."""
        super().batch_size(count)
        self._find.batch_size(count)
        return self

    def _lookup(self, name: str, field: str, values: list[Any]) -> list[Doc]:
        other = self._collection.database[validate_collection_name(name)]
        filter = {field: trusted({"$in": values})}
        found = Cursor(other, filter, budget=self._budget, running=True)
        docs, held = [], 0
        for doc in found._resume():
            held += found._last_size
            if held > self._budget.memory:
                raise self._budget.out_of_memory("one $lookup result")
            docs.append(doc)
        return docs

    _kind = "aggregate"

    def _details(self) -> dict[str, Any]:
        # ``find`` is for the hints about indexes. The log has the pipeline.
        return {"pipeline": list(self._pipeline), "find": self._find._details()}

    def _execute(self) -> Generator[Doc]:
        error = None
        try:
            yield from self._run()
        except Exception as exc:
            error = exc
            raise
        finally:
            self._finished(error)

    def _run(self) -> Generator[Doc]:
        stages, grouping = self._stages.run, self._stages.grouping
        docs: Iterator[Doc] | None = None
        if grouping is not None:
            docs = grouping.run(self._find._given, self._budget)
            if docs is not None:
                docs, stages = self._checked(docs), stages[grouping.stages :]
        elif self._stages.count is not None:
            count = self._find._count()
            docs, stages = iter([{self._stages.count: count}] if count else ()), stages[1:]
        if docs is None:
            docs = self._find._resume()
        for name, stage in stages:
            docs = stage(docs)
            if name in ("$unwind", "$group", "$sort"):
                # These hand out many records for each one, or none, that they
                # read. Everywhere else the find() below checks the time.
                docs = self._checked(docs)
        yield from docs

    def _checked(self, docs: Iterator[Doc]) -> Iterator[Doc]:
        budget = self._budget
        for doc in docs:
            if monotonic() > budget.deadline:
                raise budget.out_of_time()
            yield doc

    def close(self) -> None:
        """Stop iterating and release the cursor's snapshot, at once."""
        super().close()
        self._find.close()

    def explain(self) -> dict[str, Any]:
        """``find``: what the stages at the start did, with the keys of
        :class:`Explain`. ``stages``: the names of those after them."""
        return {
            "find": self._find.explain().to_dict(),
            "stages": [name for name, _ in self._stages.run],
        }
