"""Collection: what can be done with its records."""

from __future__ import annotations

import contextlib
import copy
import datetime as _dt
import math
import re
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import replace
from decimal import Decimal
from functools import cached_property, partial
from time import monotonic
from typing import (
    TYPE_CHECKING,
    Any,
    Concatenate,
    NamedTuple,
    NoReturn,
    ParamSpec,
    TypeVar,
    overload,
)

from .._codec import decode_record, encode_record
from .._config import parse_duration
from .._core import new_id, new_records, uuid7
from .._keys import encode_key
from .._query import (
    Condition,
    Literal,
    Predicate,
    compile_filter,
    compile_update,
    filter_spec,
    normalize_sort,
)
from .._query.limits import Budget
from .._query.operators import operators_in, unwrap
from .._query.paths import split_path
from .._query.shape import Projection as _Projection
from .._query.shape import compiled_projection
from .._query.text import Template
from .._query.update import Steps, _set, key_stays
from ..errors import (
    AlreadyExistsError,
    CollectionNotFound,
    ConfigurationError,
    DuplicateKeyError,
    InvalidOperation,
    NotFound,
    ResourceLimitExceeded,
    SenoritaError,
    ValidationError,
    shown,
    types_of,
)
from ..storage import CHUNK_BYTES, Snapshot, TreeId, WriteBatch
from . import _catalog, _indexes, _ndjson, _planner, _plans, _ttl
from ._functions import Changing, changing, obey, rules_of, with_rule
from ._metrics import Timer
from ._ndjson import ImportResult
from ._texts import TextNotes
from .aggregation import AggregationCursor
from .cursor import Cursor, _count_arg
from .records import Record, read_record
from .results import DeleteResult, InsertManyResult, InsertOneResult, ReturnDocument, UpdateResult
from .selection import Records, Selection, every_record, filter_of

if TYPE_CHECKING:
    from .database import Database
    from .transaction import Context

__all__ = ["Collection"]

Filter = Mapping[str, Any] | Condition | Template | None
Update = Mapping[str, Any] | Template | Steps
Projection = Mapping[str, Any] | Sequence[str] | None
Timeout = float | str | None
T = TypeVar("T")
P = ParamSpec("P")
R = TypeVar("R")
Rule = TypeVar("Rule", bound=Callable[..., Any])
_ID_TYPES = (str, int, float, Decimal, bytes, uuid.UUID, _dt.date)

#: What an update makes of a record, ``change(record, is_insert)``, and the only fields
#: that it can change in one that exists, if that is known.
Change = tuple[Callable[[dict[str, Any], bool], dict[str, Any]], AbstractSet[str] | None]


#: The query of a write: ``query(view, budget, layout)``.
_Query = Callable[[Snapshot, Budget, _catalog.Layout | None], Iterator[_planner.Match]]


def _by_its_key(records: int, returned: int) -> _planner.Explain:
    return _planner.Explain("IDHACK", _indexes.ID_INDEX, {}, False, False, 1, records, returned)


#: What the log of slow operations says of a write to one record, by its key.
_THE_RECORD, _EXPIRED_RECORD, _NO_RECORD = _by_its_key(1, 1), _by_its_key(1, 0), _by_its_key(0, 0)


def _plain_id(value: Any) -> bool:
    """Whether ``{"_id": value}`` means one key, whatever the cluster's
    settings: then the filter matches exactly the record with that key, because
    keys are equal exactly when values are (``senorita._keys``)."""
    kind = type(value)
    if kind in (int, str, bytes, uuid.UUID, _dt.date):
        return True
    if kind is float:
        return math.isfinite(value)
    return kind is _dt.datetime and value.utcoffset() is not None


#: Entries of an index that ``Collection._find_by_key()`` looks at, at most: some may be
#: of records that are deleted now.
_LOOKS = 256


def _bare(value: Any) -> Any:
    """The value that a filter compares with, as conditions in t-strings and with
    ``F`` hold it."""
    return value.value if type(value) is Literal else value


class _Prepared(NamedTuple):
    record_id: Any
    key: bytes
    raw: bytes
    doc: dict[str, Any]


class _New(NamedTuple):
    """New records, checked and encoded."""

    ids: list[Any]
    keys: list[bytes]
    raws: list[bytes]


class _Outcome(NamedTuple):
    matched: int
    modified: int
    upserted_id: Any
    before: dict[str, Any] | None
    after: dict[str, Any] | None


class Collection(Records):
    """A collection of records: ``db.products``, or ``db["products"]`` for a name
    that ``Database`` uses itself. It is only a handle, and all threads can share
    it.

    There are two ways to work with one, and they can be mixed. The short words
    are ``add()``, ``get()``, ``where()``, ``update()`` and ``delete()``, with
    conditions and changes in t-strings::

        db.products.add(name="Desk lamp", price=35)
        for product in db.products.where(t"price < 200").sort("-price"):
            print(product.name)

    The others are named as in pymongo: ``insert_one()``, ``find()``,
    ``update_many()``. They have more options, and give plain dicts.

    Every write is atomic. Those that change several records apply all of their
    changes or none. Only ``import_ndjson()`` works in batches.

    ``timeout`` limits the time of one call, in seconds or as ``"5s"``
    (``float("inf")``: no limit). Without it, ``query_timeout`` applies. An
    operation that runs out of time raises ``ResourceLimitExceeded``, and a
    write has then written nothing.
    """

    def __init__(self, database: Database, name: str) -> None:
        self._db = database
        self._name = name
        #: The collection's key, the field that identifies a record, as this
        #: handle saw it last. It is a guess, because the collection may have
        #: been dropped and made again: every operation that goes by it asks
        #: the ``Layout`` that it finds.
        self._key = _catalog.DEFAULT_KEY

    @cached_property
    def _catalog_key(self) -> bytes:
        return _catalog.coll_key(self._db.name, self._name)

    # --- identity -----------------------------------------------------------------

    @property
    def name(self) -> str:
        """The collection's name."""
        return self._name

    @property
    def database(self) -> Database:
        """The database that it belongs to."""
        return self._db

    @property
    def full_name(self) -> str:
        """``database.collection``."""
        return f"{self._db.name}.{self._name}"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Collection) and other._db == self._db and other._name == self._name

    def __hash__(self) -> int:
        return hash((self._db, self._name))

    def __repr__(self) -> str:
        return f"<Collection {self.full_name!r}>"

    # --- the short words --------------------------------------------------------------

    def _selected(self) -> Selection:
        return Selection(self)

    _copy = _selected

    @overload
    def add(self, record: Mapping[str, Any] = ..., /, **values: Any) -> Record: ...
    @overload
    def add(self, records: Iterable[Mapping[str, Any]], /) -> list[Record]: ...
    def add(self, record: Any = ..., /, **values: Any) -> Record | list[Record]:
        """Add a record: ``add(name="Desk lamp", price=35)``, or ``add(record)`` for
        a dict. Gives back the record as it is stored, with its key.

        ``add(records)`` adds all records of a list, or none if there is an error,
        and gives back a list. This is much faster than one after another.

        If the collection does not exist, this creates it. Its records then get an
        ``id``, a short text such as ``CotS5hxPSXeng4EH``, unless it was created
        with another key (see :meth:`Database.create_collection`). What was
        passed in is not changed.
        """
        if record is ... and values:
            records = [values]
        elif isinstance(record, Mapping):
            records = [{**record, **values}]
        elif record is ... or isinstance(record, (str, bytes)) or not isinstance(record, Iterable):
            got = "" if record is ... else f". Got {types_of(record)}"
            raise ValidationError(
                'add() takes a record, as names with values: add(name="Desk lamp", price=35), or '
                f"as a dict, or a list of dicts{got}"
            )
        elif values:
            raise ValidationError("names with values go with one record, not with a list of them")
        else:
            return self._add(list(record))
        return self._add(records)[0]

    def _add(self, records: list[Any]) -> list[Record]:
        try:
            added = self._insert(records, _catalog.SIMPLE_KEY)
        except SenoritaError as error:
            _say_which(error, len(records))
            raise
        return [read_record(raw) for raw in added.raws]

    def get(self, key: Any = ..., /, **values: Any) -> Record | None:
        """The record with this key, or ``None`` if there is none:
        ``get("Desk lamp")``.

        Also the first record that matches a condition, ``get(t"price > {limit}")``,
        or that has these values, ``get(email=address)``. ``where()`` finds all of
        them.
        """
        if key is ...:
            if not values:
                raise ValidationError(
                    'get() needs a key, get("Desk lamp"), or fields with their values, '
                    "get(email=address)"
                )
            return self._first(None, values)
        if isinstance(key, (Template, Condition)):
            return self._first(key, values)
        if values:
            raise ValidationError(
                "a key finds one record by itself. For more conditions use where(...).first()"
            )
        if key is None:
            return None  # no record has this key
        while True:
            name = self._key
            _check_id(key, name)
            is_key, found = self._find_by_key({name: key}, name, key, None, None, "record")
            if is_key:
                record: Record | None = found
                return record

    def _first(self, what: Template | Condition | None, values: dict[str, Any]) -> Record | None:
        """``where(what, **values).first()``, without a selection."""
        spec = filter_of(what, values)
        record: Record | None = self._find_one(spec, None, None, 0, None, None, "record")
        return record

    @overload
    def update(self, function: Callable[Concatenate[Any, P], R], /) -> Changing[P, R]: ...
    @overload
    def update(self, change: Template = ..., /, *changes: Any, **values: Any) -> NoReturn: ...
    def update(self, /, *changes: Any, **values: Any) -> Any:
        """For the line above a function that changes records::

            @db.products.update
            def sell(product, pieces):
                product.stock -= pieces
                db.orders.add(product=product.name, pieces=pieces)


            sell("Desk lamp", 2)

        The function gets a record, which it can change, and then its own arguments.
        It is called with the key of the record, or with the record itself, and
        gives back what the function returns. Called with a condition, as in
        ``discount(t"'office' in tags", 10)``, or with a selection, it goes through
        all records that match, and gives back how many they were.

        All of its changes are stored together, also those in other collections, or
        none if there is an error: it is a transaction (see
        :meth:`Database.transaction`), and runs again if somebody else has changed
        the same records in the meantime.

        To give records new values, a function is not needed:
        ``where(...).update(price=30)`` does it (see :meth:`Selection.update`).
        ``db.products.update(price=30)`` is refused, so that a forgotten ``where()``
        cannot change everything. ``all().update(price=30)`` is for every record.
        """
        if len(changes) == 1 and not values and callable(changes[0]):
            return changing(self, changes[0])
        raise every_record(self, "change", "update(...)")

    def rule(self, function: Rule = ..., /) -> Rule:  # type: ignore[assignment]
        """For the line above a function that says whether a record may be stored::

            @db.products.rule
            def stock_must_not_be_negative(product):
                return product.stock >= 0

        From then on, this program asks it about every record before it is stored
        here, whichever method stores it. If the answer is ``False``, or another value
        that counts as false, nothing is stored, and the error is made of the
        function's name: ``products: stock must not be negative``. A rule may also
        raise an error of its own. One that returns nothing (``None``) accepts the
        record.

        It gets the record as it would be, and can read others, but not change any.
        Records that are stored already are only checked when they change. It goes by
        the collection's name, so after a :meth:`rename` it needs the new one.
        """
        return with_rule(self, function)

    def delete(self, /, *what: Any, **values: Any) -> NoReturn:
        """Refused, so that a forgotten ``where()`` cannot delete everything: use
        :meth:`Selection.delete` as ``where(...).delete()``, or ``all().delete()``
        for every record."""
        raise every_record(self, "delete", "delete()")

    # --- create ---------------------------------------------------------------------

    def insert_one(self, record: Mapping[str, Any]) -> InsertOneResult:
        """Insert one record. ``_id`` is generated (UUIDv7) when missing.
        (A collection can have another key: see ``Database.create_collection()``.)

        The caller's dict is not modified.
        """
        return InsertOneResult(self._insert([record]).ids[0])

    def insert_many(self, records: Iterable[Mapping[str, Any]]) -> InsertManyResult:
        """Insert records atomically: if any one fails, none is inserted. A note of
        the error says which one it was."""
        if isinstance(records, (Mapping, str, bytes)):
            raise ValidationError("insert_many needs an iterable of records, not a single record")
        records = list(records)
        try:
            return InsertManyResult(self._insert(records).ids)
        except SenoritaError as error:
            _say_which(error, len(records))
            raise

    def _insert(self, records: list[Any], new: str = _catalog.DEFAULT_KEY) -> _New:
        """Insert ``records``, all or none of them. If the collection does not
        exist, it is created with the key ``new``."""
        _are_records(records)
        if not records:
            with self._ctx._read():  # which finds out whether there is still a cluster
                return _New([], [], [])
        # Encode outside the lock.
        key, added = self._for_key(partial(self._encode_new, records), new)
        cluster = self._db.cluster

        def op(view: Snapshot, batch: WriteBatch) -> None:
            nonlocal key, added
            layout = self._layout(view)
            now = new if layout is None else layout.key
            if now != key:  # the collection was made again, or is another one
                key, added = now, self._encode_new(records, now)
            _, keys, raws = added
            if layout is None:
                tree = cluster._ensure_collection(view, batch, self._db.name, self._name, new)
                taken = False
            else:
                tree = layout.tree
                taken = _indexes.any_of(view, tree, keys)
            writer = self._index_writer(view, batch, layout)
            rules = rules_of(self)
            if rules:
                obey(self, rules, raws)
            if not taken:
                batch.put_many(tree, keys, raws)
                if not writer.active:
                    return
            if taken or len(keys) == 1 or not writer.add(keys, raws):
                n = 0
                try:
                    for n, (pk, raw) in enumerate(zip(keys, raws, strict=True)):
                        expired = None
                        if taken:
                            expired = self._check_unique(view, tree, key, added.ids[n], pk, writer)
                            batch.put(tree, pk, raw)
                        writer.change(pk, expired, raw)
                except DuplicateKeyError as error:
                    error._at = (n,)
                    raise
            self._store_specs(batch, layout, writer)

        with Timer(self, "insert", records=len(records)):
            self._ctx._write(op)
        return added

    def _insert_or_replace(self, records: list[Any]) -> int:
        """Insert ``records``, or put them in the place of those that have the same key:
        all or none of them, one after another. Returns how many were replaced."""
        _are_records(records)
        key, prepared = self._for_key(partial(self._prepare_each, records))
        cluster = self._db.cluster

        def op(view: Snapshot, batch: WriteBatch) -> int:
            nonlocal key, prepared
            layout = self._layout(view)
            now = _catalog.DEFAULT_KEY if layout is None else layout.key
            if now != key:  # the collection was made again, or is another one
                key, prepared = now, self._prepare_each(records, now)
            if layout is None:
                tree = cluster._ensure_collection(view, batch, self._db.name, self._name, now)
            else:
                tree = layout.tree
            writer = self._index_writer(view, batch, layout)
            rules = rules_of(self)
            if rules:
                obey(self, rules, [p.raw for p in prepared])
            replaced = 0
            before: dict[bytes, _Prepared] = {}  # what this wrote: a key can come twice
            try:
                for p in prepared:
                    raw = view.get(tree, p.key)
                    if p.key in before:
                        raw = before[p.key].raw
                        replaced += 1
                    elif raw is not None and not writer.expired(raw):
                        replaced += 1
                    if raw != p.raw:
                        batch.put(tree, p.key, p.raw)
                        writer.change(p.key, raw, p.raw)
                    before[p.key] = p
            except DuplicateKeyError as error:
                error._at = (_position(prepared, p),)
                raise
            self._store_specs(batch, layout, writer)
            return replaced

        with Timer(self, "insert", records=len(records)):
            return self._ctx._write(op)

    def _encode_new(self, records: list[Any], key: str) -> _New:
        """Check and encode ``records``."""
        config = self._db.cluster.config
        size, depth = config.max_record_size, config.max_nesting_depth
        new = _New(*new_records(records, 0, key, size, depth))
        ids, keys, raws = new
        while (n := len(ids)) < len(records):  # there are many, or unusual ones
            some = new_records(records, n, key, size, depth)
            if some[0]:
                for these, more in zip(new, some, strict=True):
                    these += more
                continue
            try:  # it is not one of the usual ones, or there is an error in it
                p = self._prepare(records[n], key)
            except SenoritaError as error:
                error._at = (n,)
                raise
            ids.append(p.record_id)
            keys.append(p.key)
            raws.append(p.raw)
        if len(set(keys)) < len(keys):
            seen: dict[bytes, int] = {}
            for i, pk in enumerate(keys):
                other = seen.setdefault(pk, i)
                if other != i:
                    twice = DuplicateKeyError(
                        f"duplicate {key} in the batch: records {other} and {i} (counted from 0)",
                        key=ids[i],
                    )
                    twice._at = (other, i)
                    raise twice
        return new

    def _prepare_each(self, records: list[Any], key: str) -> list[_Prepared]:
        prepared: list[_Prepared] = []
        try:
            for record in records:
                prepared.append(self._prepare(record, key))
        except SenoritaError as error:
            error._at = (len(prepared),)
            raise
        return prepared

    # --- read -----------------------------------------------------------------------

    def find(
        self,
        filter: Filter = None,
        projection: Projection = None,
        *,
        sort: Any = None,
        skip: int = 0,
        limit: int = 0,
        hint: str | None = None,
        after: str | None = None,
        timeout: Timeout = None,
    ) -> Cursor:
        """Return a lazy cursor over matching records (``limit=0`` means no limit).

        ``filter`` is a dict (``{"status": "new"}``) or a condition built with
        ``F`` (``F.price < 100``). Operators in a dict need ``trusted()``, so
        that outside input cannot become one (``strict_values``).

        ``sort`` is a field, ``"price"``, or ``"-price"`` for the highest first, or a
        list of them. Without it, the order is unspecified (pages go in ``_id`` order).
        ``after`` continues from a previous page's ``cursor.last_token``.
        ``hint`` forces a plan: an index name, ``"_id_"`` or ``"$natural"``.
        """
        return Cursor(
            self,
            filter,
            projection,
            sort=sort,
            skip=skip,
            limit=limit,
            hint=hint,
            after=after,
            budget=self._budget(timeout),
        )

    def find_one(
        self,
        filter: Filter = None,
        projection: Projection = None,
        *,
        sort: Any = None,
        skip: int = 0,
        hint: str | None = None,
        timeout: Timeout = None,
    ) -> dict[str, Any] | None:
        """The first record ``find()`` would return with the same arguments, or
        ``None``."""
        args = (filter, projection, sort, skip, hint, timeout)
        found: dict[str, Any] | None = self._find_one(*args)
        return found

    def _find_one(
        self,
        filter: Filter,
        projection: Projection,
        sort: Any,
        skip: int,
        hint: str | None,
        timeout: Timeout,
        shape: _planner.Shape = "dict",
    ) -> Any:
        if sort is None and hint is None and skip == 0:
            if isinstance(filter, (Condition, Template)):
                filter = filter_spec(filter)
            if type(filter) is dict and len(filter) == 1:
                [(name, value)] = filter.items()
                if _plain_id(value := _bare(value)):
                    place = None
                    if name != self._key:
                        place = self._db.cluster._plans.place(self._catalog_key, name)
                    if name == self._key or place is not None:
                        done, found = self._find_by_key(
                            filter, name, value, projection, timeout, shape, place
                        )
                        if done:
                            return found
        return self._find_first(filter, projection, sort, skip, hint, timeout, shape)

    def _find_first(
        self,
        filter: Filter,
        projection: Projection,
        sort: Any,
        skip: int,
        hint: str | None,
        timeout: Timeout,
        shape: _planner.Shape,
    ) -> Any:
        """``find(...).limit(1)`` without a cursor (M6 design, step 4): the same
        checks in the same order, the same plan, and it is counted, timed and
        logged the same way. Only the cursor's machinery is left out."""
        budget = self._budget(timeout)
        spec = None if filter is None else filter_spec(filter)
        query = self._compiled(spec)
        key, projected = self._projection(projection)
        skip = _count_arg("skip", skip)
        order = None if sort is None else normalize_sort(sort)
        self._db.cluster._check_open()  # as a cursor does, before its clock starts
        budget.start()
        error: Exception | None = None
        try:
            with self._ctx._read() as view:
                layout = self._layout(view)
                if layout is None:
                    return None
                if layout.key != key:
                    projected = compiled_projection(projection, layout.key)
                decode, finish = _planner.decoding(
                    projected, query.fields, order, layout.expiring, shape
                )
                found = _planner.execute(
                    view,
                    layout.tree,
                    query.plan(
                        self._ctx, view, layout, order, hint, stop=skip + 1, check=budget.check
                    ),
                    query.pred,
                    order,
                    skip,
                    1,
                    budget,
                    alive=self._alive(layout.expiring) if layout.expiring else None,
                    matcher_of=query.matcher,
                    decode=decode,
                )
                try:
                    match = next(found, None)
                finally:
                    found.close()
                if match is None:
                    return None
                return match[2] if finish is None else finish(match[2])
        except Exception as exc:
            error = exc
            raise
        finally:
            took = int((monotonic() - budget.began) * 1e9)
            shown_sort = None if order is None else {".".join(p): way for p, way in order}
            details = {"filter": spec, "sort": shown_sort}
            self._db.cluster._metrics.finish("find", took, error, self, budget, details)

    def _find_by_key(
        self,
        filter: dict[str, Any],
        name: str,
        value: Any,
        projection: Projection,
        timeout: Timeout,
        shape: _planner.Shape,
        place: _plans.Known | None = None,
    ) -> tuple[bool, Any]:
        """``find_one({name: value})`` without a planner or a cursor (M6 design,
        step 2): the record by its key, or by the index that ``place`` tells
        (``Plans.place()``). It is counted, timed and logged as the find that it is,
        and its plan is the one the planner would choose.

        ``(False, None)``, and nothing is counted, if it has to go the usual way:
        ``name`` is not the collection's key, or that is no longer the place."""
        budget = self._budget(timeout)
        entry = encode_key(value, self._naive)
        key, projected = self._projection(projection)
        if place is None and key != name:
            return False, None
        budget.start()
        error: Exception | None = None
        done = True
        keys = records = returned = 0
        try:
            with self._ctx._look() as view:
                if monotonic() > budget.deadline:
                    raise budget.out_of_time()
                layout = self._layout(view)
                raw: bytes | None = None
                if place is not None:
                    known, plan, [(_, way)] = place
                    assert plan.index is not None
                    if layout is not known or layout.key != key:
                        done = False
                        return False, None
                    lo, hi, _ = _planner.points_range([(entry, way)])
                    rows, _, _, keys, rest = view.select(
                        plan.index.tree, lo, hi, limit=1, looks=_LOOKS, records=layout.tree
                    )
                    if rows:
                        [(_, raw)] = rows
                    elif rest is not None:
                        done = False
                        return False, None
                elif layout is not None:
                    if layout.key != name:
                        done = False
                        return False, None
                    keys, raw = 1, view.get(layout.tree, entry)
                if layout is None or raw is None:
                    return True, None
                records = 1
                ttl = layout.expiring
                decode, finish = _planner.decoding(projected, (), None, ttl, shape)
                doc = decode(raw)
                if ttl and _ttl.is_expired(ttl, doc, self._ctx._now()):
                    done = place is None  # or there may be another one
                    return done, None
                returned = 1
                return True, doc if finish is None else finish(doc)
        except Exception as exc:
            error = exc
            raise
        finally:
            if done:
                took = int((monotonic() - budget.began) * 1e9)
                metrics = self._db.cluster._metrics
                if metrics.slow(took):  # nobody else asks how it was found
                    plan = _planner.Plan(kind="IDHACK") if place is None else place[1]
                    budget.stats = stats = _planner.explain_of(plan)
                    stats.keys_examined, stats.records_examined = keys, records
                    stats.returned = returned
                metrics.finish("find", took, error, self, budget, {"filter": filter, "sort": None})

    def aggregate(
        self,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        hint: str | None = None,
        timeout: Timeout = None,
    ) -> AggregationCursor:
        """Run an aggregation pipeline: a list of stages, such as
        ``{"$match": {"status": "paid"}}``.

        ``$match``, ``$sort``, ``$skip`` and ``$limit`` at its start use indexes.
        """
        return AggregationCursor(self, pipeline, hint, self._budget(timeout))

    def export_ndjson(self, target: Any, filter: Filter = None) -> int:
        """Write matching records as NDJSON (extended JSON) in ``_id`` order: all as
        they were at one moment, whatever others write meanwhile.

        ``target`` is a file path or a text file. Memory use stays constant,
        and there is no time limit. Returns the number of records written.
        """
        return _ndjson.export_ndjson(self, target, filter)

    def import_ndjson(
        self,
        source: Any,
        *,
        batch_size: int = 1000,
        mode: str = "insert",
        start_line: int = 1,
    ) -> ImportResult:
        """Insert records from NDJSON (extended JSON), in atomic batches.

        ``source`` is a file path or an open file. ``mode="replace"`` replaces the
        records whose ``_id`` exists already. If a batch fails, a note of the
        error says which line it was, how many records were imported before the
        batch, and with which ``start_line`` to go on.
        """
        return _ndjson.import_ndjson(
            self, source, batch_size=batch_size, mode=mode, start_line=start_line
        )

    def count(self, filter: Filter = None, *, timeout: Timeout = None) -> int:
        """How many records match ``filter``; without one, how many there are.
        It uses indexes as :meth:`find` does."""
        budget = self._budget(timeout)
        with Timer(self, "count", budget, filter=filter):
            budget.start()
            with self._ctx._read() as view:
                layout = self._layout(view)
                if layout is None:
                    self._compile_filter(filter)  # still report an invalid filter
                    return 0
                if filter is None or not filter_spec(filter):
                    ttl = layout.expiring
                    if all(spec.ready for spec in ttl):
                        gone = 0
                        if ttl:
                            gone = _ttl.count_expired(view, ttl, self._ctx._now(), budget.check)
                        return view.count(layout.tree, budget.check) - gone
            return Cursor(self, filter, budget=budget, running=True)._count()

    def distinct(self, field: str, filter: Filter = None, *, timeout: Timeout = None) -> list[Any]:
        """The different values of ``field``, in order. An array counts for each of
        its elements."""
        found = Selection(self)
        found._filter = None if filter is None else filter_spec(filter)
        values: list[Any] = found._answer("distinct", field, "distinct", timeout)
        return values

    # --- update ---------------------------------------------------------------------

    def update_one(
        self,
        filter: Filter,
        update: Update,
        *,
        upsert: bool = False,
        sort: Any = None,
        timeout: Timeout = None,
    ) -> UpdateResult:
        """Change the first record that matches, with update operators such as
        ``{"$set": {"status": "paid"}}``. ``sort`` says which one is the first.

        With ``upsert=True``, a record is inserted if none matches: the values
        that ``filter`` compares with for equality, changed by ``update``.
        """
        out = self._update(
            filter, update, many=False, upsert=upsert, sort=sort, timeout=timeout, returning=False
        )
        return UpdateResult(out.matched, out.modified, out.upserted_id)

    def update_many(
        self,
        filter: Filter,
        update: Update,
        *,
        upsert: bool = False,
        timeout: Timeout = None,
    ) -> UpdateResult:
        """Change every record that matches, all of them in one commit (see
        :meth:`update_one`)."""
        out = self._update(
            filter, update, many=True, upsert=upsert, sort=None, timeout=timeout, returning=False
        )
        return UpdateResult(out.matched, out.modified, out.upserted_id)

    def replace_one(
        self,
        filter: Filter,
        replacement: Mapping[str, Any],
        *,
        upsert: bool = False,
        sort: Any = None,
        timeout: Timeout = None,
    ) -> UpdateResult:
        """Replace a whole record, keeping its ``_id``. With ``sort``, the
        first match in that order is the one replaced."""
        out = self._replace(
            filter, replacement, upsert=upsert, sort=sort, timeout=timeout, returning=False
        )
        return UpdateResult(out.matched, out.modified, out.upserted_id)

    def find_one_and_replace(
        self,
        filter: Filter,
        replacement: Mapping[str, Any],
        *,
        projection: Projection = None,
        sort: Any = None,
        upsert: bool = False,
        return_document: ReturnDocument = ReturnDocument.BEFORE,
        timeout: Timeout = None,
    ) -> dict[str, Any] | None:
        """Atomically replace one record, keeping its ``_id``, and return it as
        :meth:`find_one_and_update` does."""
        self._projection(projection)  # an error must not come after the change
        out = self._replace(
            filter, replacement, upsert=upsert, sort=sort, timeout=timeout, returning=True
        )
        doc = out.after if return_document is ReturnDocument.AFTER else out.before
        return self._projected(doc, projection)

    def _replace(
        self,
        filter: Filter,
        replacement: Mapping[str, Any],
        *,
        upsert: bool,
        sort: Any,
        timeout: Timeout,
        returning: bool,
    ) -> _Outcome:
        if not isinstance(replacement, Mapping):
            raise ValidationError("replacement must be a dict")
        if any(isinstance(k, str) and k.startswith("$") for k in replacement):
            raise ValidationError("replacement must not contain operators; use update_one()")
        naive = self._naive

        def replaces(key: str) -> Change:
            def change(doc: dict[str, Any], is_insert: bool) -> dict[str, Any]:
                if is_insert:  # doc: what the filter compares with
                    given = {key: doc[key]} if key in doc else {}
                    return given | dict(replacement)
                if key in replacement and encode_key(replacement[key], naive) != encode_key(
                    doc[key], "utc"
                ):
                    raise ValidationError(key_stays(key))
                return {key: doc[key], **{k: v for k, v in replacement.items() if k != key}}

            return change, None

        return self._modify(
            filter,
            replaces,
            many=False,
            sort=sort,
            upsert=upsert,
            timeout=timeout,
            returning=returning,
        )

    def find_one_and_update(
        self,
        filter: Filter,
        update: Update,
        *,
        projection: Projection = None,
        sort: Any = None,
        upsert: bool = False,
        return_document: ReturnDocument = ReturnDocument.BEFORE,
        timeout: Timeout = None,
    ) -> dict[str, Any] | None:
        """Atomically update one record and return it: as it was before, or, with
        ``return_document=ReturnDocument.AFTER``, as it is now.

        Returns ``None`` if there is no such record: none matched, or an upsert
        inserted one, which did not exist before.
        """
        self._projection(projection)  # an error must not come after the change
        out = self._update(
            filter, update, many=False, upsert=upsert, sort=sort, timeout=timeout, returning=True
        )
        doc = out.after if return_document is ReturnDocument.AFTER else out.before
        return self._projected(doc, projection)

    def _update(
        self,
        filter: Filter,
        update: Update,
        *,
        many: bool,
        upsert: bool,
        sort: Any,
        timeout: Timeout,
        returning: bool,
        skip: int = 0,
        limit: int | None = None,
    ) -> _Outcome:
        config = self._db.cluster.config

        def updates(key: str) -> Change:
            updater = compile_update(update, config, key)

            def change(doc: dict[str, Any], is_insert: bool) -> dict[str, Any]:
                updater(doc, is_insert)
                return doc

            return change, updater.fields

        return self._modify(
            filter,
            updates,
            many=many,
            sort=sort,
            upsert=upsert,
            timeout=timeout,
            update=update,
            returning=returning,
            skip=skip,
            limit=limit,
        )

    # --- delete ---------------------------------------------------------------------

    def delete_one(
        self, filter: Filter, *, sort: Any = None, timeout: Timeout = None
    ) -> DeleteResult:
        """Delete the first record that matches. ``sort`` says which one is the
        first."""
        return DeleteResult(self._delete(filter, many=False, sort=sort, timeout=timeout)[0])

    def delete_many(self, filter: Filter, *, timeout: Timeout = None) -> DeleteResult:
        """Delete every matching record. ``delete_many({})`` empties the collection
        (``truncate()`` does it at once, whatever its size)."""
        return DeleteResult(self._delete(filter, many=True, sort=None, timeout=timeout)[0])

    def find_one_and_delete(
        self,
        filter: Filter,
        *,
        projection: Projection = None,
        sort: Any = None,
        timeout: Timeout = None,
    ) -> dict[str, Any] | None:
        """Atomically delete one record and return it, or ``None`` if none
        matches."""
        self._projection(projection)  # an error must not come after the change
        _, deleted = self._delete(filter, many=False, sort=sort, timeout=timeout)
        return self._projected(deleted, projection)

    def _delete(
        self,
        filter: Filter,
        *,
        many: bool,
        sort: Any,
        timeout: Timeout,
        skip: int = 0,
        limit: int | None = None,
    ) -> tuple[int, dict[str, Any] | None]:
        """Delete one or all matches, or those that ``skip`` and ``limit`` leave of
        them; returns how many, and the last one deleted."""
        if filter is None:
            raise ValidationError("delete needs a filter; use {} to match every record")
        query = self._query(filter, sort, limit if many else 1, skip)
        budget = self._budget(timeout)

        def op(view: Snapshot, batch: WriteBatch) -> tuple[int, dict[str, Any] | None]:
            layout = self._layout(view)
            tree = None if layout is None else layout.tree
            writer: _indexes.IndexWriter | None = None
            deleted, last = 0, None
            # As they are found: the matches may not all fit in memory.
            for key, raw, doc in query(view, budget, layout):
                if writer is None:
                    writer = self._index_writer(view, batch, layout)
                batch.delete(tree, key)  # type: ignore[arg-type]
                writer.change(key, raw, None)
                deleted, last = deleted + 1, doc
            return deleted, last

        with Timer(self, "delete", budget, filter=filter):
            budget.start()
            return self._ctx._write(op)

    def _delete_expired(self, limit: int) -> int:
        """Delete up to ``limit`` expired records. Returns how many."""

        def op(view: Snapshot, batch: WriteBatch) -> int:
            layout = self._layout(view)
            ttl = [] if layout is None else [s for s in layout.expiring if s.ready]
            if layout is None or not ttl:
                return 0
            tree = layout.tree
            writer = self._index_writer(view, batch, layout)
            now = self._ctx._now()
            done: set[bytes] = set()
            for spec in ttl:
                for pk in _ttl.expired_keys(view, spec, now):
                    if len(done) == limit:
                        break
                    raw = None if pk in done else view.get(tree, pk)
                    if raw is not None:
                        batch.delete(tree, pk)
                        writer.change(pk, raw, None)
                        done.add(pk)
            return len(done)

        return self._ctx._write(op)

    # --- indexes ----------------------------------------------------------------------

    def create_index(
        self,
        keys: Any,
        *,
        unique: bool = False,
        name: str | None = None,
        expire_after: float | str | None = None,
    ) -> str:
        """Create an index and return its name.

        ``keys`` is ``"field"``, or several: ``["a", "-b"]``, ``[("a", ASC), ("b", DESC)]``
        or ``{"a": 1, "b": -1}``. A field that holds an array is indexed by each of its
        elements.

        With ``unique=True``, no two records can have the same values. A write
        that would change that raises ``DuplicateKeyError``, and so does this
        call if there are such records already. Only values that are there are
        compared: any number of records can be without one (the field is missing,
        ``None`` or an empty list), also without one of several.

        Reads and writes go on while the index is built, and queries use it once
        it is complete. Creating an identical index again does nothing. Not
        allowed inside a transaction.

        With ``expire_after`` (seconds, or text such as ``"30m"`` or ``"7d"``),
        records expire that long after the date and time in the field, which
        must be the only one. They are hidden at once and deleted soon after. A
        record without a date there never expires.
        """
        return self._create_index(_indexes.normalize_fields(keys), unique, name, expire_after)

    def _create_index(
        self,
        fields: _indexes.Fields,
        unique: bool,
        name: str | None,
        expire_after: float | str | None,
        *,
        setup: bool = False,
    ) -> str:
        """``setup``: the setup file asks for it."""
        key = self._look()
        seconds = _expiry(fields, expire_after, key)
        if fields == ((key, 1),):
            return _indexes.ID_INDEX  # the primary tree already is this index
        name = _indexes.validate_name(name or _indexes.default_name(fields))
        if name == _indexes.ID_INDEX:
            raise ValidationError(f"index name {shown(name)} is reserved")
        self._no_index_changes_in_transactions()
        auto = self._db.cluster._auto
        self._db.create_collection(self._name, exist_ok=True)

        # 1. Register the index as "building", in its own tree. From then on,
        # every write to the collection maintains it.
        def register(view: Snapshot, batch: WriteBatch) -> tuple[_indexes.IndexSpec, int] | None:
            meta = self._meta(view)
            if meta is None:
                raise CollectionNotFound(f"{self.full_name} was dropped")
            specs = _indexes.specs_of(meta)
            for spec in specs:
                same = spec.fields == fields and spec.unique == unique
                if spec.name == name:
                    if same and spec.expire_after != seconds:
                        raise AlreadyExistsError(
                            f"index {shown(name)} on {self.full_name} exists with another "
                            "expire_after: use set_expire_after()"
                        )
                    if same:
                        return None
                    raise AlreadyExistsError(
                        f"index {shown(name)} already exists on {self.full_name} with other keys"
                    )
                if spec.fields == fields:
                    raise AlreadyExistsError(
                        f"index {shown(spec.name)} on {self.full_name} already has these keys"
                    )
            if len(specs) >= _indexes.MAX_INDEXES:
                raise ResourceLimitExceeded(
                    f"{self.full_name} already has {_indexes.MAX_INDEXES} indexes"
                )
            spec = _indexes.IndexSpec(
                name=name,
                fields=fields,
                unique=unique,
                tree=_catalog.allocate_tree(view, batch),
                state="building",
                expire_after=seconds,
                setup=setup,
            )
            self._store_meta(batch, _indexes.with_specs(meta, [*specs, spec]))
            return spec, int(meta["tree"])

        registered = auto._write(register)
        if registered is not None:
            self._fill_index(*registered)
        return name

    def _rebuild_index(self, name: str) -> None:
        """Build an index again from the records, in a new tree. Until that is
        done, queries do without it."""

        def replace_it(view: Snapshot, batch: WriteBatch) -> tuple[_indexes.IndexSpec, int]:
            meta = self._meta(view)
            specs = _indexes.specs_of(meta)
            old = next((s for s in specs if s.name == name), None)
            if meta is None or old is None:
                raise NotFound(f"index {shown(name)} not found on {self.full_name}")
            _catalog.drop_index(view, batch, old.tree)
            tree = _catalog.allocate_tree(view, batch)
            new = replace(old, tree=tree, state="building", multikey=False, texts=True)
            specs = [new if s is old else s for s in specs]
            self._store_meta(batch, _indexes.with_specs(meta, specs))
            return new, int(meta["tree"])

        self._fill_index(*self._db.cluster._auto._write(replace_it))

    def _fill_index(self, spec: _indexes.IndexSpec, tree: TreeId) -> None:
        """Steps 2 and 3 of creating an index. If they fail, it is removed."""
        name = spec.name
        # 2. Index the existing records in chunks.
        try:
            built = self._build_index(spec, tree)
        except BaseException:
            self._remove_index(name, spec.tree)
            raise

        # 3. Mark it ready, for queries to use.
        def finish(view: Snapshot, batch: WriteBatch) -> None:
            meta = self._meta(view)
            current = _indexes.specs_of(meta)
            if meta is None or not any(s.tree == spec.tree for s in current):
                raise InvalidOperation(f"index {shown(name)} was dropped while it was being built")
            done = [
                replace(s, state="ready", multikey=s.multikey or built.multikey)
                if s.tree == spec.tree
                else s
                for s in current
            ]
            self._store_meta(batch, _indexes.with_specs(meta, done))

        self._db.cluster._auto._write(finish)

    def set_expire_after(self, name: str, expire_after: float | str | None) -> None:
        """Change when records expire by the index ``name``, or, with ``None``,
        that they do (see :meth:`create_index`)."""
        self._no_index_changes_in_transactions()
        self._change_index(
            name,
            lambda spec: replace(spec, expire_after=_expiry(spec.fields, expire_after, self._key)),
        )

    def _change_index(
        self, name: str, change: Callable[[_indexes.IndexSpec], _indexes.IndexSpec]
    ) -> None:
        def op(view: Snapshot, batch: WriteBatch) -> None:
            meta = self._meta(view)
            specs = _indexes.specs_of(meta)
            old = next((s for s in specs if s.name == name), None)
            if meta is None or old is None:
                raise NotFound(f"index {shown(name)} not found on {self.full_name}")
            specs = [change(old) if s is old else s for s in specs]
            self._store_meta(batch, _indexes.with_specs(meta, specs))

        self._db.cluster._auto._write(op)

    def _build_index(self, spec: _indexes.IndexSpec, tree: TreeId) -> _indexes.IndexSpec:
        """Fill ``spec`` from the existing records; returns it with what they
        say about it (``multikey``).

        Runs in chunks, each its own transaction, while other writes go on.
        Writers maintain the index too: they index every record they write.
        A chunk checks the records it indexed, so if a writer changed one
        after the chunk read it, the chunk conflicts and runs again on a newer
        snapshot. (Watching the index entries alone is not enough: removing an
        entry the chunk has not written yet writes nothing to conflict with.)
        A large chunk costs less for each record, but conflicts more often, and
        its entries may be more than one commit can hold: so every other try of
        it has fewer records.
        If the process dies midway, the index is still "building" and is
        removed when the cluster opens again. So a chunk need not be on the disk
        before the next one: the last step of the creation waits for all of them.

        A record that has expired is in the way of no other one: if both have the
        same value in a unique index, it goes.
        """
        auto = self._db.cluster._auto
        lo: bytes | None = None
        tried = size = _BUILD_CHUNK

        def chunk(view: Snapshot, batch: WriteBatch) -> tuple[bytes | None, _indexes.IndexSpec]:
            nonlocal tried, size
            layout = self._layout(view)
            if layout is None or not any(s.tree == spec.tree for s in layout.specs):
                raise InvalidOperation(
                    f"index {shown(spec.name)} was dropped while it was being built"
                )
            tried, size = size, max(size // 4, 1)
            rows, resume = view.chunk(tree, lo, None, limit=tried)
            writer = self._index_writer(view, batch, layout)
            keys, raws = [key for key, _ in rows], [raw for _, raw in rows]
            # The entries come from these versions of the records: conflict if a
            # writer changed or deleted one of them since the snapshot.
            batch.check_many(tree, keys)
            if not writer.add(keys, raws, [spec]):
                for key, raw in rows:
                    try:
                        writer.change(key, None, raw, [spec])
                    except DuplicateKeyError:
                        if not writer.expired(raw):
                            raise
                        batch.delete(tree, key)
                        writer.change(key, raw, None)
            return resume, writer.now(spec)

        while True:
            try:
                lo, spec = auto._write(chunk, sync=False)
            except ResourceLimitExceeded:
                if tried == 1:
                    raise
                continue
            if lo is None:
                return spec
            size = min(size * 8, _BUILD_CHUNK)

    def _remove_index(self, name: str, tree: TreeId | None = None) -> bool:
        """Remove the index ``name``, if there is one (and it is still the one in
        ``tree``)."""

        def op(view: Snapshot, batch: WriteBatch) -> bool:
            meta = self._meta(view)
            specs = _indexes.specs_of(meta)
            gone = next((s for s in specs if s.name == name and tree in (None, s.tree)), None)
            if meta is None or gone is None:
                return False
            _catalog.drop_index(view, batch, gone.tree)
            self._store_meta(batch, _indexes.with_specs(meta, [s for s in specs if s is not gone]))
            return True

        return self._db.cluster._auto._write(op)

    def drop_index(self, name: str) -> None:
        """Drop the index called ``name``."""
        if name == _indexes.ID_INDEX:
            raise ValidationError("the index on the key cannot be dropped")
        self._no_index_changes_in_transactions()
        if not self._remove_index(name):
            raise NotFound(f"index {shown(name)} not found on {self.full_name}")

    def drop_indexes(self) -> None:
        """Drop every index except the one on the key (``_id``)."""
        self._no_index_changes_in_transactions()
        for spec in self._specs():
            self._remove_index(spec.name)

    def list_indexes(self) -> list[dict[str, Any]]:
        """Every index that is complete, the built-in one on the collection's key
        (``_id``) first. Each has a ``name``, its ``key`` (pairs of a field and a
        direction), ``unique``, ``multikey`` (whether a field held an array) and,
        if it was given, ``expire_after`` in seconds."""
        specs = self._specs()
        on_key = [(self._key, 1)]
        return [
            {"name": _indexes.ID_INDEX, "key": on_key, "unique": True, "multikey": False},
            *(s.describe() for s in specs if s.ready),
        ]

    # --- collection-level operations --------------------------------------------------

    def drop(self) -> bool:
        """Drop the collection with its records and indexes. Returns False if it
        did not exist."""
        return self._db.drop_collection(self._name)

    def truncate(self) -> int:
        """Delete every record but keep the collection. Returns how many were removed."""

        def op(view: Snapshot, batch: WriteBatch) -> int:
            layout = self._layout(view)
            if layout is None:
                return 0
            # An index that is made at this moment is not among these.
            _catalog.check_coll(batch, self._db.name, self._name, self._catalog_key)
            batch.drop_tree(layout.tree)
            for spec in layout.specs:
                batch.drop_tree(spec.tree)
            return view.count(layout.tree)

        return self._ctx._write(op)

    def rename(self, new_name: str) -> Collection:
        """Rename within the same database. Returns a handle with the new name."""
        return self._db._rename_collection(self._name, new_name)

    def exists(self) -> bool:
        """Whether the collection exists. Making a handle does not create it."""
        with self._ctx._read() as view:
            return _catalog.coll_layout(view, self._catalog_key) is not None

    def stats(self) -> dict[str, Any]:
        """``records``: how many there are, and ``size_bytes``: how many bytes they
        take as they are stored. This reads every record."""
        with self._ctx._read() as view:
            tree = self._tree(view)
            if tree is None:
                return {"name": self.full_name, "records": 0, "size_bytes": 0}
            size = 0
            lo: bytes | None = None
            while True:
                rows, lo = view.chunk(tree, lo, limit=1000)
                size += sum(len(raw) for _, raw in rows)
                if lo is None:
                    break
            return {"name": self.full_name, "records": view.count(tree), "size_bytes": size}

    # --- internals --------------------------------------------------------------------

    @property
    def _naive(self) -> Any:
        return self._db.cluster.config.naive_datetime

    def _compile_filter(self, filter: Filter) -> Predicate:
        """Validate ``filter`` by the cluster's rules. Every filter goes through
        here, or through ``_compiled``."""
        return compile_filter(filter, self._db.cluster.config)

    def _compiled(self, spec: Mapping[str, Any] | None) -> _plans.Compiled:
        """``spec`` (from ``filter_spec``) validated by the cluster's rules and
        compiled, with the plans made for it: from the plan cache if it was
        compiled before."""
        return self._db.cluster._plans.compiled(self._catalog_key, spec)

    def _budget(self, timeout: Timeout) -> Budget:
        """The limits of one operation."""
        config = self._db.cluster.config
        seconds = config.query_timeout
        if timeout is not None:
            try:
                seconds = parse_duration(timeout)
            except ConfigurationError:
                raise ValidationError(
                    "timeout must be a positive number of seconds, or text such as '5s' or 'inf'"
                ) from None
        return Budget(seconds, config.sort_memory_limit)

    @property
    def _ctx(self) -> Context:
        return self._db._ctx

    def _alive(self, expiring: Sequence[_indexes.IndexSpec]) -> Predicate | None:
        """Whether no index of ``expiring`` (``Layout.expiring``) says a record
        is expired; ``None`` when none can say so."""
        if not expiring:
            return None
        now = self._ctx._now()
        return lambda doc: not _ttl.is_expired(expiring, doc, now)

    def _live(self, pred: Predicate, expiring: Sequence[_indexes.IndexSpec]) -> Predicate:
        """``pred``, for records that no index of ``expiring`` (``Layout.expiring``)
        says are expired."""
        return _ttl.unexpired(pred, expiring, self._ctx._now()) if expiring else pred

    def _no_index_changes_in_transactions(self) -> None:
        if self._ctx._in_transaction:
            raise InvalidOperation(
                "indexes cannot be created or dropped inside a transaction; do it before"
            )

    def _specs(self) -> list[_indexes.IndexSpec]:
        with self._ctx._read() as view:
            layout = self._layout(view)
            return [] if layout is None else list(layout.specs)

    def _layout(self, view: Snapshot) -> _catalog.Layout | None:
        """The collection's tree, key and indexes as ``view`` sees them; ``None``
        if it does not exist there. Shared: change nothing in it."""
        layout = _catalog.coll_layout(view, self._catalog_key)
        if layout is None:
            setup = self._db.cluster._setup
            if setup is not None and setup.name == self._db.name:
                setup.check_name(self._name)
        elif layout.key != self._key:
            self._key = layout.key
        return layout

    def _look(self, new: str = _catalog.DEFAULT_KEY) -> str:
        """The collection's key now, or ``new`` if it does not exist."""
        with contextlib.suppress(SenoritaError), self._ctx._read() as view:
            if self._layout(view) is None:
                self._key = new
        return self._key

    def _for_key(self, make: Callable[[str], T], new: str = _catalog.DEFAULT_KEY) -> tuple[str, T]:
        """``make(key)``, for something to be checked before an operation runs,
        and the key it was made for: the one that this handle saw last. The
        operation has to ask whether that is still the one. ``new``: the key if
        the collection does not exist."""
        key = self._key
        try:
            return key, make(key)
        except ValidationError:
            now = self._look(new)
            if now == key:
                raise
        return now, make(now)  # it was checked for another key

    def _projection(self, spec: Projection) -> tuple[str, _Projection | None]:
        """``compiled_projection(spec)`` for the collection's key (see ``_for_key``)."""
        if spec is None:
            return self._key, None
        return self._for_key(partial(compiled_projection, spec))

    def _projected(self, doc: dict[str, Any] | None, spec: Projection) -> dict[str, Any] | None:
        """``doc``, which an operation has just found, with what ``spec`` keeps."""
        projection = compiled_projection(spec, self._key)
        return doc if doc is None or projection is None else projection.project(doc)

    def _meta(self, view: Snapshot) -> dict[str, Any] | None:
        """The collection's catalog record. Shared (see ``_layout``): new
        metadata is a new dict."""
        layout = self._layout(view)
        return None if layout is None else layout.meta

    def _tree(self, view: Snapshot) -> TreeId | None:
        layout = self._layout(view)
        return None if layout is None else layout.tree

    def _query(
        self,
        filter: Filter,
        sort: Any,
        limit: int | None,
        skip: int = 0,
        decode: _planner.Decode = decode_record,
    ) -> _Query:
        """Validate the query of a write. The function returned runs it on a view, with
        the planner, for the layout that the collection has there, and yields the
        matching records one by one, each as ``decode`` makes it."""
        if isinstance(filter, (Condition, Template)):
            filter = filter_spec(filter)
        if not skip and type(filter) is dict and len(filter) == 1:
            [(name, value)] = filter.items()
            if name == self._key and _plain_id(value := _bare(value)):
                if sort is not None:
                    normalize_sort(sort)  # makes no difference to one record
                return self._by_key(filter, name, value, limit, decode)
        return self._planned(filter, sort, limit, skip, decode)

    def _planned(
        self, filter: Filter, sort: Any, limit: int | None, skip: int, decode: _planner.Decode
    ) -> _Query:
        query = self._compiled(None if filter is None else filter_spec(filter))
        sort_fields = normalize_sort(sort) if sort is not None else None
        stop = skip + limit if limit else None

        def run(
            view: Snapshot, budget: Budget, layout: _catalog.Layout | None
        ) -> Iterator[_planner.Match]:
            if layout is None:
                return iter(())
            found = _planner.execute(
                view,
                layout.tree,
                query.plan(self._ctx, view, layout, sort_fields, stop=stop, check=budget.check),
                query.pred,
                sort_fields,
                skip,
                limit,
                budget,
                alive=self._alive(layout.expiring) if layout.expiring else None,
                matcher_of=query.matcher,
                decode=decode,
            )
            return found if limit == 1 else _several_at_a_time(found)

        return run

    def _with_key(self, key: Any, name: str, decode: _planner.Decode) -> _Query:
        """The query of a write to the record with this ``key``, the field ``name``."""
        _check_id(key, name)
        return self._by_key({name: key}, name, key, 1, decode)

    def _by_key(
        self,
        filter: dict[str, Any],
        name: str,
        value: Any,
        limit: int | None,
        decode: _planner.Decode,
    ) -> _Query:
        """The query of a write to ``{name: value}``, where ``name`` is the key
        (M6 design, step 2): the record by its key, as the planner's IDHACK
        plan reads it, without planning (see ``_plain_id``)."""
        pk = encode_key(value, self._naive)

        def run(
            view: Snapshot, budget: Budget, layout: _catalog.Layout | None
        ) -> Iterator[_planner.Match]:
            if layout is not None and layout.key != name:  # it has another key by now
                return self._planned(filter, None, limit, 0, decode)(view, budget, layout)
            if monotonic() > budget.deadline:
                raise budget.out_of_time()
            raw = None if layout is None else view.get(layout.tree, pk)
            found: list[_planner.Match] = []
            stats = _NO_RECORD
            if raw is not None:
                doc = decode(raw)
                stats = _EXPIRED_RECORD
                ttl = layout.expiring  # type: ignore[union-attr]
                if not (ttl and _ttl.is_expired(ttl, doc, self._ctx._now())):
                    stats = _THE_RECORD
                    found.append((pk, raw, doc))
            if budget.stats is None:  # the first attempt is the one logged
                budget.stats = stats
            return iter(found)

        return run

    def _index_writer(
        self,
        view: Snapshot,
        batch: WriteBatch,
        layout: _catalog.Layout | None,
        fields: AbstractSet[str] | None = None,
    ) -> _indexes.IndexWriter:
        """``layout``: the collection's, from ``view``. ``fields``: the only ones that the
        write changes in records that exist, if it is sure of that. Then an index that
        does not read them has nothing to do."""
        if layout is None:  # a new collection
            return _indexes.IDLE
        # The writes depend on the collection's indexes: conflict with any
        # change to them since the snapshot (an index build starting...).
        _catalog.check_coll(batch, self._db.name, self._name, self._catalog_key)
        specs, ttl = layout.specs, layout.expiring
        if fields is not None:
            touched = tuple(spec for spec in specs if not spec.reads.isdisjoint(fields))
            if not touched or not ttl:  # or an expired record may have to go, from all
                specs = touched
        if not specs:
            return _indexes.IDLE
        writer = _indexes.IndexWriter(self.full_name, view, batch, specs)
        known = self._db.cluster._texts
        writer.texts = TextNotes(view, self._ctx._committed(view), batch, known)
        if ttl:
            now = self._ctx._now()
            writer.make_way(layout.tree, lambda doc: _ttl.is_expired(ttl, doc, now))
        return writer

    def _store_specs(
        self, batch: WriteBatch, layout: _catalog.Layout | None, writer: _indexes.IndexWriter
    ) -> None:
        """Store what the records written say about the indexes, if that is new."""
        if layout is not None and (specs := writer.new_specs(layout.specs)) is not None:
            self._store_meta(batch, _indexes.with_specs(layout.meta, specs))

    def _store_meta(self, batch: WriteBatch, meta: dict[str, Any]) -> None:
        _catalog.put_coll(batch, self._db.name, self._name, meta)

    def _encode(self, doc: Mapping[str, Any]) -> bytes:
        cfg = self._db.cluster.config
        return encode_record(
            doc,
            max_size=cfg.max_record_size,
            max_depth=cfg.max_nesting_depth,
            naive=cfg.naive_datetime,
        )

    def _prepare(self, record: Mapping[str, Any], key: str = _catalog.DEFAULT_KEY) -> _Prepared:
        """Check and encode a new record. If it comes without its key, an
        ``id`` or ``_id`` is made for it."""
        if key in record:
            record_id = record[key]
            _check_id(record_id, key)
        elif key == _catalog.SIMPLE_KEY:
            record_id = new_id()
        elif key == _catalog.DEFAULT_KEY:
            record_id = uuid7()
        else:
            raise ValidationError(
                f"a record of {self.full_name} needs its key, the field {shown(key)}"
            )
        doc = {key: record_id, **record}  # with the key in front
        return _Prepared(record_id, encode_key(record_id, self._naive), self._encode(doc), doc)

    def _check_unique(
        self,
        view: Snapshot,
        tree: TreeId,
        name: str,
        record_id: Any,
        pk: bytes,
        writer: _indexes.IndexWriter,
    ) -> bytes | None:
        """Raise if ``pk`` is taken, the key of ``{name: record_id}``. By an expired
        record it is not: that one is returned, and the new one takes its place."""
        raw = view.get(tree, pk)
        if raw is None or writer.expired(raw):
            return raw
        raise DuplicateKeyError(
            f"duplicate {name} in {self.full_name}: there is a record with this "
            "one already (the attribute 'key' of this error says which)",
            key=record_id,
        )

    def _modify(
        self,
        filter: Filter,
        make: Callable[[str], Change],
        *,
        many: bool,
        sort: Any,
        upsert: bool,
        timeout: Timeout,
        update: Update | None = None,
        returning: bool,
        skip: int = 0,
        limit: int | None = None,
    ) -> _Outcome:
        """Select, change and write back atomically. With ``upsert``, a record
        is inserted if nothing matched: what the filter compares with, changed.

        ``make`` gives the change for a collection with this key. ``returning``:
        the outcome holds the record before and after (one record only);
        otherwise it holds neither, and the record is decoded only as often as
        the indexes need. ``skip`` and ``limit`` are for ``many``."""
        if filter is None:
            raise ValidationError("update needs a filter; use {} to match every record")
        key, (change, fields) = self._for_key(make)
        query = self._query(filter, sort, limit if many else 1, skip)
        budget = self._budget(timeout)
        cluster = self._db.cluster

        returns = returning and not many

        def op(view: Snapshot, batch: WriteBatch) -> _Outcome:
            nonlocal key, change, fields
            layout = self._layout(view)
            tree = None if layout is None else layout.tree
            if layout is not None and layout.key != key:  # the collection was made again
                key, (change, fields) = layout.key, make(layout.key)
            writer = self._index_writer(view, batch, layout, fields)
            rules = rules_of(self)
            matched = modified = 0
            before = after = None
            upserted_id = None
            # As they are found: the matches may not all fit in memory.
            for pk, raw, doc in query(view, budget, layout):
                matched += 1
                if returns:
                    before = decode_record(raw)  # change() changes doc
                new_doc = change(doc, False)
                new_raw = self._encode(new_doc)
                if new_raw != raw:
                    if rules:
                        obey(self, rules, (new_raw,))
                    batch.put(tree, pk, new_raw)  # type: ignore[arg-type]
                    writer.change(pk, raw, new_raw)
                    modified += 1
                if returns:
                    after = decode_record(new_raw)
            if not matched and upsert:
                if layout is None:
                    tree = cluster._ensure_collection(view, batch, self._db.name, self._name)
                    if key != _catalog.DEFAULT_KEY:
                        key, (change, fields) = _catalog.DEFAULT_KEY, make(_catalog.DEFAULT_KEY)
                else:  # every index hears of a new record
                    writer = self._index_writer(view, batch, layout)
                p = self._prepare(change(_upsert_seed(filter), True), key)
                assert tree is not None
                if rules:
                    obey(self, rules, (p.raw,))
                expired = self._check_unique(view, tree, key, p.record_id, p.key, writer)
                batch.put(tree, p.key, p.raw)
                writer.change(p.key, expired, p.raw)
                upserted_id = p.record_id
                if returns:
                    after = decode_record(p.raw)
            self._store_specs(batch, layout, writer)
            return _Outcome(matched, modified, upserted_id, before, after)

        with Timer(self, "update", budget, filter=filter, update=update):
            budget.start()
            return self._ctx._write(op)


_BUILD_CHUNK = 2000  # records per batch while building an index, at most


def _expiry(fields: _indexes.Fields, expire_after: float | str | None, key: str) -> float | None:
    """Check ``expire_after`` for an index on ``fields``; in seconds."""
    if expire_after is None:
        return None
    if len(fields) != 1 or fields[0][0] == key:
        raise ValidationError(f"expire_after needs an index on one field, which is not {key}")
    try:
        seconds = parse_duration(expire_after)
    except ConfigurationError:
        seconds = math.inf
    if math.isinf(seconds):
        raise ValidationError(
            "expire_after must be a positive number of seconds, or text such as '30m' or '7d'"
        )
    return seconds


def _several_at_a_time(found: Iterator[_planner.Match]) -> Iterator[_planner.Match]:
    """The same matches, read ahead a few at a time. Finding one and changing
    it in turns is about 8% slower: the processor's caches like one kind of
    work at a time. Big records end a group early."""
    group: list[_planner.Match] = []
    size = 0
    for match in found:
        group.append(match)
        size += len(match[1])
        if len(group) >= 64 or size >= CHUNK_BYTES:
            yield from group
            group, size = [], 0
    yield from group


def _are_records(records: list[Any]) -> None:
    for record in records:
        if not isinstance(record, Mapping):
            error = ValidationError(f"a record must be a dict, got {type(record).__name__}")
            error._at = (_position(records, record),)
            raise error


def _position(items: Iterable[object], wanted: object) -> int:
    return next(n for n, item in enumerate(items) if item is wanted)


def _say_which(error: SenoritaError, count: int) -> None:
    """Note which of ``count`` records an error is about."""
    if len(error._at) == 1 and count > 1:
        error.add_note(f"This is about record {error._at[0]} of {count}, counted from 0")


def _check_id(record_id: Any, key: str) -> None:
    if isinstance(record_id, bool) or not isinstance(record_id, _ID_TYPES):
        raise ValidationError(
            f"{key} must be a str, int, float, Decimal, bytes, UUID, datetime or date; "
            f"got {type(record_id).__name__}"
        )
    if (isinstance(record_id, float) and record_id != record_id) or (
        isinstance(record_id, Decimal) and record_id.is_nan()
    ):
        raise ValidationError(f"{key} must not be NaN")


def _upsert_seed(filter: Filter) -> dict[str, Any]:
    """The record an upsert starts from: the equality conditions of the filter."""
    seed: dict[str, Any] = {}

    def visit(spec: Mapping[str, Any]) -> None:
        for name, cond in spec.items():
            if name == "$and":
                for sub in cond:
                    visit(filter_spec(sub))
                continue
            if name.startswith("$"):
                continue
            if isinstance(cond, re.Pattern):
                continue  # a pattern is a condition, not a value to store
            ops = operators_in(cond)
            if ops is not None and "$eq" not in ops:
                continue
            value = unwrap(cond if ops is None else ops["$eq"])
            _set(seed, split_path(name), copy.deepcopy(value))

    if filter is not None:
        visit(filter_spec(filter))
    return seed
