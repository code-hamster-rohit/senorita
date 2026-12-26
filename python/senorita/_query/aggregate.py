"""Aggregation pipeline stages (plan section 8.11).

A pipeline is validated and compiled once. Its leading ``$match`` / ``$sort``
/ ``$skip`` / ``$limit`` run as one ``find()`` (through the planner, so they
use indexes); :func:`split_pipeline` separates them. The remaining stages are
compiled into functions from a stream of records to a stream of records.

Streaming stages: ``$match $project $addFields/$set $unset $unwind $skip
$limit $lookup``. Blocking stages (they read all their input first):
``$group $sort $count``. ``$group`` and ``$sort`` keep what they collect in
memory, up to ``sort_memory_limit`` each (and :data:`MAX_GROUPS` groups);
spilling to disk comes later. The operation's time is checked for every record
that enters a stage.

A ``$group`` that comes first, or after an ``$unwind``, is computed by
``senorita._core.Grouper`` on the stored records, unless there is something in it, or
in one of the records, that only the Python code here knows (:class:`Grouping`; M7
design, step 10). Other pipelines have only the fields decoded that their stages look
at.

No two fields share a list or a dict, in one record or in two: a stage would change
both. So what a stage puts into a record is a copy (``own_copy``).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from itertools import islice
from typing import Any

from .._codec import check_field_name
from .._config import Config
from .._core import Grouper
from .._keys import encode_key
from ..errors import ResourceLimitExceeded, ValidationError, shown
from .expr import (
    MISSING,
    Described,
    Expr,
    NotDescribed,
    compile_expr,
    described,
    fields_of,
)
from .filter import compile_query, filter_spec
from .limits import MOST_RECORDS, Budget, size_of
from .operators import is_operator
from .paths import candidates, position, resolve, split_path
from .shape import _include, _path_tree, compile_projection, compile_sort, normalize_sort
from .totals import Total, exact_digits, is_number
from .update import _get, _pad, _set, check_depth, own_copy

__all__ = ["MAX_GROUPS", "Grouping", "Pushdown", "Stages", "compile_stages", "split_pipeline"]

MAX_GROUPS = 1_000_000

Doc = dict[str, Any]
Stage = Callable[[Iterator[Doc]], Iterator[Doc]]
#: Finds records of another collection: (collection, field, values) -> records.
Lookup = Callable[[str, str, list[Any]], list[Doc]]

_LATER = {
    "$facet",
    "$bucket",
    "$bucketAuto",
    "$graphLookup",
    "$sample",
    "$out",
    "$merge",
    "$replaceRoot",
    "$replaceWith",
    "$sortByCount",
    "$unionWith",
    "$densify",
    "$fill",
    "$setWindowFields",
}


@dataclass
class Pushdown:
    """The leading stages that run as one ``find()``."""

    filters: list[Mapping[str, Any]] = field(default_factory=list)
    sort: Any = None
    skip: int = 0
    limit: int = 0

    @property
    def filter(self) -> Mapping[str, Any] | None:
        if not self.filters:
            return None
        return self.filters[0] if len(self.filters) == 1 else {"$and": list(self.filters)}


def _stage_parts(pipeline: Any) -> list[tuple[str, Any]]:
    if not isinstance(pipeline, (list, tuple)):
        raise ValidationError("a pipeline must be a list of stages")
    parts = []
    for stage in pipeline:
        if not isinstance(stage, Mapping) or len(stage) != 1:
            raise ValidationError("each stage must be a dict with one key")
        ((name, spec),) = stage.items()
        if not isinstance(name, str) or not name.startswith("$"):
            raise ValidationError(f"stage names start with '$', got {shown(name)}")
        parts.append((name, spec))
    return parts


def _count(name: str, value: Any, *, positive: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < (1 if positive else 0):
        kind = "a positive" if positive else "a non-negative"
        raise ValidationError(f"{name} needs {kind} int")
    return min(value, MOST_RECORDS)


def split_pipeline(pipeline: Any) -> tuple[Pushdown, list[tuple[str, Any]]]:
    """Separate the stages a ``find()`` can run: $match* $sort? $skip? $limit?"""
    parts = _stage_parts(pipeline)
    push = Pushdown()
    i = 0
    while i < len(parts) and parts[i][0] == "$match":
        push.filters.append(filter_spec(parts[i][1]))
        i += 1
    if i < len(parts) and parts[i][0] == "$sort":
        push.sort = _sort_spec(parts[i][1])
        i += 1
    if i < len(parts) and parts[i][0] == "$skip":
        push.skip = _count("$skip", parts[i][1])
        i += 1
    if i < len(parts) and parts[i][0] == "$limit":
        push.limit = _count("$limit", parts[i][1], positive=True)
        i += 1
    return push, parts[i:]


def _sort_spec(spec: Any) -> Any:
    if not isinstance(spec, Mapping) or not spec:
        raise ValidationError("$sort needs a non-empty dict such as {'age': -1}")
    return list(spec.items())


# --- which fields the stages look at --------------------------------------------------------


class _Reads:
    """The top-level fields of a record of the collection that the stages look at."""

    def __init__(self) -> None:
        self._names: set[str] = set()
        self._whole = False  # they look at all of it
        self._over = False  # the later stages get other records, made of those fields

    def add(self, fields: Iterable[str] | None) -> None:
        """``None``: all of them."""
        if self._over:
            return
        if fields is None:
            self._whole = True
        else:
            self._names.update(fields)

    def only_those(self) -> None:
        """The last stage lets nothing through but what it has made of its fields."""
        self._over = True

    @property
    def fields(self) -> frozenset[str] | None:
        """``None``: each record is needed whole."""
        return frozenset(self._names) if self._over and not self._whole else None


# --- stage builders ---------------------------------------------------------------------


def _match(spec: Any, config: Config, reads: _Reads) -> Stage:
    names: set[str] = set()
    pred, _ = compile_query(filter_spec(spec), config, names)
    reads.add(names)
    return lambda docs: (d for d in docs if pred(d))


def _fields(stage: str, spec: Any) -> dict[tuple[str, ...], Any]:
    """What ``$project`` or ``$addFields`` says of each field. A dict that is no
    expression names fields inside a field, as in MongoDB: ``{"a": {"b": 1}}`` is
    ``{"a.b": 1}``."""
    if not isinstance(spec, Mapping) or not spec:
        raise ValidationError(f"{stage} needs a non-empty dict")
    found: dict[tuple[str, ...], Any] = {}

    def add(path: tuple[str, ...], value: Any) -> None:
        check_depth(len(path))
        if not isinstance(value, Mapping) or not value or any(map(is_operator, value)):
            found[path] = value
            return
        for name, inner in value.items():
            add((*path, check_field_name(name)), inner)

    for path, value in spec.items():
        add(split_path(path), value)
    return found


def _with(there: Any, parts: tuple[str, ...], value: Any, i: int = 0) -> Any:
    """``there`` with ``value`` at ``parts[i:]``, or without that field if ``value`` is
    missing. As in MongoDB, a list on the way stands for each of its elements, and
    what is neither a list nor a dict becomes one. As in updates, a number is a
    position in a list. Dicts are changed in place."""
    if i == len(parts):
        return value
    part, last = parts[i], i + 1 == len(parts)
    if isinstance(there, list):
        index = position(part)
        if index is None:
            return [_with(element, parts, own_copy(value), i) for element in there]
        if value is not MISSING or not last:
            _pad(there, index, parts)
            there[index] = _with(there[index], parts, value, i + 1)
        elif index < len(there):
            there[index] = None  # the others keep their positions
        return there
    if not isinstance(there, dict):
        there = {}
    if value is not MISSING or not last:
        there[part] = _with(there.get(part), parts, value, i + 1)
    else:
        there.pop(part, None)
    return there


def _project(spec: Any, reads: _Reads) -> Stage:
    flags: dict[tuple[str, ...], bool] = {}
    computed: list[tuple[tuple[str, ...], Expr]] = []
    for parts, value in _fields("$project", spec).items():
        if not is_number(value) and not isinstance(value, bool):
            computed.append((parts, compile_expr(value)))
            reads.add(parts[:1])
            reads.add(fields_of(value))
        elif isinstance(value, (int, float)) and value in (0, 1):
            flags[parts] = bool(value)
            reads.add(parts[:1])
        else:
            raise ValidationError(
                f"$project takes 1 or 0 or an expression for {shown('.'.join(parts))}. A number "
                "that is to be its value needs literal()"
            )
    if not computed and not any(flags.values()):
        project = compile_projection({".".join(parts): 0 for parts in flags})
        assert project is not None
        return lambda docs: map(project, docs)
    with_id = flags.pop(("_id",), True)
    if not all(flags.values()):
        raise ValidationError("$project cannot mix exclusion with inclusion or new fields")
    reads.add(("_id",))
    reads.only_those()
    tree = _path_tree(flags)
    for parts, _ in computed:
        # What is on the way to a new field stays as an empty dict, or a list of them.
        node: Any = tree
        for part in parts[:-1]:
            node = node.setdefault(part, {})
            if node is True:
                break

    def apply(doc: Doc) -> Doc:
        out: Doc = _include(doc, tree)
        if with_id and "_id" in doc:
            out = {"_id": doc["_id"], **out}
        for parts, value in [(parts, own_copy(expr(doc))) for parts, expr in computed]:
            _with(out, parts, value)
        return out

    return lambda docs: map(apply, docs)


def _add_fields(spec: Any, reads: _Reads) -> Stage:
    fields = []
    for parts, value in _fields("$addFields", spec).items():
        fields.append((parts, compile_expr(value)))
        reads.add(parts[:1])
        reads.add(fields_of(value))

    def apply(doc: Doc) -> Doc:
        for parts, value in [(parts, own_copy(expr(doc))) for parts, expr in fields]:
            _with(doc, parts, value)
        return doc

    return lambda docs: map(apply, docs)


def _unset_stage(spec: Any) -> Stage:
    paths = [spec] if isinstance(spec, str) else spec
    if (
        not isinstance(paths, (list, tuple))
        or not paths
        or not all(isinstance(path, str) for path in paths)
    ):
        raise ValidationError("$unset needs a field name or a list of field names")
    project = compile_projection(dict.fromkeys(paths, 0))
    assert project is not None
    return lambda docs: map(project, docs)


def _unwind(spec: Any, reads: _Reads) -> Stage:
    options: Mapping[str, Any] = {"path": spec} if isinstance(spec, str) else spec
    if not isinstance(options, Mapping) or set(options) - {
        "path",
        "includeArrayIndex",
        "preserveNullAndEmptyArrays",
    }:
        raise ValidationError(
            "$unwind needs '$field' or {path, includeArrayIndex, preserveNullAndEmptyArrays}"
        )
    path = options.get("path")
    if not isinstance(path, str) or not path.startswith("$"):
        raise ValidationError("$unwind path must be a string like '$tags'")
    parts = split_path(path[1:])
    index_name = options.get("includeArrayIndex")
    if index_name is not None:
        check_field_name(index_name)
    preserve = bool(options.get("preserveNullAndEmptyArrays", False))
    reads.add(parts[:1])

    def run(docs: Iterator[Doc]) -> Iterator[Doc]:
        for doc in docs:
            found, value = _get(doc, parts)
            if not found and len(parts) > 1 and resolve(doc, parts):
                raise ValidationError(
                    f"$unwind: the way to {shown(path)} goes through a list, which has to be "
                    "unwound first"
                )
            if isinstance(value, list) and value:
                # Each output record is a copy of everything but the array:
                # copying that too would take time quadratic in its length.
                _set(doc, parts, None)
                for i, element in enumerate(value):
                    out = own_copy(doc)
                    _set(out, parts, element)
                    if index_name is not None:
                        out[index_name] = i
                    yield out
            elif isinstance(value, list) or value is None:  # None: missing, too
                if preserve:
                    if index_name is not None:
                        doc[index_name] = None
                    yield doc
            else:  # a non-array value unwinds to itself
                if index_name is not None:
                    doc[index_name] = None
                yield doc

    return run


class _Accumulator:
    def __init__(self, op: str, arg: Any) -> None:
        self.op = op
        self.expr = compile_expr(arg)
        self.held = 0  # bytes, in every group together
        #: A value as it is, not a dict or list which holds one several times.
        self.plain = isinstance(arg, str)
        #: What it keeps of a value.
        self.own: Callable[[Any], Any] = own_copy

    def start(self) -> Any:
        if self.op in ("$sum", "$avg"):
            return Total()
        return {
            "$min": MISSING,
            "$max": MISSING,
            "$push": [],
            "$addToSet": {},
            "$first": MISSING,
            "$last": MISSING,
            "$count": 0,
        }[self.op]

    def add(self, state: Any, doc: Doc, first: bool) -> Any:
        """The state after ``doc``; ``held`` counts what the states keep."""
        op = self.op
        if op == "$count":
            return state + 1
        value = self.expr(doc)
        if op in ("$sum", "$avg"):
            if is_number(value):
                try:
                    state.add(value)
                except ArithmeticError:
                    raise ValidationError(f"the result of {op} is out of range") from None
            return state
        if op in ("$min", "$max"):  # the state is the value with its key
            if value is MISSING or value is None:
                return state
            key = encode_key(value, "utc")
            if state is not MISSING:
                if not (key < state[0] if op == "$min" else key > state[0]):
                    return state
                self.held -= size_of(state[1])
            self.held += size_of(value)
            return key, value
        if op == "$push":
            if value is not MISSING:
                self.held += size_of(value)
                state.append(self.own(value))
        elif op == "$addToSet":
            if value is not MISSING and (key := encode_key(value, "utc")) not in state:
                self.held += len(key) + size_of(value)
                state[key] = self.own(value)
        elif op == "$last" or first:
            self.held += size_of(value) - size_of(state)
            return None if value is MISSING else value
        return state

    def result(self, state: Any) -> Any:
        if isinstance(state, Total):
            try:
                return state.sum() if self.op == "$sum" else state.average()
            except ArithmeticError:
                raise ValidationError(f"the result of {self.op} is out of range") from None
        if self.op == "$addToSet":
            return list(state.values())
        if state is MISSING:
            return None
        if self.op == "$push":
            return state
        return self.own(state[1] if self.op in ("$min", "$max") else state)


#: The accumulators, and what ``senorita._core.Grouper`` calls them.
_ACCUMULATORS = {
    "$sum": "sum",
    "$avg": "average",
    "$min": "min",
    "$max": "max",
    "$push": "list",
    "$addToSet": "distinct",
    "$first": "first",
    "$last": "last",
    "$count": "count",
}


def _group(spec: Any, budget: Budget, reads: _Reads) -> Stage:
    if not isinstance(spec, Mapping) or "_id" not in spec:
        raise ValidationError("$group needs a dict with an _id expression")
    key_expr = compile_expr(spec["_id"])
    reads.add(fields_of(spec["_id"]))
    accumulators: dict[str, _Accumulator] = {}
    for name, acc in spec.items():
        if name == "_id":
            continue
        check_field_name(name)
        if not isinstance(acc, Mapping) or len(acc) != 1:
            raise ValidationError(
                f"$group field {shown(name)} needs one accumulator, e.g. {{'$sum': 1}}"
            )
        ((op, arg),) = acc.items()
        if op not in _ACCUMULATORS:
            raise ValidationError(f"unknown accumulator {shown(op)}")
        if op == "$count" and arg != {}:
            raise ValidationError("$count takes an empty dict: {'$count': {}}")
        accumulators[name] = _Accumulator(op, arg)
        reads.add(fields_of(arg))
    reads.only_those()
    keeping = [acc for acc in accumulators.values() if acc.op not in ("$sum", "$avg", "$count")]
    if whole := [acc for acc in keeping if acc.plain]:
        # One of them, such as {"$push": "$$ROOT"}, can have the records themselves,
        # because the others make copies.
        whole[0].own = lambda value: value

    def run(docs: Iterator[Doc]) -> Iterator[Doc]:
        groups: dict[bytes, tuple[Any, dict[str, Any]]] = {}
        held = 0  # by the groups themselves
        for acc in keeping:  # it can begin twice: see ``transaction.AtOnce``
            acc.held = 0
        for doc in docs:
            key = key_expr(doc)
            key = None if key is MISSING else key
            k = encode_key(key, "utc")
            entry = groups.get(k)
            first = entry is None
            if entry is None:
                if len(groups) >= MAX_GROUPS:
                    raise _too_many_groups()
                held += 2 * len(k) + 9 * len(accumulators)
                entry = (key, {n: a.start() for n, a in accumulators.items()})
                groups[k] = entry
            states = entry[1]
            for name, acc in accumulators.items():
                states[name] = acc.add(states[name], doc, first)
            if first or keeping:
                total = held + sum(acc.held for acc in keeping) if keeping else held
                if total > budget.memory:
                    raise budget.out_of_memory("$group")
        for key, states in groups.values():
            out: Doc = {"_id": own_copy(key)}
            for name, acc in accumulators.items():
                out[name] = acc.result(states[name])
            yield out

    return run


def _too_many_groups() -> ResourceLimitExceeded:
    return ResourceLimitExceeded(f"$group produced more than {MAX_GROUPS} groups")


class Grouping:
    """A ``$group``, with an ``$unwind`` before it or without, as ``senorita._core.Grouper``
    computes it. Made from stages that were compiled before, so they are valid."""

    def __init__(self, group: Mapping[str, Any], unwind: Any = None) -> None:
        """Raises ``NotDescribed`` if there is something in it that only Python knows."""
        path = None
        self._unwind = None
        if unwind is not None:
            options = {"path": unwind} if isinstance(unwind, str) else unwind
            if options.get("includeArrayIndex") is not None:
                raise NotDescribed
            path = split_path(options["path"][1:])
            self._unwind = path, bool(options.get("preserveNullAndEmptyArrays", False))
        #: How many stages it stands for.
        self.stages = 1 if unwind is None else 2
        self._key = described(group["_id"], path)
        self._totals: list[tuple[str, str, Described]] = []
        for name, accumulator in group.items():
            if name != "_id":
                ((op, arg),) = accumulator.items()
                self._totals.append((name, _ACCUMULATORS[op], described(arg, path)))

    @classmethod
    def of(cls, parts: list[tuple[str, Any]]) -> Grouping | None:
        """For a pipeline that begins like this, or ``None``."""
        names = [name for name, _ in parts[:2]]
        try:
            if names[:1] == ["$group"]:
                return cls(parts[0][1])
            if names == ["$unwind", "$group"]:
                return cls(parts[1][1], parts[0][1])
        except NotDescribed:
            pass
        return None

    def run(self, give: Callable[[Grouper], bool], budget: Budget) -> Iterator[Doc] | None:
        """What the stages make of the records that ``give`` gives to a grouper, or
        ``None`` if one of them has something that only Python knows."""
        grouper = Grouper.stage(
            self._unwind,
            self._key,
            self._totals,
            most=MAX_GROUPS,
            memory=budget.memory,
            digits=exact_digits(),
        )
        if give(grouper):
            return self._results(grouper)
        if grouper.over == "groups":
            raise _too_many_groups()
        if grouper.over == "memory":
            raise budget.out_of_memory("$group")
        return None

    @staticmethod
    def _results(grouper: Grouper) -> Iterator[Doc]:
        start, most = 0, 1000
        while rows := grouper.rows(start, most):
            yield from rows
            start += most


def _sort(spec: Any, budget: Budget, reads: _Reads) -> Stage:
    fields = normalize_sort(_sort_spec(spec))
    key = compile_sort(fields)
    reads.add(parts[0] for parts, _ in fields)

    def run(docs: Iterator[Doc]) -> Iterator[Doc]:
        rows: list[Doc] = []
        held = 0
        for doc in docs:
            rows.append(doc)
            held += size_of(doc)
            if held > budget.memory:
                raise budget.out_of_memory("$sort")
        rows.sort(key=key)
        yield from rows

    return run


def _count_stage(spec: Any, reads: _Reads) -> Stage:
    if not isinstance(spec, str) or not spec:
        raise ValidationError("$count needs a field name")
    check_field_name(spec)
    reads.only_those()

    def run(docs: Iterator[Doc]) -> Iterator[Doc]:
        n = sum(1 for _ in docs)
        if n:
            yield {spec: n}

    return run


def _lookup(spec: Any, lookup: Lookup, reads: _Reads) -> Stage:
    if not isinstance(spec, Mapping):
        raise ValidationError("$lookup needs a dict")
    if "pipeline" in spec or "let" in spec:
        raise ValidationError(
            "$lookup with a pipeline is not supported yet; use localField/foreignField"
        )
    required = {"from", "localField", "foreignField", "as"}
    if set(spec) != required or not all(isinstance(spec[k], str) for k in required):
        raise ValidationError(
            "$lookup needs exactly from, localField, foreignField and as (strings)"
        )
    local = split_path(spec["localField"])
    split_path(spec["foreignField"])
    target = split_path(spec["as"])
    reads.add((local[0], target[0]))

    def run(docs: Iterator[Doc]) -> Iterator[Doc]:
        for doc in docs:
            values = list(candidates(resolve(doc, local))) or [None]
            values = [v for v in values if not isinstance(v, list)] or [None]
            _set(doc, target, lookup(spec["from"], spec["foreignField"], values))
            yield doc

    return run


@dataclass(frozen=True)
class Stages:
    """The stages after the ``find()``."""

    #: The name of each, and what it does.
    run: list[tuple[str, Stage]]
    #: The top-level fields of a record that they look at (``None``: all).
    reads: frozenset[str] | None
    #: The first ones, if ``senorita._core.Grouper`` can do them.
    grouping: Grouping | None
    #: The field of a ``$count`` that comes first: the records need only be counted.
    count: str | None


def compile_stages(
    parts: list[tuple[str, Any]], config: Config, budget: Budget, lookup: Lookup
) -> Stages:
    """Validate and compile the stages that run after the pushed-down find()."""
    stages: list[tuple[str, Stage]] = []
    reads = _Reads()
    for name, spec in parts:
        if name == "$match":
            stage = _match(spec, config, reads)
        elif name == "$project":
            stage = _project(spec, reads)
        elif name in ("$addFields", "$set"):
            stage = _add_fields(spec, reads)
        elif name == "$unset":
            stage = _unset_stage(spec)
        elif name == "$unwind":
            stage = _unwind(spec, reads)
        elif name == "$group":
            stage = _group(spec, budget, reads)
        elif name == "$sort":
            stage = _sort(spec, budget, reads)
        elif name == "$skip":
            n = _count("$skip", spec)
            stage = (lambda k: lambda docs: islice(docs, k, None))(n)
        elif name == "$limit":
            n = _count("$limit", spec, positive=True)
            stage = (lambda k: lambda docs: islice(docs, k))(n)
        elif name == "$count":
            stage = _count_stage(spec, reads)
        elif name == "$lookup":
            stage = _lookup(spec, lookup, reads)
        elif name in _LATER:
            raise ValidationError(f"stage {name} is not supported yet")
        else:
            raise ValidationError(f"unknown stage {shown(name)}")
        stages.append((name, stage))
    count = parts[0][1] if parts and parts[0][0] == "$count" else None
    return Stages(stages, reads.fields, Grouping.of(parts), count)
