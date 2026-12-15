"""Aggregation pipeline stages (readme section 8.11).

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
"""

from __future__ import annotations

import copy
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from itertools import islice
from typing import Any

from ..codec import check_field_name
from ..config import Config
from ..errors import ResourceLimitExceeded, ValidationError, shown
from ..keys import encode_key
from .expr import MISSING, Expr, compile_expr
from .filter import compile_filter, filter_spec
from .limits import Budget, size_of
from .paths import candidates, resolve, split_path
from .shape import compile_projection, compile_sort, normalize_sort
from .update import _set, _unset

__all__ = ["MAX_GROUPS", "Pushdown", "Stage", "compile_stages", "split_pipeline"]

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
    return value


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


# --- stage builders ---------------------------------------------------------------------


def _match(spec: Any, config: Config) -> Stage:
    pred = compile_filter(filter_spec(spec), config)
    return lambda docs: (d for d in docs if pred(d))


def _project(spec: Any) -> Stage:
    if not isinstance(spec, Mapping) or not spec:
        raise ValidationError("$project needs a non-empty dict")
    include: list[str] = []
    exclude: list[str] = []
    computed: dict[str, Expr] = {}
    for path, value in spec.items():
        split_path(path)
        if isinstance(value, (bool, int)) and value in (0, 1):
            (include if value else exclude).append(path)
        else:
            computed[path] = compile_expr(value)
    if [p for p in exclude if p != "_id"]:
        if include or computed:
            raise ValidationError("$project cannot mix exclusion with inclusion or new fields")
        project = compile_projection(dict.fromkeys(exclude, 0))
        assert project is not None
        return lambda docs: (project(d) for d in docs)
    keep_id = "_id" not in exclude
    base = compile_projection([p for p in include if p != "_id"]) if include else None

    def apply(doc: Doc) -> Doc:
        if base is not None:
            out = base(doc)
            if not keep_id:
                out.pop("_id", None)
        else:
            out = {"_id": doc["_id"]} if keep_id and "_id" in doc else {}
        values = {path: expr(doc) for path, expr in computed.items()}
        for path, value in values.items():
            if value is not MISSING:
                _set(out, split_path(path), value)
        return out

    return lambda docs: (apply(d) for d in docs)


def _add_fields(spec: Any) -> Stage:
    if not isinstance(spec, Mapping) or not spec:
        raise ValidationError("$addFields needs a non-empty dict")
    fields = {path: (split_path(path), compile_expr(expr)) for path, expr in spec.items()}

    def apply(doc: Doc) -> Doc:
        values = [(parts, expr(doc)) for parts, expr in fields.values()]
        for parts, value in values:
            if value is MISSING:
                _unset(doc, parts)
            else:
                _set(doc, parts, value)
        return doc

    return lambda docs: (apply(d) for d in docs)


def _unset_stage(spec: Any) -> Stage:
    paths = [spec] if isinstance(spec, str) else spec
    if not isinstance(paths, list) or not paths or not all(isinstance(p, str) for p in paths):
        raise ValidationError("$unset needs a field name or a list of field names")
    parts = [split_path(p) for p in paths]

    def apply(doc: Doc) -> Doc:
        for p in parts:
            _unset(doc, p)
        return doc

    return lambda docs: (apply(d) for d in docs)


def _unwind(spec: Any) -> Stage:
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

    def run(docs: Iterator[Doc]) -> Iterator[Doc]:
        for doc in docs:
            found = resolve(doc, parts)
            value = found[0] if len(found) == 1 else (found or MISSING)
            if isinstance(value, list) and value:
                # Each output record is a copy of everything but the array:
                # copying that too would take time quadratic in its length.
                _set(doc, parts, None)
                for i, element in enumerate(value):
                    out = copy.deepcopy(doc)
                    _set(out, parts, element)
                    if index_name is not None:
                        out[index_name] = i
                    yield out
            elif isinstance(value, list) or value is MISSING or value is None:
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
    def __init__(self, op: str, expr: Expr) -> None:
        self.op = op
        self.expr = expr
        self.held = 0  # bytes, in every group together

    def start(self) -> Any:
        return {
            "$sum": 0,
            "$avg": [0, 0],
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
        if op == "$sum":
            return _add(state, value) if _is_number(value) else state
        if op == "$avg":
            if _is_number(value):
                state[0] = _add(state[0], value)
                state[1] += 1
            return state
        if op in ("$min", "$max"):
            if value is MISSING or value is None:
                return state
            if state is not MISSING:
                smaller = encode_key(value, "utc") < encode_key(state, "utc")
                if smaller != (op == "$min"):
                    return state
        elif op == "$push":
            if value is not MISSING:
                self.held += size_of(value)
                state.append(value)
            return state
        elif op == "$addToSet":
            if value is not MISSING and (key := encode_key(value, "utc")) not in state:
                self.held += len(key) + size_of(value)
                state[key] = value
            return state
        elif op == "$first" and not first:
            return state
        # $min, $max, $first and $last keep one value: this one, from now on.
        self.held += size_of(value) - size_of(state)
        return None if value is MISSING else value

    def result(self, state: Any) -> Any:
        if self.op == "$avg":
            total, count = state
            try:
                return None if count == 0 else total / count
            except ArithmeticError:
                raise ValidationError("the result of $avg is out of range") from None
        if self.op == "$addToSet":
            return list(state.values())
        if state is MISSING:
            return None
        return state


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def _add(a: Any, b: Any) -> Any:
    try:
        if isinstance(a, Decimal) or isinstance(b, Decimal):
            return Decimal(a) + Decimal(b)
        return a + b
    except ArithmeticError:
        raise ValidationError("a sum in $group is out of range") from None


def _group(spec: Any, budget: Budget) -> Stage:
    if not isinstance(spec, Mapping) or "_id" not in spec:
        raise ValidationError("$group needs a dict with an _id expression")
    key_expr = compile_expr(spec["_id"])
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
        if op not in (
            "$sum",
            "$avg",
            "$min",
            "$max",
            "$push",
            "$addToSet",
            "$first",
            "$last",
            "$count",
        ):
            raise ValidationError(f"unknown accumulator {shown(op)}")
        if op == "$count" and arg != {}:
            raise ValidationError("$count takes an empty dict: {'$count': {}}")
        accumulators[name] = _Accumulator(op, compile_expr(arg))
    keeping = [acc for acc in accumulators.values() if acc.op not in ("$sum", "$avg", "$count")]

    def run(docs: Iterator[Doc]) -> Iterator[Doc]:
        groups: dict[bytes, tuple[Any, dict[str, Any]]] = {}
        held = 0  # by the groups themselves
        for doc in docs:
            key = key_expr(doc)
            key = None if key is MISSING else key
            k = encode_key(key, "utc")
            entry = groups.get(k)
            first = entry is None
            if entry is None:
                if len(groups) >= MAX_GROUPS:
                    raise ResourceLimitExceeded(f"$group produced more than {MAX_GROUPS} groups")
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
            out: Doc = {"_id": key}
            for name, acc in accumulators.items():
                out[name] = acc.result(states[name])
            yield out

    return run


def _sort(spec: Any, budget: Budget) -> Stage:
    key = compile_sort(normalize_sort(_sort_spec(spec)))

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


def _count_stage(spec: Any) -> Stage:
    if not isinstance(spec, str) or not spec:
        raise ValidationError("$count needs a field name")
    check_field_name(spec)

    def run(docs: Iterator[Doc]) -> Iterator[Doc]:
        n = sum(1 for _ in docs)
        if n:
            yield {spec: n}

    return run


def _lookup(spec: Any, lookup: Lookup) -> Stage:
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

    def run(docs: Iterator[Doc]) -> Iterator[Doc]:
        for doc in docs:
            values = list(candidates(resolve(doc, local))) or [None]
            values = [v for v in values if not isinstance(v, list)] or [None]
            _set(doc, target, lookup(spec["from"], spec["foreignField"], values))
            yield doc

    return run


def compile_stages(
    parts: list[tuple[str, Any]], config: Config, budget: Budget, lookup: Lookup
) -> list[tuple[str, Stage]]:
    """Validate and compile the stages that run after the pushed-down find()."""
    stages: list[tuple[str, Stage]] = []
    for name, spec in parts:
        if name == "$match":
            stage = _match(spec, config)
        elif name == "$project":
            stage = _project(spec)
        elif name in ("$addFields", "$set"):
            stage = _add_fields(spec)
        elif name == "$unset":
            stage = _unset_stage(spec)
        elif name == "$unwind":
            stage = _unwind(spec)
        elif name == "$group":
            stage = _group(spec, budget)
        elif name == "$sort":
            stage = _sort(spec, budget)
        elif name == "$skip":
            n = _count("$skip", spec)
            stage = (lambda k: lambda docs: islice(docs, k, None))(n)
        elif name == "$limit":
            n = _count("$limit", spec, positive=True)
            stage = (lambda k: lambda docs: islice(docs, k))(n)
        elif name == "$count":
            stage = _count_stage(spec)
        elif name == "$lookup":
            stage = _lookup(spec, lookup)
        elif name in _LATER:
            raise ValidationError(f"stage {name} is not supported yet")
        else:
            raise ValidationError(f"unknown stage {shown(name)}")
        stages.append((name, stage))
    return stages
