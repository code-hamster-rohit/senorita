"""Fuzz properties of what Senorita reads from outside (M7 design, step 6,
targets 16 to 22): extended JSON and NDJSON, queries, names, the settings
file, ``$regex``, backup manifests and page tokens.

Each property hands a parser wild input and checks one thing: the parser
works, or it refuses the input with one of Senorita's documented errors
(``senorita.errors``), never another exception. The ``@example``s are inputs
that broke one of them once, and stay. The Rust parsers are fuzzed in
``fuzz/`` (``fuzz/README.md``).

They run in the test suite like the other properties; the long fuzzing run
gives them many more examples (``HYPOTHESIS_PROFILE=fuzz``).
"""

from __future__ import annotations

import base64
import datetime as dt
import io
import json
import math
import tempfile
import uuid
import warnings
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from string.templatelib import Interpolation, Template
from typing import Any

from hypothesis import example, given
from hypothesis import strategies as st

import senorita
from senorita import ejson, trusted
from senorita._client import _setup
from senorita._client import backup as backup_module
from senorita._codec import decode_record, encode_record
from senorita._config import Config, parse_duration, parse_size
from senorita._names import validate_collection_name, validate_database_name
from senorita.errors import SenoritaError

#: Operators of every kind: of filters, updates, pipeline stages and
#: expressions, some that Senorita does not have and some it refuses.
OPERATORS = [
    *[
        "$eq",
        "$ne",
        "$gt",
        "$gte",
        "$lt",
        "$lte",
        "$in",
        "$nin",
        "$exists",
        "$type",
        "$regex",
        "$options",
        "$not",
        "$and",
        "$or",
    ],
    *[
        "$nor",
        "$all",
        "$elemMatch",
        "$size",
        "$mod",
        "$expr",
        "$where",
        "$text",
        "$comment",
        "$function",
        "$contains",
        "$length",
        "$truthy",
    ],
    *[
        "$set",
        "$unset",
        "$inc",
        "$mul",
        "$min",
        "$max",
        "$rename",
        "$push",
        "$pull",
        "$pullAll",
        "$addToSet",
        "$pop",
    ],
    *["$currentDate", "$setOnInsert", "$each", "$slice", "$sort", "$position"],
    *[
        "$match",
        "$group",
        "$project",
        "$limit",
        "$skip",
        "$unwind",
        "$count",
        "$addFields",
        "$replaceRoot",
    ],
    *["$sortByCount", "$facet", "$lookup", "$sample", "$out", "$merge"],
    *[
        "$sum",
        "$avg",
        "$first",
        "$last",
        "$add",
        "$subtract",
        "$multiply",
        "$divide",
        "$concat",
        "$cond",
    ],
    *[
        "$ifNull",
        "$literal",
        "$toUpper",
        "$arrayElemAt",
        "$date",
        "$decimal",
        "$binary",
        "$uuid",
        "$dateOnly",
    ],
    "$",
    "$$ROOT",
]

#: Halves of surrogate pairs. JSON can bring them, but they are not valid Unicode, and
#: no record can hold them. (``st.text()`` makes none.)
halves = st.sampled_from(["\ud800", "a\udfff"])
names = st.one_of(
    st.text(max_size=6),
    st.sampled_from(OPERATORS),
    st.sampled_from(["_id", "a", "a.b", "b", "", ".", "a..b", "$x", "\x00", " ", "a.\ud800"]),
    halves,
)
scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),
    st.integers(-(2**70), 2**70),
    st.floats(),
    st.text(max_size=8),
    st.binary(max_size=4),
    halves,
)


def operators(among: list[str], operands: st.SearchStrategy[Any]) -> st.SearchStrategy[Any]:
    """Dicts of operators, marked as written by the application."""
    return st.dictionaries(st.sampled_from(among), operands, min_size=1, max_size=3).map(trusted)


#: Values of any depth. Some of the dicts in them are marked (``trusted``), so
#: that the operators in those are read as such.
values = st.recursive(
    scalars,
    lambda children: st.one_of(
        st.lists(children, max_size=4),
        st.dictionaries(names, children, max_size=4),
        operators(OPERATORS, children),
    ),
    max_leaves=16,
)


#: JSON-like values, as a request brings them.
json_values = st.recursive(
    st.one_of(st.none(), st.booleans(), st.integers(), st.floats(), st.text(max_size=8), halves),
    lambda children: st.one_of(
        st.lists(children, max_size=4), st.dictionaries(names, children, max_size=4)
    ),
    max_leaves=16,
)

# Wild values rarely look like a query, and the first check refuses the others.
# These have the shape of one, with wild values in some of the places.

paths = st.one_of(
    st.sampled_from(["_id", "a", "b", "c", "b.0", "c.d", "c.2.d", "c.5", "e.f.g", "new", "new.x"]),
    names,
)
conditions: st.SearchStrategy[Any] = st.deferred(
    lambda: operators(
        [
            *["$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$exists", "$type"],
            *["$regex", "$options", "$not", "$all", "$elemMatch", "$size"],
            *["$contains", "$length", "$truthy"],
        ],
        st.one_of(values, st.lists(scalars, max_size=3), conditions, filters),
    )
)
filters: st.SearchStrategy[Any] = st.deferred(
    lambda: st.one_of(
        st.dictionaries(paths, st.one_of(values, conditions), max_size=3),
        st.dictionaries(
            st.sampled_from(["$and", "$or", "$nor"]), st.lists(filters, max_size=3), max_size=2
        ),
    )
)
updates = st.dictionaries(
    st.sampled_from(
        [
            *["$set", "$unset", "$inc", "$mul", "$min", "$max", "$rename", "$currentDate"],
            *["$setOnInsert", "$push", "$addToSet", "$pull", "$pop"],
        ]
    ),
    st.dictionaries(
        paths,
        st.one_of(
            values,
            st.sampled_from([True, 1, -1, 0, 2.5, "b", "new.y"]),
            conditions,
            filters,
            operators(
                ["$each", "$position", "$slice"],
                st.one_of(st.lists(scalars, max_size=3), st.integers(-3, 3)),
            ),
        ),
        max_size=3,
    ),
    max_size=3,
)
projections = st.one_of(
    st.dictionaries(paths, st.sampled_from([0, 1, True, False]), max_size=3),
    st.lists(paths, max_size=3),
)
sorts = st.one_of(
    paths,
    st.dictionaries(paths, st.sampled_from([1, -1]), max_size=3),
    st.lists(st.one_of(paths, st.tuples(paths, st.sampled_from([1, -1, 0]))), max_size=3),
)
expressions = st.recursive(
    st.one_of(
        scalars,
        st.sampled_from(["$_id", "$a", "$b", "$c", "$c.d", "$e.f", "$missing", "$$ROOT", "$$X"]),
    ),
    lambda inner: st.one_of(
        st.lists(inner, max_size=3),
        st.dictionaries(names, inner, max_size=3),
        st.dictionaries(
            st.sampled_from(
                [
                    *["$add", "$subtract", "$multiply", "$divide", "$mod", "$abs", "$concat"],
                    *["$toLower", "$toUpper", "$cond", "$ifNull", "$eq", "$ne", "$gt"],
                    *["$gte", "$lt", "$lte", "$and", "$or", "$not", "$size", "$arrayElemAt"],
                    *["$in", "$literal"],
                ]
            ),
            st.one_of(inner, st.lists(inner, max_size=3)),
            min_size=1,
            max_size=1,
        ),
    ),
    max_leaves=8,
)


def stage(name: str, spec: st.SearchStrategy[Any]) -> st.SearchStrategy[Any]:
    return st.builds(lambda value: {name: value}, spec)


accumulators = st.dictionaries(
    st.sampled_from(
        ["$sum", "$avg", "$min", "$max", "$push", "$addToSet", "$first", "$last", "$count"]
    ),
    st.one_of(expressions, st.just({})),
    min_size=1,
    max_size=1,
)
field_paths = paths.map(lambda path: f"${path}")
#: Mostly a number that does something; it can be anything, too.
how_many = st.one_of(st.integers(-1, 5), st.integers(-1, 5), scalars)
stages = st.one_of(
    stage("$match", filters),
    stage("$project", st.dictionaries(paths, st.one_of(st.integers(0, 1), expressions))),
    stage("$addFields", st.dictionaries(paths, expressions, max_size=3)),
    stage("$set", st.dictionaries(paths, expressions, max_size=3)),
    stage("$unset", st.one_of(paths, st.lists(paths, max_size=3))),
    stage("$unwind", field_paths),
    stage(
        "$unwind",
        st.fixed_dictionaries(
            {"path": field_paths},
            optional={"includeArrayIndex": names, "preserveNullAndEmptyArrays": st.booleans()},
        ),
    ),
    stage(
        "$group",
        st.builds(
            lambda key, fields: {"_id": key, **fields},
            expressions,
            st.dictionaries(names, accumulators, max_size=3),
        ),
    ),
    stage("$sort", st.dictionaries(paths, st.sampled_from([1, -1]), max_size=3)),
    stage("$skip", how_many),
    stage("$limit", how_many),
    stage("$count", names),
    stage(
        "$lookup",
        st.fixed_dictionaries(
            {
                "from": st.sampled_from(["items", "none", "", "a.b"]),
                "localField": paths,
                "foreignField": paths,
                "as": paths,
            }
        ),
    ),
    values,
)

RECORDS = [
    {"_id": 1, "a": 1, "b": "x", "c": [1, 2, {"d": None}]},
    {"_id": 2, "a": 2.5, "b": ["x", "y"], "c": {"d": True}, "e": [{"f": [{"g": 1}, {}]}, 3]},
    {"_id": 3, "a": "text", "b": None, "c": [[1, 2], []], "e": {"f": math.nan}},
    {"_id": 4},
    {"_id": 5, "a": Decimal("1E+6000"), "b": 2**70, "c": b"x", "e": {"f": -math.inf}},
    {
        "_id": 6,
        "a": dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        "b": dt.date.max,
        "c": uuid.UUID(int=0),
    },
]


def works_or_refuses(action: Callable[[], Any]) -> Any:
    """What ``action`` returns; ``None`` if it raises a documented error. Any
    other exception fails the property."""
    try:
        return action()
    except SenoritaError:
        return None


def collection() -> Any:
    cluster = senorita.open_cluster()
    items = cluster["db"]["items"]
    items.insert_many(RECORDS)
    return items


def nested(depth: int, opening: str = "[", closing: str = "]") -> str:
    return opening * depth + closing * depth


# --- 16. Extended JSON and NDJSON -------------------------------------------------------------


@given(st.text())
@example(nested(100_000))
@example('{"a": ' + nested(100_000) + "}")
@example('{"$date": "2026-13-45"}')
@example('{"a": {"$decimal": "1e999999999"}}')
@example('{"a": 1' + "0" * 5000 + "}")
def test_extended_json_of_any_text(text: str) -> None:
    works_or_refuses(lambda: ejson.loads(text))


@given(
    st.dictionaries(
        names, st.one_of(json_values, st.dictionaries(st.sampled_from(OPERATORS), json_values))
    )
)
def test_extended_json_of_any_types(value: dict[str, Any]) -> None:
    text = json.dumps(value)
    record = works_or_refuses(lambda: ejson.loads(text))
    if record is not None:
        # What it read, it writes back so that it reads the same again.
        again = works_or_refuses(lambda: ejson.loads(ejson.dumps(record)))
        assert again is None or ejson.dumps(again) == ejson.dumps(record)


@given(st.lists(st.one_of(st.text(max_size=40), json_values.map(json.dumps)), max_size=8))
def test_ndjson_import_of_any_lines(lines: list[str]) -> None:
    items = collection()
    source = io.StringIO("\n".join(lines))
    works_or_refuses(lambda: items.import_ndjson(source))
    works_or_refuses(lambda: items.import_ndjson(io.StringIO("\n".join(lines)), mode="replace"))


# --- 17. Filters, updates, projections and pipelines ------------------------------------------


@given(st.one_of(filters, values))
def test_any_filter(spec: Any) -> None:
    items = collection()
    works_or_refuses(lambda: items.find(spec).to_list())
    works_or_refuses(lambda: items.count(spec))
    works_or_refuses(lambda: items.find_one(spec))


@given(st.one_of(filters, values), st.one_of(updates, values))
def test_any_update(spec: Any, change: Any) -> None:
    items = collection()
    works_or_refuses(lambda: items.update_many(spec, change))
    for record in RECORDS:
        works_or_refuses(lambda key=record["_id"]: items.update_one({"_id": key}, change))
    works_or_refuses(lambda: items.update_one(spec, change, upsert=True))
    # What an update left must still be records that read back.
    for record in items.find().to_list():
        assert isinstance(record, dict)


#: Pieces of conditions and changes in t-strings, and what is close to them.
pieces = st.lists(
    st.one_of(
        st.sampled_from(
            [
                *"abc()[]{}.,:;=<>!&|+-*/%@'\"\\\n\t #~^",
                *[
                    "and",
                    "or",
                    "not",
                    "in",
                    "is",
                    "None",
                    "True",
                    "for",
                    "if",
                    "any(",
                    "all(",
                    "len(",
                ],
                *[
                    "now()",
                    ".lower()",
                    ".startswith(",
                    ".matches(",
                    ".append(",
                    ".pop()",
                    "c.d",
                    "c[0]",
                ],
                *[
                    "==",
                    "+=",
                    "-=",
                    "*=",
                    "0",
                    "1.5",
                    "'x'",
                    "lambda",
                    "del",
                    "min(",
                    "x in",
                    "\u00b5",
                ],
                *["\ufb01", "\ufdd0", "__given_0__", "__given_7__", "\ud800", "'\ud800'"],
            ]
        ),
        st.text(max_size=3),
    ),
    max_size=14,
)
#: Whole ones, with wild values in the braces.
shapes = st.sampled_from(
    [
        *["a < {v}", "a == {v} or not b", "b in {v}", "{v} in b", "{v} not in c", "len(c) > {v}"],
        *["b.startswith({v})", "b.lower() == {v}", "b.lower() in {v}", "{v} in b.lower()", "{v}"],
        *[
            "b.matches({v})",
            "b.matches('x', {v})",
            "any(x == {v} for x in c)",
            "-{v} < a",
            "len(b) in {v}",
        ],
        *[
            "all(x.f == {v} for x in e if x.f)",
            "c == [1, {v}]",
            "e.f != {{'g': {v}}}".replace("{{", "{"),
        ],
        *[
            "a = {v}",
            "a += {v}",
            "a -= {v}; a *= {v}",
            "c.append({v})",
            "c.extend({v})",
            "c.add({v})",
        ],
        *["c.insert({v}, 1); c.pop()", "c.remove({v})", "a = max(a, {v})", "e.f = {v}; e.f.g = 1"],
    ]
).map(lambda text: text.replace("}}", "}"))


@given(
    st.one_of(
        st.tuples(pieces.map(" ".join), pieces.map(" ".join)),
        pieces.map(lambda parts: ("".join(parts), "")),
        shapes.map(lambda text: tuple(text.split("{v}", 1)) if "{v}" in text else (text, "")),
    ),
    st.one_of(values, conditions, filters),
)
@example(("not " * 3000 + "a", ""), None)
@example(("(" * 150 + "a" + ")" * 150, ""), None)
@example(("a" + ".b" * 3000, ""), None)
@example(("a" + "[0]" * 3000, ""), None)
@example(("a == " + "-" * 3000 + "1", ""), None)
@example(("a if 1 else " * 500 + "b", ""), None)
@example(("a == '" + "\\" * 50 + "'", ""), None)
def test_any_t_string(text: tuple[str, str], value: Any) -> None:
    before, after = text
    parts: list[str | Interpolation[Any]] = [before]
    for part in after.split("{v}"):
        parts += [Interpolation(value, "v"), part]
    items = collection()
    for template in (Template(before + after), Template(*parts)):
        works_or_refuses(lambda t=template: items.find(t).to_list())
        works_or_refuses(lambda t=template: items.count(t))
        works_or_refuses(lambda t=template: items.update_many({}, t))
    for record in items.find().to_list():
        assert isinstance(record, dict)


@given(st.one_of(projections, values))
@example([[]])  # finding 9
def test_any_projection(projection: Any) -> None:
    items = collection()
    works_or_refuses(lambda: items.find({}, projection).to_list())


@given(st.one_of(sorts, values), st.one_of(st.none(), values))
@example("_id", [])  # finding 10
def test_any_sort_hint_and_index(sort: Any, hint: Any) -> None:
    items = collection()
    in_memory = works_or_refuses(lambda: items.find({}, sort=sort).to_list())
    works_or_refuses(lambda: items.find({}, sort=sort, hint=hint).to_list())
    if works_or_refuses(lambda: items.create_index(sort)) is not None and in_memory is not None:
        # The index gives the order that sorting gives.
        assert repr(items.find({}, sort=sort).to_list()) == repr(in_memory)


@given(st.one_of(st.dictionaries(names, values, max_size=4), values), paths)
def test_any_record(record: Any, path: Any) -> None:
    items = collection()
    if works_or_refuses(lambda: items.insert_one(record)) is not None:
        assert items.count() == len(RECORDS) + 1
    works_or_refuses(lambda: items.insert_many([record, record]))
    works_or_refuses(lambda: items.replace_one({"_id": 1}, record))
    works_or_refuses(lambda: items.find_one_and_replace({"_id": 2}, record, upsert=True))
    works_or_refuses(lambda: items.distinct(path))
    for stored in items.find().to_list():
        assert isinstance(stored, dict)


@given(st.fixed_dictionaries({}, optional=dict.fromkeys(["skip", "limit", "timeout"], values)))
@example({"skip": 2**63})  # finding 13
@example({"skip": 1, "limit": 2**63 - 1})
@example({"timeout": 10**400})
def test_any_number_of_records(options: dict[str, Any]) -> None:
    items = collection()
    works_or_refuses(lambda: items.find({}, **options).to_list())
    for value in options.values():
        works_or_refuses(lambda value=value: items.find().batch_size(value).to_list())
        works_or_refuses(lambda value=value: items.find().to_list(value))


@given(st.lists(stages, max_size=4))
@example([{"$unwind": "$tags"}, {"$skip": 2**63}])  # finding 13
@example([{"$unwind": "$tags"}, {"$limit": 2**63}])
@example([{"$set": {"x": "$c", "y": ["$c", "$$ROOT"]}}])
@example([{"$group": {"_id": "$c", "x": {"$push": "$c"}, "y": {"$last": "$c"}}}])
@example([{"$group": {"_id": {"\ud800": None}}}])  # no UTF-8, so nothing for Rust
def test_any_pipeline(pipeline: list[Any]) -> None:
    items = collection()
    found = works_or_refuses(lambda: items.aggregate(pipeline).to_list())

    # Every dict and list has one place: to change it there changes nothing else.
    places: set[int] = set()
    waiting = [found or []]
    while waiting:
        value = waiting.pop()
        assert id(value) not in places
        places.add(id(value))
        inside = value.values() if isinstance(value, dict) else value
        waiting += [inner for inner in inside if isinstance(inner, (dict, list))]


# --- 18. Names ---------------------------------------------------------------------------------


@given(st.one_of(names, scalars, st.text()))
@example("a" * 10_000)
@example("con")
@example("db\x00")
def test_any_name(name: Any) -> None:
    works_or_refuses(lambda: validate_database_name(name))
    works_or_refuses(lambda: validate_collection_name(name))
    works_or_refuses(lambda: encode_record({name: 1}) if isinstance(name, str) else None)
    if isinstance(name, str):
        cluster = senorita.open_cluster()
        works_or_refuses(lambda: cluster[name][name].insert_one({"x": 1}))


# --- 19. senorita.toml --------------------------------------------------------------------------

toml_values = st.one_of(
    st.integers(-(2**63), 2**63 - 1).map(str),
    st.floats(allow_nan=False, allow_infinity=False).map(repr),
    st.sampled_from(["inf", "-inf", "nan", "true", "false", '"16MiB"', '"60s"', "[]", "{}"]),
    st.text(max_size=8).map(json.dumps),
    st.text(alphabet="0123456789", min_size=20, max_size=6000).map(json.dumps),
)
toml_files = st.lists(
    st.tuples(
        st.sampled_from(["storage", "durability", "limits", "transactions", "security", "logs"]),
        st.text(alphabet="abcdefghijklmnopqrstuvwxyz_", min_size=1, max_size=20),
        toml_values,
    ),
    max_size=6,
).map(lambda entries: "\n".join(f"[{s}]\n{k} = {v}" for s, k, v in entries))
LIMITS = "[limits]\nmax_nesting_depth = "


@given(st.one_of(toml_files, st.text().map(str.encode), st.binary()))
@example(("a = " + nested(100_000)).encode())  # finding 4
@example(b"[storage]\npage_size = \xff\xfe")  # finding 4: not UTF-8
@example((LIMITS + "inf").encode())  # finding 5
@example(('[storage]\ncache_size = "' + "9" * 5000 + '"').encode())  # finding 6
def test_any_settings_file(text: str | bytes) -> None:
    data = text.encode() if isinstance(text, str) else text
    with tempfile.TemporaryDirectory() as folder, warnings.catch_warnings():
        warnings.simplefilter("ignore")
        path = Path(folder) / "senorita.toml"
        path.write_bytes(data)
        works_or_refuses(lambda: Config.load(path))


def as_toml(value: Any) -> str:
    """A value as a file has it, with tables and lists inside."""
    if isinstance(value, dict):
        return "{" + ", ".join(f"{json.dumps(k)} = {as_toml(v)}" for k, v in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ", ".join(map(as_toml, value)) + "]"
    return json.dumps(value)


words = st.sampled_from(["key", "index", "unique", "expire", "indx", "folder", "name", "create"])
field_names = st.one_of(
    st.sampled_from(["id", "_id", "a", "-a", "a.b", "", "a..b", "$x"]), st.text()
)
of_a_word = st.recursive(
    st.one_of(field_names, st.sampled_from(["30m", "main", True, False, 5, 0.5])),
    lambda inner: st.one_of(
        st.lists(inner, max_size=3), st.dictionaries(field_names, inner, max_size=3)
    ),
    max_leaves=6,
)
setups = st.one_of(
    st.dictionaries(
        st.sampled_from(["collections.a", "collections.b"]),
        st.dictionaries(words, of_a_word, max_size=2),
        max_size=2,
    ),
    st.dictionaries(
        st.one_of(
            st.sampled_from(["database", "collections", "collections.a", "limits"]), st.text()
        ),
        st.dictionaries(st.one_of(words, st.text()), of_a_word, max_size=4),
        max_size=3,
    ),
)


@given(setups, setups)
@example({"collections.a": {"unique": ["b"]}}, {"collections.a": {"index": ["b"]}})
@example({"collections.a": {"expire": {"b": "30m"}}}, {"collections.a": {}})
def test_any_setup_file(first: dict[str, Any], second: dict[str, Any]) -> None:
    """The second one is for a later start of the program."""
    with tempfile.TemporaryDirectory() as folder, warnings.catch_warnings():
        warnings.simplefilter("ignore")
        cluster = senorita.open_cluster()
        for setup in (first, second):
            path = Path(folder) / "senorita.toml"
            lines = (
                "\n".join([f"[{name}]", *(f"{json.dumps(k)} = {as_toml(v)}" for k, v in t.items())])
                for name, t in setup.items()
            )
            path.write_bytes("\n".join(lines).encode("utf-8", "surrogatepass"))
            read = works_or_refuses(lambda path=path: _setup.read(path, main=True))
            if read is not None:
                works_or_refuses(lambda setup=read[0]: _setup.apply(setup, cluster))
                works_or_refuses(lambda setup=read[0]: setup.check_name("b"))
                assert all(spec.setup for _, spec in _setup.leftovers(read[0], cluster))
        assert cluster.check(deep=True)["ok"]


@given(st.one_of(st.text(), st.integers(), st.floats(), st.booleans()))
@example("9" * 5000)  # finding 6
@example(float("inf"))
def test_any_size_or_duration(value: Any) -> None:
    works_or_refuses(lambda: parse_size(value))
    works_or_refuses(lambda: parse_duration(value))


# --- 20. $regex ---------------------------------------------------------------------------------


@given(
    st.one_of(
        st.text(max_size=40),
        st.sampled_from(["(a+)+$", "[", "\\", "(?P<", "a{1000000}", "(?=x)", "\\p{L}", "\x00"]),
        halves,
    ),
    st.one_of(st.text(alphabet="imsxuUl", max_size=4), st.text(max_size=4), st.integers(), halves),
)
def test_any_regex(pattern: str, options: Any) -> None:
    items = collection()
    works_or_refuses(lambda: items.find({"b": trusted({"$regex": pattern})}).to_list())
    works_or_refuses(
        lambda: items.find({"b": trusted({"$regex": pattern, "$options": options})}).to_list()
    )


# --- 21. Backup manifests -----------------------------------------------------------------------


@given(st.one_of(json_values.map(json.dumps), st.text(), st.binary()))
@example(nested(100_000))  # finding 3
@example('{"format": 1, "files": []}')
@example('{"format": 99}')
def test_any_backup_manifest(manifest: str | bytes) -> None:
    data = manifest.encode() if isinstance(manifest, str) else manifest
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "backup"
        path.mkdir()
        (path / backup_module.MANIFEST).write_bytes(data)
        works_or_refuses(lambda: backup_module._read(path))
        # Listing leaves out a backup whose manifest it cannot read.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            works_or_refuses(lambda: senorita.list_backups(folder))


# --- 22. Page tokens --------------------------------------------------------------------------


@given(st.data())
def test_any_page_token(data: st.DataObject) -> None:
    """A client sends it back with its next request, so it can hold anything."""
    items = collection()
    sort = data.draw(st.sampled_from(["_id", ("_id", -1), "a", [("a", -1), ("b", 1)], "c.d"]))
    cursor = items.find({}, sort=sort, limit=2)
    assert len(cursor.to_list()) == 2
    token = cursor.last_token
    # Changed as text,
    at = data.draw(st.integers(0, len(token)))
    end = data.draw(st.integers(at, len(token)))
    changed = token[:at] + data.draw(st.text(max_size=8)) + token[end:]
    # or by somebody who knows what is in it.
    record = decode_record(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)))
    for name in data.draw(st.sets(st.sampled_from(sorted(record)))):
        if data.draw(st.booleans()):
            del record[name]
        else:
            record[name] = data.draw(
                st.one_of(json_values, st.binary(), st.lists(st.binary(), max_size=3))
            )
    crafted = works_or_refuses(lambda: encode_record(record, check_names=False))
    tokens = [changed, data.draw(st.one_of(st.text(), values))]
    if crafted is not None:
        tokens.append(base64.urlsafe_b64encode(crafted).rstrip(b"=").decode("ascii"))
    for wild in tokens:
        works_or_refuses(lambda wild=wild: items.find({}, sort=sort, after=wild).to_list())
