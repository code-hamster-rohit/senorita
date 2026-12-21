"""Fuzz properties of what Senorita reads from outside (M7 design, step 6,
targets 16 to 21): extended JSON and NDJSON, queries, names, the settings
file, ``$regex`` and backup manifests.

Each property hands a parser wild input and checks one thing: the parser
works, or it refuses the input with one of Senorita's documented errors
(``senorita.errors``), never another exception. The ``@example``s are inputs
that broke one of them once, and stay. The Rust parsers are fuzzed in
``fuzz/`` (``fuzz/README.md``).

They run in the test suite like the other properties; the long fuzzing run
gives them many more examples (``HYPOTHESIS_PROFILE=fuzz``).
"""

from __future__ import annotations

import io
import json
import tempfile
import warnings
from collections.abc import Callable
from pathlib import Path
from typing import Any

from hypothesis import example, given
from hypothesis import strategies as st

import senorita
from senorita import ejson, trusted
from senorita._client import backup as backup_module
from senorita._codec import encode_record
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

names = st.one_of(
    st.text(max_size=6),
    st.sampled_from(OPERATORS),
    st.sampled_from(["_id", "a", "a.b", "b", "", ".", "a..b", "$x", "\x00", " "]),
)
scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),
    st.integers(-(2**70), 2**70),
    st.floats(),
    st.text(max_size=8),
    st.binary(max_size=4),
)


def values(marked: bool) -> st.SearchStrategy[Any]:
    """Values of any depth; with ``marked``, every dict is marked as written by
    the application (``trusted``), so the operators in it are read as such."""

    def dicts(children: st.SearchStrategy[Any]) -> st.SearchStrategy[Any]:
        made = st.dictionaries(names, children, max_size=4)
        return made.map(trusted) if marked else made

    return st.recursive(
        scalars,
        lambda children: st.one_of(st.lists(children, max_size=4), dicts(children)),
        max_leaves=16,
    )


#: JSON-like values, as a request brings them.
json_values = st.recursive(
    st.one_of(st.none(), st.booleans(), st.integers(), st.floats(), st.text(max_size=8)),
    lambda children: st.one_of(
        st.lists(children, max_size=4), st.dictionaries(names, children, max_size=4)
    ),
    max_leaves=16,
)

RECORDS = [
    {"_id": 1, "a": 1, "b": "x", "c": [1, 2, {"d": None}]},
    {"_id": 2, "a": 2.5, "b": ["x", "y"], "c": {"d": True}},
    {"_id": 3, "a": "text", "b": None},
    {"_id": 4},
]


def works_or_refuses(action: Callable[[], Any]) -> Any:
    """What ``action`` returns; ``None`` if it raises a documented error. Any
    other exception fails the property."""
    try:
        return action()
    except SenoritaError:
        return None


def collection() -> Any:
    cluster = senorita.open()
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


@given(st.one_of(values(marked=True), values(marked=False)))
def test_any_filter(spec: Any) -> None:
    items = collection()
    works_or_refuses(lambda: items.find(spec).to_list())
    works_or_refuses(lambda: items.count(spec))
    works_or_refuses(lambda: items.find_one(spec))


@given(st.one_of(values(marked=True), values(marked=False)), values(marked=True))
def test_any_update(spec: Any, change: Any) -> None:
    items = collection()
    works_or_refuses(lambda: items.update_many(spec, change))
    works_or_refuses(lambda: items.update_one({"_id": 1}, change))
    # What an update left must still be records that read back.
    for record in items.find().to_list():
        assert isinstance(record, dict)


@given(st.one_of(values(marked=True), values(marked=False)))
def test_any_projection(projection: Any) -> None:
    items = collection()
    works_or_refuses(lambda: items.find({}, projection).to_list())


@given(st.lists(values(marked=True), max_size=4))
def test_any_pipeline(pipeline: list[Any]) -> None:
    items = collection()
    works_or_refuses(lambda: items.aggregate(pipeline).to_list())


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
        cluster = senorita.open()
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
    ),
    st.one_of(st.text(alphabet="imsxuUl", max_size=4), st.text(max_size=4), st.integers()),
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
