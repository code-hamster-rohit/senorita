"""Extended JSON and NDJSON export/import (both engines)."""

from __future__ import annotations

import datetime as dt
import enum
import io
import json
import math
import uuid
from collections import OrderedDict
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

import senorita
from senorita import ejson

from .test_codec import records

# --- extended JSON ----------------------------------------------------------------


@given(records)
def test_any_record_survives_a_round_trip(record: dict[str, Any]) -> None:
    assert ejson.loads(ejson.dumps(record)) == record


class Color(enum.StrEnum):
    RED = "red"


class Old(str, enum.Enum):  # noqa: UP042 (its str() is another text than its value)
    NAME = "name"


class Size(int, enum.Enum):
    HUGE = 2**70
    SMALL = 5


class Moment(dt.datetime):
    pass


def test_values_of_classes_of_the_program() -> None:
    """What a model gives: they come out as the values that a record keeps of them."""
    record = {
        "color": Color.RED,
        Old.NAME: Old.NAME,
        "sizes": (Size.SMALL, Size.HUGE),
        "at": [Moment(2026, 1, 2, tzinfo=dt.UTC), dt.datetime(999, 1, 2)],
        "map": MappingProxyType({"a": OrderedDict(b=None)}),
        "raw": [bytearray(b"\x00"), memoryview(b"\xff")],
    }
    assert ejson.dumps(record) == (
        '{"color":"red","name":"name","sizes":[5,{"$bigint":"1180591620717411303424"}],'
        '"at":[{"$date":"2026-01-02T00:00:00.000000Z"},{"$date":"0999-01-02T00:00:00.000000Z"}],'
        '"map":{"a":{"b":null}},'
        '"raw":[{"$binary":"AA=="},{"$binary":"/w=="}]}'
    )


TYPES = [
    "2026-01-02T03:04:05Z",
    "0123456789ABCDEF01234567",
    "012345678901234567890123",
    "AP8=",
    "NaN",
    "5",
    5,
    {"$date": "2026-01-02T03:04:05Z"},
    {"$date": {"$numberLong": "5"}},
    {"$oid": "0123456789ABCDEF01234567"},
    {"$oid": "012345678901234567890123"},
    {"$binary": {"base64": "AP8=", "subType": "00"}},
    {"$float": "Infinity"},
    {"$bigint": "5"},
    {"a": {"$dateOnly": "2026-01-02"}, "b": {"$decimal": "1.50"}},
]
KINDS = sorted(ejson._OURS | ejson._MONGODB | {"$bogus", "$", "a", "b"})


@given(
    st.recursive(
        st.sampled_from(TYPES),
        lambda inner: (
            st.lists(inner, max_size=3) | st.dictionaries(st.sampled_from(KINDS), inner, max_size=2)
        ),
        max_leaves=6,
    ),
    st.booleans(),
)
@example({"$decimal": {"$oid": "012345678901234567890123"}}, True)
@example({"$decimal": {"$oid": "012345678901234567890123"}}, False)
@example({"$date": {"$date": "2026-01-02T03:04:05Z"}}, False)
def test_a_line_is_read_as_from_json_reads_it(value: Any, escaped: bool) -> None:
    """``loads`` converts most lines while it reads them, which must change nothing."""
    line = json.dumps({"value": value})
    if escaped:
        line = line.replace("$", "\\u0024")  # it says the same

    def outcome(read: Callable[[], Any]) -> str:
        try:
            return repr(read())
        except senorita.ValidationError:
            return "refused"  # if several things are wrong, each way may name another one

    want = outcome(lambda: ejson.from_json({"value": value}))
    assert outcome(lambda: ejson.loads(line)) == want


def test_bytes_and_deep_nesting() -> None:
    assert ejson.loads(b'{"a": {"$dateOnly": "2026-01-02"}}') == {"a": dt.date(2026, 1, 2)}  # type: ignore[arg-type]
    deep: Any = {}
    for _ in range(100_000):
        deep = {"a": deep}
    with pytest.raises(senorita.ValidationError, match="nested too deeply"):
        ejson.dumps(deep)


def test_special_types() -> None:
    record = {
        "when": dt.datetime(2026, 12, 10, 15, 30, tzinfo=dt.timezone(dt.timedelta(hours=5))),
        "day": dt.date(2026, 1, 2),
        "price": Decimal("12.50"),
        "raw": b"\x00\xff",
        "id": uuid.UUID(int=5),
        "big": -(2**80),
        "safe": 2**53 - 1,
        "inf": float("-inf"),
        "nested": [{"t": (1, 2)}],
    }
    text = ejson.dumps(record)
    assert '"$date":"2026-12-10T10:30:00.000000Z"' in text  # converted to UTC
    assert '"safe":9007199254740991' in text
    back = ejson.loads(text)
    assert back["when"] == record["when"] and back["when"].tzinfo == dt.UTC
    assert str(back["price"]) == "12.50"
    assert back["big"] == -(2**80) and back["inf"] == float("-inf")
    assert back["nested"] == [{"t": [1, 2]}]
    assert math.isnan(ejson.loads(ejson.dumps({"x": float("nan")}))["x"])


@pytest.mark.parametrize(
    ("line", "message"),
    [
        ("not json", "invalid JSON"),
        ("[1, 2]", "JSON object"),
        ('{"$date": "2026-01-01T00:00:00Z"}', "JSON object .* got datetime"),
        ('{"a": ' + "[" * 100_000 + "]" * 100_000 + "}", "nested too deeply"),
        (
            f'{{"_id": {{"$oid": "{"0" * 24}"}}, "a": {"[" * 5_000 + "]" * 5_000}}}',
            "nested too deeply",
        ),
        ('{"a": ' + "1" * 5_000 + "}", "too many digits"),
        ('{"a": {"$bigint": "' + "1" * 5_000 + '"}}', "\\$bigint"),
        ('{"a": NaN}', "bare NaN"),
        ('{"a": {"$date": "2026-01-01T00:00:00"}}', "\\$date"),
        ('{"a": {"$decimal": "twelve"}}', "\\$decimal"),
        ('{"a": {"$binary": "!!"}}', "\\$binary"),
        ('{"a": {"$uuid": "nope"}}', "\\$uuid"),
        ('{"a": {"$float": "inf"}}', "\\$float"),
        ('{"a": {"$bogus": "x"}}', "unknown extended JSON type"),
        ('{"a": {"$date": 5}}', "\\$date"),
        ('{"a": {"$date": {"$numberLong": "x"}}}', "\\$date"),
        ('{"a": {"$date": {"$numberLong": "99999999999999999999"}}}', "\\$date"),
        ('{"a": {"$date": "0001-01-01T00:00:00+05:00"}}', "\\$date"),
        ('{"a": {"$oid": "xyz"}}', "\\$oid"),
        ('{"a": {"$numberLong": 5}}', "\\$numberLong"),
        ('{"a": {"$numberDecimal": "many"}}', "\\$numberDecimal"),
        ('{"a": {"$binary": {"base64": "AP8="}}}', "\\$binary"),
        ('{"a": {"$binary": {"base64": "AP8=", "subType": "04"}}}', "\\$binary"),
        ('{"a": {"$timestamp": {"t": 1, "i": 1}}}', "unknown extended JSON type '\\$timestamp'"),
    ],
)
def test_invalid_lines(line: str, message: str) -> None:
    with pytest.raises(senorita.ValidationError, match=message):
        ejson.loads(line)


@pytest.mark.parametrize("year", [1, 999, 9999])
def test_early_and_late_years(year: int) -> None:
    record = {
        "at": dt.datetime(year, 1, 2, 3, 4, 5, 6, tzinfo=dt.UTC),
        "day": dt.date(year, 12, 31),
    }
    text = ejson.dumps(record)
    assert f'"{year:04d}-01-02T03:04:05.000006Z"' in text
    assert ejson.loads(text) == record


def test_unsupported_type_on_export() -> None:
    with pytest.raises(senorita.ValidationError):
        ejson.dumps({"x": {1, 2}})


# --- export / import ----------------------------------------------------------------


def sample(n: int) -> list[dict[str, Any]]:
    return [
        {
            "_id": i,
            "name": f"señor {i}",
            "price": Decimal(i) / 4,
            "at": dt.datetime(2026, 1, 1, tzinfo=dt.UTC) + dt.timedelta(minutes=i),
            "tags": ["x", "y"][: i % 3],
        }
        for i in range(n)
    ]


def test_round_trip_through_a_file(cluster: senorita.Cluster, tmp_path: Path) -> None:
    source = cluster["db"]["source"]
    source.insert_many(sample(2500))  # more than one export chunk
    path = tmp_path / "out.ndjson"
    assert source.export_ndjson(path) == 2500
    assert not (tmp_path / "out.ndjson.partial").exists()
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2500 and '"_id":0' in lines[0]

    target = cluster["db"]["target"]
    target.create_index("name", unique=True)  # imports maintain indexes
    assert target.import_ndjson(path, batch_size=700) == senorita.ImportResult(2500, 0, 2500)
    assert target.find(sort="_id").to_list() == source.find(sort="_id").to_list()
    assert target.find({"name": "señor 7"}).explain().winning_index == "name_1"


def test_filtered_export_and_missing_collection(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many(sample(20))
    out = io.StringIO()
    assert coll.export_ndjson(out, {"tags": "y"}) == 6
    assert cluster["db"]["none"].export_ndjson(io.StringIO()) == 0


def test_interrupted_export_leaves_no_file(
    cluster: senorita.Cluster, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many(sample(50))
    calls = 0
    real = ejson.dumps

    def failing(record: Any) -> str:
        nonlocal calls
        calls += 1
        if calls > 10:
            raise OSError("disk full")
        return real(record)

    monkeypatch.setattr(ejson, "dumps", failing)
    path = tmp_path / "out.ndjson"
    with pytest.raises(OSError, match="disk full"):
        coll.export_ndjson(path)
    assert not [p for p in tmp_path.iterdir() if p.name.startswith("out")]  # nor .partial


def test_bad_line_reports_its_number_and_resumes(cluster: senorita.Cluster) -> None:
    lines = [ejson.dumps(r) for r in sample(10)]
    lines.insert(6, "{broken")
    text = "\n".join(lines) + "\n"
    coll = cluster["db"]["c"]
    with pytest.raises(senorita.ValidationError, match="line 7") as info:
        coll.import_ndjson(io.StringIO(text), batch_size=4)
    assert "resume with start_line=7" in "\n".join(info.value.__notes__)
    assert coll.count() == 6  # everything before the bad line
    result = coll.import_ndjson(io.StringIO(text), start_line=8)
    assert result.inserted == 4 and coll.count() == 10


def test_duplicate_batch_is_rejected_whole_and_replace_mode(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 5, "name": "old"})
    text = "\n".join(ejson.dumps(r) for r in sample(8)) + "\n"
    with pytest.raises(senorita.DuplicateKeyError) as info:
        coll.import_ndjson(io.StringIO(text), batch_size=4)
    assert "4 records were imported before line 5" in "\n".join(info.value.__notes__)
    assert coll.count() == 5  # first batch (ids 0-3) plus the old record
    result = coll.import_ndjson(io.StringIO(text), mode="replace", start_line=5)
    assert (result.inserted, result.replaced) == (3, 1)
    assert coll.find_one({"_id": 5})["name"] == "señor 5"  # type: ignore[index]


def test_blank_lines_records_without_id_and_options(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    text = '\n{"a": 1}\n   \n{"a": 2}\n'
    assert coll.import_ndjson(io.StringIO(text), mode="replace").inserted == 2
    for bad in ({"mode": "merge"}, {"batch_size": 0}, {"start_line": 0}):
        with pytest.raises(senorita.ValidationError):
            coll.import_ndjson(io.StringIO(text), **bad)


#: One record in both forms of MongoDB's Extended JSON 2.
CANONICAL = """{"_id": {"$oid": "65A1F0C2E4B0A1B2C3D4E5F6"}, "pieces": {"$numberInt": "5"},
"seen": {"$numberLong": "9007199254740993"}, "weight": {"$numberDouble": "1.5"},
"far": {"$numberDouble": "-Infinity"}, "price": {"$numberDecimal": "35.50"},
"added": {"$date": {"$numberLong": "1705132800123"}},
"before": {"$date": {"$numberLong": "-1000"}}, "tags": [{"$numberInt": "1"}, "x"],
"photo": {"$binary": {"base64": "AP8=", "subType": "00"}},
"key": {"$binary": {"base64": "AAAAAAAAAAAAAAAAAAAABQ==", "subType": "04"}}}"""
RELAXED = """{"_id": {"$oid": "65a1f0c2e4b0a1b2c3d4e5f6"}, "pieces": 5,
"seen": 9007199254740993, "weight": 1.5,
"far": {"$numberDouble": "-Infinity"}, "price": {"$numberDecimal": "35.50"},
"added": {"$date": "2024-01-13T09:00:00.123+0100"},
"before": {"$date": "1969-12-31T23:59:59Z"}, "tags": [1, "x"],
"photo": {"$binary": {"base64": "AP8=", "subType": "00"}},
"key": {"$uuid": "00000000-0000-0000-0000-000000000005"}}"""


@pytest.mark.parametrize("text", [CANONICAL, RELAXED])
def test_what_mongoexport_writes(cluster: senorita.Cluster, text: str) -> None:
    products = cluster["shop"]["products"]
    products.import_ndjson(io.StringIO(text.replace("\n", " ")))
    record = {
        "_id": "65a1f0c2e4b0a1b2c3d4e5f6",
        "pieces": 5,
        "seen": 9007199254740993,
        "weight": 1.5,
        "far": -math.inf,
        "price": Decimal("35.50"),
        "added": dt.datetime(2024, 1, 13, 8, 0, 0, 123_000, tzinfo=dt.UTC),
        "before": dt.datetime(1969, 12, 31, 23, 59, 59, tzinfo=dt.UTC),
        "tags": [1, "x"],
        "photo": b"\x00\xff",
        "key": uuid.UUID(int=5),
    }
    [found] = products.find()
    assert found == record
    assert [type(value) for value in found.values()] == [type(value) for value in record.values()]
    assert products.get("65a1f0c2e4b0a1b2c3d4e5f6") == record
    written = io.StringIO()
    products.export_ndjson(written)
    assert ejson.loads(written.getvalue()) == record, "it leaves in Senorita's own form"
