"""Extended JSON and NDJSON export/import (both engines)."""

from __future__ import annotations

import contextlib
import datetime as dt
import enum
import gzip
import io
import json
import math
import re
import threading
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

from ._clusters import create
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


def test_an_export_is_of_one_moment(
    cluster: senorita.Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many(sample(30))
    want = coll.find(sort="_id").to_list()
    monkeypatch.setattr("senorita._client._ndjson._EXPORT_CHUNK", 7)

    class Out(io.StringIO):
        def write(self, text: str) -> int:
            if not self.tell():  # when the first record is written, others change the rest
                writer.start()
                writer.join()
            return super().write(text)

    def change() -> None:
        coll.delete_many(senorita.F._id >= 20)
        coll.update_many({}, {"$set": {"name": "new"}})
        coll.insert_one({"_id": 99})

    writer = threading.Thread(target=change)
    out = Out()
    assert coll.export_ndjson(out) == 30
    assert [ejson.loads(line) for line in out.getvalue().splitlines()] == want
    assert coll.count() == 21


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


def note_of(error: BaseException) -> str:
    (note,) = error.__notes__
    return note


def test_the_line_at_fault(cluster: senorita.Cluster) -> None:
    """Out of a thousand in a batch."""
    coll = cluster["db"]["c"]
    lines = [ejson.dumps({"_id": n, "email": f"p{n}"}) for n in range(20)]

    def refused(kind: type[Exception], line: int, text: str, about: str, **more: Any) -> None:
        wrong = [*lines[: line - 1], text, *lines[line:]]
        for mode in ("insert", "replace") if "mode" not in more else (more["mode"],):
            coll.delete_many({})
            with pytest.raises(kind) as info:
                coll.import_ndjson(io.StringIO("\n".join(wrong)), batch_size=8, mode=mode)
            assert note_of(info.value) == (
                f"It is about {about}. 8 records were imported before line 9; resume with "
                "start_line=9"
            )
            assert coll.count() == 8

    refused(senorita.ValidationError, 12, '{"_id": [1]}', "line 12")
    refused(senorita.ValidationError, 9, '{"_id": 5, "a": {"\\u0000": 1}}', "line 9")
    coll.create_index("email", unique=True)
    refused(senorita.DuplicateKeyError, 13, '{"_id": 50, "email": "p10"}', "line 13")
    refused(senorita.DuplicateKeyError, 16, '{"_id": 50, "email": "p2"}', "line 16")
    twice = '{"_id": 9}'
    refused(senorita.DuplicateKeyError, 14, twice, "line 10 and 14", mode="insert")

    rules = cluster._rules.setdefault("db", {}).setdefault("c", [])
    rules.append(lambda record: record.email != "p10")
    try:
        refused(senorita.ValidationError, 20, lines[19], "line 11")
    finally:
        rules.clear()


def test_replacing_is_like_one_after_another(cluster: senorita.Cluster) -> None:
    coll, by_hand = cluster["db"]["c"], cluster["db"]["d"]
    for target in (coll, by_hand):
        target.create_index("tags")
        target.create_index("email", unique=True)
        target.insert_many([{"_id": n, "email": f"p{n}", "tags": ["old", n]} for n in range(6)])
    records: list[dict[str, Any]] = [
        {"_id": 0, "email": "new", "tags": []},  # which frees p0
        {"_id": 7, "email": "p0"},
        {"_id": 7, "email": "p7", "tags": ["twice"]},
        {"_id": 8, "email": "p0"},
        {"_id": 2, "email": "p2", "tags": ["old", 2]},  # as it was
        {"_id": 0, "email": "p0x", "tags": ["again"]},
    ]
    text = "\n".join(map(ejson.dumps, records))
    result = coll.import_ndjson(io.StringIO(text), mode="replace")
    assert (result.inserted, result.replaced, result.lines) == (2, 4, 6)
    for record in records:
        by_hand.replace_one({"_id": record["_id"]}, record, upsert=True)
    assert coll.find(sort="_id").to_list() == by_hand.find(sort="_id").to_list()
    assert cluster.check(deep=True)["ok"]
    # The same again changes nothing.
    assert coll.import_ndjson(io.StringIO(text.splitlines()[3]), mode="replace").replaced == 1


def test_replacing_takes_one_commit_per_batch(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        cluster._maintenance.stop()
        coll = cluster["db"]["c"]
        coll.insert_many(sample(50))
        text = "\n".join(ejson.dumps(r | {"name": "new"}) for r in sample(100))
        before = cluster.metrics()["commits"]["done"]
        result = coll.import_ndjson(io.StringIO(text), mode="replace", batch_size=25)
        assert (result.inserted, result.replaced) == (50, 50)
        assert cluster.metrics()["commits"]["done"] - before == 4
        assert coll.count({"name": "new"}) == 100
        # What is the same already is not written again.
        coll.update_one({"_id": sample(100)[30]["_id"]}, {"$set": {"name": "newer"}})
        before = cluster.metrics()["commits"]["done"]
        result = coll.import_ndjson(io.StringIO(text), mode="replace", batch_size=25)
        assert (result.inserted, result.replaced) == (0, 100)
        assert cluster.metrics()["commits"]["done"] - before == 1
        assert coll.count({"name": "new"}) == 100


def test_replacing_what_has_expired(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.create_index("at", expire_after="1h")
    now = dt.datetime.now(dt.UTC).replace(microsecond=0)
    old = {"at": now - dt.timedelta(hours=2)}
    with cluster["db"].cluster.transaction() as txn:  # which hides none of them from us
        txn["db"]["c"].insert_many([{"_id": 1} | old, {"_id": 2, "at": now}])
    text = "\n".join(ejson.dumps({"_id": n, "at": now, "n": n}) for n in (1, 2, 3))
    result = coll.import_ndjson(io.StringIO(text), mode="replace")
    assert (result.inserted, result.replaced) == (2, 1)  # nobody could see the first one
    assert coll.find(sort="_id").to_list() == [{"_id": n, "at": now, "n": n} for n in (1, 2, 3)]


def test_a_collection_with_another_key(cluster: senorita.Cluster) -> None:
    coll = cluster["db"].create_collection("products", key="name")
    coll.insert_one({"name": "Lamp", "price": 1})
    text = '{"price": 2, "name": "Lamp"}\n{"name": "Desk"}\n'
    result = cluster["db"]["products"].import_ndjson(io.StringIO(text), mode="replace")
    assert (result.inserted, result.replaced) == (1, 1)
    assert list(coll.find_one({"name": "Lamp"}) or ()) == ["name", "price"]
    with pytest.raises(senorita.ValidationError, match="needs its key") as info:
        coll.import_ndjson(io.StringIO('{"name": "x"}\n{"_id": 5}'), mode="replace")
    assert note_of(info.value).startswith("It is about line 2. 0 records were imported")


def test_an_import_in_a_transaction(cluster: senorita.Cluster) -> None:
    text = "\n".join(map(ejson.dumps, sample(5)))
    for commit in (False, True):
        with cluster.transaction() as txn:
            coll = txn["db"]["c"]
            coll.import_ndjson(io.StringIO(text), batch_size=2)
            coll.import_ndjson(io.StringIO(text), batch_size=2, mode="replace")
            out = io.StringIO()
            assert coll.export_ndjson(out) == coll.count() == 5
            if not commit:
                txn.rollback()
        assert cluster["db"]["c"].count() == (5 if commit else 0)


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig", "utf-16-le", "utf-16-be"])
def test_files_of_other_programs(cluster: senorita.Cluster, tmp_path: Path, encoding: str) -> None:
    """Editors put a mark before UTF-8. Windows PowerShell writes UTF-16, and what is not
    ASCII is wrong by then."""
    records = sample(300)
    text = "\n".join(map(ejson.dumps, records))
    wide = encoding.startswith("utf-16")
    path = tmp_path / "in.ndjson"
    path.write_text(("\ufeff" if wide else "") + text, encoding=encoding, newline="\r\n")
    coll = cluster["db"]["c"]
    source: Any = path
    if wide:
        with pytest.raises(senorita.ValidationError, match=r"is UTF-16 text.*--out"):
            coll.import_ndjson(path)
        source = open(path, encoding="utf-16")  # noqa: SIM115
    with contextlib.closing(source) if wide else contextlib.nullcontext():
        assert coll.import_ndjson(source) == senorita.ImportResult(300, 0, 300)
    assert coll.find(sort="_id").to_list() == records


def test_sources_that_are_open(cluster: senorita.Cluster, tmp_path: Path) -> None:
    coll = cluster["db"]["c"]
    text = "\n".join(map(ejson.dumps, sample(30))).encode()
    with gzip.open(tmp_path / "in.gz", "wb") as file:
        file.write(b"\xef\xbb\xbf" + text)
    with gzip.open(tmp_path / "in.gz") as packed:  # it gives bytes
        assert coll.import_ndjson(packed, mode="replace").inserted == 30
    (tmp_path / "in").write_bytes(b"\xef\xbb\xbf" + text)
    with open(tmp_path / "in", encoding="utf-8") as opened:
        assert coll.import_ndjson(opened, mode="replace").replaced == 30
    assert coll.import_ndjson(iter(text.splitlines()), mode="replace").replaced == 30


def test_what_is_not_text(cluster: senorita.Cluster, tmp_path: Path) -> None:
    coll = cluster["db"]["c"]
    lines = [ejson.dumps(record).encode() for record in sample(400)]
    lines[250] = b'{"_id": 250, "name": "se\xf1or"}'  # as Latin-1 has it
    path = tmp_path / "in.ndjson"
    path.write_bytes(b"\n".join(lines))
    for source in (path, iter(lines)):
        coll.delete_many({})
        with pytest.raises(
            senorita.ValidationError, match=r"^line 251: it is not UTF-8 text"
        ) as info:
            coll.import_ndjson(source, batch_size=100)
        assert note_of(info.value) == (
            "250 records were imported before line 251; resume with start_line=251"
        )
        assert coll.count() == 250
    # An open file decodes many lines at once, so it is less exact.
    with open(path, encoding="utf-8") as opened:
        coll.delete_many({})
        with pytest.raises(senorita.ValidationError, match="or one soon after it: 'utf-8'") as info:
            coll.import_ndjson(opened, batch_size=100)
        found = re.search(r"before line (\d+); resume with start_line=(\d+)$", note_of(info.value))
        assert found is not None and found[1] == found[2] == str(coll.count() + 1)
        assert 0 < coll.count() <= 250


def test_blank_lines_records_without_id_and_options(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    text = '\n{"a": 1}\n   \n{"a": 2}\n'
    assert coll.import_ndjson(io.StringIO(text), mode="replace").inserted == 2
    for start in (1, 7):
        assert coll.import_ndjson(io.StringIO(""), start_line=start).lines == 0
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
