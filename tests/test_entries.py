"""The entries of stored records in an index, found without decoding them (M7 design,
step 10).

``_indexes.index_keys()``, which gets a decoded record, is the reference. ``IndexKeys``
finds the same entries, or it leaves the record to that code.
"""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from senorita._client._indexes import IndexSpec, _changes, index_keys
from senorita._codec import decode_record, encode_record
from senorita._core import IndexKeys
from senorita._keys import encode_key
from senorita.errors import SenoritaError, ValidationError

from ._records import PATHS, RECORDS, huge

FIELDS = st.tuples(PATHS.map(".".join), st.sampled_from([1, -1]))


def index(*fields: tuple[str, int], unique: bool = False) -> IndexSpec:
    return IndexSpec(name="x", fields=fields, unique=unique, tree=5)


INDEXES = st.builds(
    lambda fields, unique: index(*fields, unique=unique),
    st.lists(FIELDS, min_size=1, max_size=3, unique_by=lambda field: field[0]),
    st.booleans(),
)


@settings(max_examples=500)
@given(INDEXES, st.none() | RECORDS, st.none() | RECORDS)
@example(index(("a.b", 1)), None, {"a": [[{"b": 1}], {"b": 2}, 3]})  # not in the list in it
@example(index(("a.0.b", 1)), None, {"a": [[{"b": 1}], {"0": {"b": 2}}]})
def test_what_changes_in_an_index(spec: IndexSpec, old: Any, new: Any) -> None:
    pk = encode_key("key")
    stored = [record and encode_record(record) for record in (old, new)]
    stored = [None if raw is None else raw or encode_record({}) for raw in stored]
    found = spec.entries.change(pk, *stored)
    try:
        want = _changes(spec, pk, *stored)
    except ValidationError:  # two lists: Python says so
        assert found is None
        return
    if found is None:
        assert huge([old, new])
    else:
        assert found == want


@pytest.mark.parametrize("ends", [1, [1, 2], [{"0": 1}, {"0": 2}], {"x": 1}])
def test_lists_that_a_path_goes_through_in_many_ways(ends: Any) -> None:
    """A position in a list can also be the name of a field in one of its items. Each step
    has two ways, but they lead to few places, and there are few values."""
    value: Any = ends
    for _ in range(40):
        value = [{"0": value}]
    raw = encode_record({"a": value})
    for steps in (39, 40, 41, 60, 79, 80, 81, 82):
        spec = index((".".join(["a", *["0"] * steps]), 1))
        assert spec.entries.change(b"key", None, raw) == _changes(spec, b"key", None, raw)


@settings(max_examples=300)
@given(INDEXES, st.lists(RECORDS, max_size=6))
def test_the_entries_of_many_records(spec: IndexSpec, records: list[dict[str, Any]]) -> None:
    pks = [encode_key(n) for n in range(len(records))]
    found = spec.entries.many(pks, [encode_record(record) for record in records])
    try:
        each = [index_keys(spec, record, pk) for record, pk in zip(records, pks, strict=True)]
    except ValidationError:
        assert found is None
        return
    entries = sorted((key, pk) for (keys, _, _), pk in zip(each, pks, strict=True) for key in keys)
    twice = len({key for key, _ in entries}) < len(entries)
    if found is None:
        assert huge(records) or twice
        return
    assert not twice, "a unique index has room for one of them"
    keys, holders, multikey, texts = found
    assert list(zip(keys, holders, strict=True)) == entries
    assert multikey == any(several for _, several, _ in each)
    assert texts == set[str]().union(*(names for *_, names in each))


@pytest.mark.parametrize("unique", [False, True])
def test_the_entries_of_a_thousand_records(unique: bool) -> None:
    spec = index(("n", -1), ("tags", 1), unique=unique)
    records = [{"n": n * 7919 % 1000, "tags": [str(n), None]} for n in range(1000)]
    pks = [encode_key(n) for n in range(1000)]
    found = spec.entries.many(pks, [encode_record(record) for record in records])
    want = [
        (key, pk)
        for record, pk in zip(records, pks, strict=True)
        for key in index_keys(spec, record, pk)[0]
    ]
    assert found is not None and len(want) == 2000
    assert list(zip(*found[:2], strict=True)) == sorted(want)
    assert found[2:] == (True, set())
    records[-1]["tags"] = records[0]["tags"]
    records[-1]["n"] = records[0]["n"]
    again = spec.entries.many(pks, [encode_record(record) for record in records])
    assert (again is None) == unique


@settings(max_examples=500)
@given(INDEXES, RECORDS, st.data())
def test_a_damaged_record(spec: IndexSpec, record: dict[str, Any], data: st.DataObject) -> None:
    raw = bytearray(encode_record(record))
    for _ in range(data.draw(st.integers(0, 2))):
        raw[data.draw(st.integers(0, len(raw) - 1))] = data.draw(st.integers(0, 255))
    damaged = bytes(raw[: data.draw(st.sampled_from([len(raw), len(raw) - 1, len(raw) // 2]))])
    changes = spec.entries.change(b"key", None, damaged)
    entries = spec.entries.many([b"key"], [damaged])
    try:
        want = _changes(spec, b"key", None, damaged)
    except SenoritaError:
        assert changes is None and entries is None
        return
    assert changes in (None, want)
    assert (entries is None) == (changes is None)
    if entries is not None:
        assert entries == (want[1], [b"key"] * len(want[1]), *want[2:])


def test_what_an_index_does_not_take() -> None:
    entries = IndexKeys([("a", 1)], False)
    with pytest.raises(ValueError, match="each record needs one key"):
        entries.many([b"a", b"b"], [encode_record({})])
    with pytest.raises(TypeError):
        entries.many(["a"], [encode_record({})])  # type: ignore[list-item]
    with pytest.raises(TypeError):
        entries.change(b"a", None, "record")  # type: ignore[arg-type]
    assert entries.many([], []) == ([], [], False, frozenset())
    assert entries.change(b"a", None, None) == ([], [], False, frozenset())
    assert entries.change(b"a", None, b"no record") is None
    decode_record(encode_record({}))
