"""Records that have to be put in order (M7 design, step 10).

``shape.compile_sort()``, which gets a decoded record, is the reference. A ``Sorter``
finds the same order in the stored bytes, or it asks that code for the place of a record.
"""

from __future__ import annotations

import datetime as dt
import random
import threading
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import senorita
from senorita import CorruptionError, F, ResourceLimitExceeded, trusted
from senorita._client import _planner
from senorita._client.cursor import Cursor
from senorita._codec import decode_record, encode_record
from senorita._core import Decoder, Sorter
from senorita._keys import encode_key
from senorita._query.limits import Budget
from senorita._query.shape import compile_sort, normalize_sort
from senorita.errors import SenoritaError
from senorita.storage import btree

from ._clusters import damage_record
from ._records import PATHS, RECORDS, huge

ORDERS = st.lists(st.tuples(PATHS.map(tuple), st.sampled_from([1, -1])), min_size=1, max_size=3)
MUCH = 1 << 30


def sort(
    order: Any,
    entries: list[tuple[bytes, bytes]],
    skip: int = 0,
    most: int | None = None,
    after: tuple[tuple[bytes, ...], bytes] | None = None,
) -> tuple[list[tuple[bytes, bytes]], list[bytes]]:
    """What a ``Sorter`` makes of the entries, and those whose place Python had to say."""
    place = None if after is None else b"".join(after[0]) + after[1]
    sorter = Sorter(order, None if most is None else skip + most, MUCH, place)
    key, asked = compile_sort(order), []
    for pk, raw in entries:
        if not sorter.take(pk, raw):
            asked.append(pk)
            sorter.put(b"".join(key(decode_record(raw))), pk, raw)
    sorter.finish(skip)
    return [*sorter.rows(2), *sorter.rows(len(entries))], asked


@settings(max_examples=500)
@given(ORDERS, st.lists(RECORDS, max_size=8), st.integers(0, 3), st.none() | st.integers(0, 5))
def test_the_order_of_any_records(
    order: Any, records: list[dict[str, Any]], skip: int, most: int | None
) -> None:
    entries = [(encode_key(n), encode_record(record)) for n, record in enumerate(records)]
    key = compile_sort(order)
    places = {pk: key(decode_record(raw)) for pk, raw in entries}
    want = sorted(entries, key=lambda entry: (places[entry[0]], entry[0]))
    end = None if most is None else skip + most
    for given_in in (entries, entries[::-1]):
        found, asked = sort(order, given_in, skip, most)
        assert found == want[skip:end]
        assert all(huge(records[entries.index((pk, dict(entries)[pk]))]) for pk in asked)
    # Pages that go on after a record: it need not be there any more.
    for pk, _ in want:
        found, _ = sort(order, entries, skip, most, (places[pk], pk))
        rest = [entry for entry in want if (places[entry[0]], entry[0]) > (places[pk], pk)]
        assert found == rest[skip:end]


@settings(max_examples=300)
@given(ORDERS, RECORDS, st.data())
def test_a_damaged_record(order: Any, record: dict[str, Any], data: st.DataObject) -> None:
    """If its place is known, it is what Python makes of these bytes."""
    raw = bytearray(encode_record(record))
    for _ in range(data.draw(st.integers(0, 2))):
        raw[data.draw(st.integers(0, len(raw) - 1))] = data.draw(st.integers(0, 255))
    damaged = bytes(raw[: data.draw(st.sampled_from([len(raw), len(raw) - 1, len(raw) // 2]))])
    sorter = Sorter(order, None, MUCH)
    try:
        place = b"".join(compile_sort(order)(decode_record(damaged)))
    except SenoritaError:
        assert not sorter.take(b"key", damaged)
        return
    if sorter.take(b"key", damaged):
        # The same place, and a primary key before and one after its own.
        sorter.put(place, b"kex", b"before")
        sorter.put(place, b"kez", b"after")
        sorter.finish(0)
        assert [pk for pk, _ in sorter.rows(9)] == [b"kex", b"key", b"kez"]


def test_a_sorter_works_in_steps() -> None:
    order = normalize_sort("n")
    raws = {n: encode_record({"n": n, "text": "x" * 100}) for n in range(10)}
    sorter = Sorter(order, None, 5 * len(raws[0]))
    with pytest.raises(RuntimeError, match="not finished"):
        sorter.rows(1)
    with pytest.raises(RuntimeError, match="not finished"):
        sorter.documents(1, Decoder(set(), False))
    for n in (3, 1, 2, 5, 4):
        assert sorter.take(encode_key(n), raws[n])
        assert not sorter.full
    assert sorter.take(encode_key(0), raws[0])
    assert sorter.full
    assert sorter.take(encode_key(6), raws[6])  # and it keeps no more
    sorter.finish(0)
    assert len(sorter.rows(9)) == 6
    sorter = Sorter(order, 3, 3 * len(raws[0]))  # it keeps three at any time
    for n in (7, 9, 8, 1, 2, 5, 3, 0):
        assert sorter.take(encode_key(n), raws[n])
        assert not sorter.full
    sorter.finish(1)
    with pytest.raises(RuntimeError, match="finished already"):
        sorter.finish(0)
    with pytest.raises(RuntimeError, match="finished already"):
        sorter.take(encode_key(4), raws[4])
    with pytest.raises(RuntimeError, match="finished already"):
        sorter.put(b"", encode_key(4), raws[4])
    [record], last = sorter.documents(1, Decoder(set(), False))
    assert (record, last) == ({"n": 1, "text": "x" * 100}, (encode_key(1), raws[1]))
    assert sorter.rows(5) == [(encode_key(2), raws[2])]
    assert sorter.rows(5) == []
    assert sorter.documents(5, Decoder(set(), False)) == ([], None)


def test_large_records_come_a_few_at_a_time() -> None:
    sorter, decoder = Sorter(normalize_sort("n"), None, MUCH), Decoder(set(), False)
    raws = [encode_record({"n": n, "text": "x" * 300_000}) for n in range(9)]
    for n, raw in enumerate(raws):
        assert sorter.take(encode_key(n), raw)
    sorter.finish(0)
    # About a megabyte, or as many as are asked for.
    for most, want in ((9, [0, 1, 2, 3]), (2, [4, 5]), (9, [6, 7, 8]), (9, [])):
        found, last = sorter.documents(most, decoder)
        assert [record["n"] for record in found] == want
        assert last == ((encode_key(want[-1]), raws[want[-1]]) if want else None)


def test_records_that_the_decoder_leaves_to_python() -> None:
    """One with another spelling of a number, and a damaged one."""
    sorter, some = Sorter(normalize_sort("n"), None, MUCH), Decoder({"n"}, True)
    raws = [encode_record({"n": n, "price": Decimal("7.5")}) for n in range(9)]
    raws[3] = raws[3].replace(b"7.5", b"7_5")
    raws[6] += b"\0"
    for n, raw in enumerate(raws):
        assert some.quickly(raw) == (None if n in (3, 6) else {"n": n})
        sorter.put(encode_key(n), b"", raw)
    sorter.finish(0)
    for want in ([0, 1, 2], [3, 4, 5]):
        found, last = sorter.documents(9, some)
        assert (found, last) == ([{"n": n} for n in want], (b"", raws[want[-1]]))
    for _ in range(2):
        with pytest.raises(CorruptionError):
            sorter.documents(9, some)


def test_a_place_has_a_beginning_that_others_share() -> None:
    """Places that differ early, late, or only in their length, and short ones."""
    places = [b"", b"\x00", b"\x00\x00", b"a", b"abcdefg", b"abcdefgh", b"abcdefghi", b"b"]
    places += [b"abcdefgh\x00", b"abcdefgh\xff", b"abcdefg\xff"]
    for most in (None, 1, 5, len(places)):
        sorter = Sorter(normalize_sort("n"), most, MUCH)
        for n, place in enumerate(places):
            sorter.put(place, bytes([n]), place)
        sorter.finish(0)
        want = sorted((place + bytes([n]), n) for n, place in enumerate(places))[:most]
        assert [pk for pk, _ in sorter.rows(99)] == [bytes([n]) for _, n in want]


# --- through the library ----------------------------------------------------------------------

NOW = dt.datetime.now(dt.UTC)
SORTS: list[Any] = ["a", ("a", -1), "b.c", ("b.c", -1), "l", ("l", -1), "l.1", "m.x", ("m.x", -1)]
SORTS += [[("n", 1), ("t", -1)], [("n", -1), ("_id", -1)], [("l", 1), ("a", 1)], "gone", "t"]
FILTERS: list[Any] = [
    *(None, None, {"a": 1}, F.n >= 7, {"_id": trusted({"$gt": 40, "$lte": 900})}, {"n": 3}),
    {"l": trusted({"$elemMatch": trusted({"$gt": 2})})},  # Python decides
    {"m.x": 1},  # Python decides on a few
    {"_id": -1},
]


def records(rng: random.Random, count: int) -> list[dict[str, Any]]:
    values = [0, 1, 1, 2, 2.5, "x", "xy", None, Decimal(3), 10**30, 10**60, True, [], [3, 1]]
    return [
        {
            "_id": n,
            "a": rng.choice(values),
            "b": {"c": rng.randrange(200), "d": "text" * rng.randrange(3)},
            "l": [rng.randrange(9) for _ in range(rng.randrange(4))],
            "m": [{"x": 1}, {"x": 0}] if rng.random() < 0.05 else {"x": rng.randrange(3)},
            "n": rng.randrange(10),
            "t": NOW - dt.timedelta(days=rng.randrange(50)),
        }
        for n in range(count)
    ]


def one_by_one(cursor: Cursor) -> list[dict[str, Any]]:
    found = []
    while (record := next(cursor, None)) is not None:
        found.append(record)
    return found


WAYS: list[Callable[[Cursor], list[dict[str, Any]]]] = [
    Cursor.to_list,
    list,
    one_by_one,
    lambda cursor: [*cursor.to_list(3), *cursor],
    lambda cursor: cursor.batch_size(7).to_list(),
]


@pytest.mark.sync_only
@pytest.mark.parametrize("seed", range(6))
def test_queries_that_sort(cluster: senorita.Cluster, seed: int) -> None:
    rng = random.Random(seed)
    coll = cluster["db"]["c"]
    everything = records(rng, 1500)
    rng.shuffle(everything)
    coll.insert_many(everything)
    if seed % 2:
        coll.create_index("n")
    with cluster.transaction() as txn:
        mine = txn["db"]["c"]
        mine.delete_many({"n": 2})
        mine.update_many({"_id": trusted({"$lt": 300})}, {"$inc": {"b.c": 100}})
        mine.insert_one({"_id": 5000, "a": 1, "n": 3})
        for where in (coll, mine):
            stored = where.find(sort="_id").to_list()
            for _ in range(25):
                order, query, way = rng.choice(SORTS), rng.choice(FILTERS), rng.choice(WAYS)
                skip, limit = rng.choice([0, 0, 1, 50]), rng.choice([None, None, 1, 20, 400])
                key = compile_sort(normalize_sort(order))
                ids = {record["_id"] for record in where.find(query)}
                want = sorted((r for r in stored if r["_id"] in ids), key=key)  # it is stable
                want = want[skip : None if limit is None else skip + limit]
                cursor = where.find(query, sort=order, skip=skip, limit=limit or 0)
                assert way(cursor) == want, (order, query, skip, limit)
                assert cursor._budget.stats is not None
                assert cursor._budget.stats.returned == len(want)
                stats = where.find(query, sort=order, skip=skip, limit=limit or 0).explain()
                assert stats.returned == len(want)
                if stats.plan == "COLLSCAN" and stats.sort_in_memory and not stats.bounds:
                    assert stats.records_examined == len(stored)
                names = {"_id": True, "b.c": True}
                some = where.find(query, names, sort=order, skip=skip, limit=limit or 0)
                assert way(some) == [
                    {"_id": r["_id"]} | ({"b": {"c": r["b"]["c"]}} if "b" in r else {})
                    for r in want
                ]


@pytest.mark.parametrize("order", SORTS)
def test_page_after_page(coll: senorita.Collection, order: Any) -> None:
    coll.insert_many(records(random.Random(1), 230))
    want = coll.find(sort=order).to_list()
    for query in (None, FILTERS[-3]):
        pages, token = [], None
        while True:
            page = coll.find(query, sort=order, limit=40)
            if token is not None:
                page = page.after(token)
            found = page.to_list()
            if not found:
                break
            pages += found
            token = page.last_token
        ids = {record["_id"] for record in coll.find(query)}
        assert pages == [record for record in want if record["_id"] in ids]


def test_the_memory_of_a_sort() -> None:
    with senorita.open_cluster(sort_memory_limit="64KiB") as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": n, "n": -n, "text": "x" * 1000} for n in range(100)])
        for read in (Cursor.to_list, list, next):
            with pytest.raises(ResourceLimitExceeded, match="sort_memory_limit"):
                read(coll.find(sort="n"))
            first = coll.find(sort="n", limit=20)
            assert read(first) in ({"_id": 99, "n": -99, "text": "x" * 1000}, want_of(coll))
        # Another plan reads more, but keeps nothing.
        coll.create_index("n")
        coll.create_index("text")
        for read in (Cursor.to_list, list, one_by_one):
            for _ in range(2):  # the second time, it is known that they are too many
                cluster._plans.clear()
                found = read(coll.find({"text": "x" * 1000}, sort="n"))
                assert [record["_id"] for record in found] == list(range(100))[::-1]


def want_of(coll: senorita.Collection) -> list[dict[str, Any]]:
    return [{"_id": n, "n": -n, "text": "x" * 1000} for n in range(99, 79, -1)]


@pytest.mark.parametrize(
    "damage", [lambda raw: raw + b"\0", lambda raw: raw.replace(b"good", b"\xff\xff\xff\xff")]
)
def test_a_damaged_record_ends_a_sort(tmp_path: Path, damage: Callable[[bytes], bytes]) -> None:
    """Also if it is not one of the first, and the damage is somewhere else."""
    with senorita.open_cluster(tmp_path / "c", create=True, encryption="none") as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": n, "n": -n, "text": "good"} for n in range(100)])
        damage_record(coll, 50, damage)
        for read in (Cursor.to_list, list, next):
            for query, limit in ((None, 0), (None, 5), (F.n > -90, 0), (F.n > -90, 5)):
                with pytest.raises(CorruptionError):
                    read(coll.find(query, sort="n", limit=limit))
            with pytest.raises(ResourceLimitExceeded, match="time limit"):
                read(coll.find(sort="n", timeout=1e-9))


def test_python_sees_only_what_is_unusual(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The engine on the disk gives all other records to the sorter, as they are stored."""
    seen: list[int] = []

    def select(*args: Any, real: Any = btree._Snapshot.select, **options: Any) -> Any:
        found = real(*args, **options)
        seen.append(len(found[0]))
        return found

    monkeypatch.setattr(btree._Snapshot, "select", select)
    with senorita.open_cluster(tmp_path / "c", create=True, encryption="none") as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many(
            {"_id": n, "a": n % 5, "l": [n], "n": 10**60 if n == 7 else -n} for n in range(100)
        )
        python_decides = {"l": trusted({"$elemMatch": trusted({"$gt": 50})})}
        for query, matches, rows in (
            (None, 100, 1),
            (F.a == 2, 20, 1),
            (F.a == 3, 20, 0),
            (python_decides, 49, 100),
        ):
            for read in (Cursor.to_list, list, one_by_one):
                seen.clear()
                assert len(read(coll.find(query, sort="n"))) == matches
                assert sum(seen) == rows


def test_the_time_that_records_take_which_python_decides() -> None:
    """It looks at the clock every few records, not only from part to part."""
    with senorita.open_cluster() as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": n, "n": -n} for n in range(100)])
        order, budget, seen = normalize_sort("n"), Budget(10, MUCH), []

        def slow(doc: dict[str, Any]) -> bool:
            seen.append(doc["_id"])
            budget.deadline = 0  # it was a long look
            return True

        with coll._ctx._read() as view:
            planned = coll.find(sort="n")._plan(view, budget)
            assert planned is not None
            plan, tree, *_ = planned
            with pytest.raises(ResourceLimitExceeded, match="time limit"):
                next(_planner.execute(view, tree, plan, slow, order, 0, None, budget))
        assert len(seen) == _planner._CHECK_EVERY


def test_expired_records_are_not_sorted(coll: senorita.Collection) -> None:
    coll.database.cluster._maintenance.stop()  # or it deletes them
    coll.create_index("t", expire_after="1h")
    now = dt.datetime.now(dt.UTC)
    coll.insert_many([{"_id": n, "n": -n, "t": now - dt.timedelta(days=n % 2)} for n in range(10)])
    for query, limit, want in (
        (None, 0, [8, 6, 4, 2, 0]),
        (None, 2, [8, 6]),
        (F.n > -7, 0, [6, 4, 2, 0]),
    ):
        for read in (Cursor.to_list, list):
            found = read(coll.find(query, sort="n", limit=limit))
            assert [record["_id"] for record in found] == want
    first = coll.find_one(sort="n")
    assert first is not None
    assert first["_id"] == 8


def test_a_sorter_belongs_to_one_call_at_a_time() -> None:
    """Another thread gets an error and does not wait, for it could wait for ever."""
    order = normalize_sort("n")
    sorter = Sorter(order, None, MUCH)
    raws = [encode_record({"n": n * 7919 % 100_003}) for n in range(300_000)]
    for n, raw in enumerate(raws):
        sorter.take(encode_key(n), raw)
    errors: list[str] = []
    done = threading.Event()

    def look() -> None:
        while not done.is_set():
            try:
                _ = sorter.full
            except RuntimeError as error:
                errors.append(str(error))

    thread = threading.Thread(target=look)
    thread.start()
    try:
        sorter.finish(0)  # without the GIL
    finally:
        done.set()
        thread.join()
    assert set(errors) == {"it is in use"}
    found = [decode_record(raw)["n"] for _, raw in sorter.rows(300_000)]
    assert found == sorted(n * 7919 % 100_003 for n in range(300_000))
