"""The storage engine interface (version 2), on both engines.

One suite for ``memory`` and ``btree``, so the memory engine stays the
semantic reference: snapshots, commit timestamps, first-committer-wins
conflicts and vacuum behave identically on both.
"""

from __future__ import annotations

import gc
import itertools
import random
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from operator import itemgetter
from pathlib import Path
from typing import Any

import pytest

from senorita import Config, Encryption, trusted
from senorita._codec import encode_record
from senorita._core import Decoder, Matcher
from senorita._query import compile_query
from senorita.errors import (
    InvalidOperation,
    ResourceLimitExceeded,
    SenoritaError,
    ValidationError,
    WriteConflict,
)
from senorita.storage import (
    CHUNK_BYTES,
    MemoryEngine,
    NotAtOnce,
    Snapshot,
    StorageEngine,
    WriteBatch,
    btree,
    memory,
)
from senorita.storage._pmap import SortedMap
from senorita.storage.base import AT_ONCE_BYTES, AT_ONCE_ENTRIES
from senorita.storage.btree import BTreeEngine

from ._clusters import unhurried
from .conftest import DISK_CONFIG

Op = tuple[str, int, bytes, bytes]
"""(kind, tree, key, value): kind is "put", "del", "drop" or "check"."""


def put(tree: int, key: bytes, value: bytes) -> Op:
    return ("put", tree, key, value)


def delete(tree: int, key: bytes) -> Op:
    return ("del", tree, key, b"")


def drop(tree: int) -> Op:
    return ("drop", tree, b"", b"")


def check(tree: int, key: bytes) -> Op:
    return ("check", tree, key, b"")


def batch(*ops: Op, together: bool = False) -> WriteBatch:
    """With ``together``, puts that follow each other are added as one operation, and so
    are checks."""
    b = WriteBatch()
    for (kind, tree), some in itertools.groupby(ops, key=itemgetter(0, 1)):
        entries = [(key, value) for *_, key, value in some]
        if kind == "put" and together:
            b.put_many(tree, *map(list, zip(*entries, strict=True)))
            continue
        if kind == "check" and together:
            b.check_many(tree, [key for key, _ in entries])
            continue
        for key, value in entries:
            if kind == "put":
                b.put(tree, key, value)
            elif kind == "del":
                b.delete(tree, key)
            elif kind == "drop":
                b.drop_tree(tree)
            else:
                b.check(tree, key)
    return b


@pytest.fixture(params=["memory", "btree", "encrypted"])
def engine(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[StorageEngine]:
    e: StorageEngine
    if request.param == "memory":
        e = MemoryEngine()
    else:
        key = Encryption("env") if request.param == "encrypted" else None
        path = tmp_path / "engine"
        e = BTreeEngine(path, create=True, config=DISK_CONFIG, encryption=key)
    yield e
    e.close()


def contents(snap: Snapshot, tree: int) -> list[tuple[bytes, bytes]]:
    return list(snap.scan(tree))


def latest(engine: StorageEngine, tree: int) -> list[tuple[bytes, bytes]]:
    with engine.snapshot() as snap:
        return contents(snap, tree)


def test_implements_the_protocol(engine: StorageEngine) -> None:
    assert isinstance(engine, StorageEngine)
    with engine.snapshot() as snap:
        assert isinstance(snap, Snapshot)


def test_put_get_delete(engine: StorageEngine) -> None:
    engine.commit(batch(put(1, b"a", b"1"), put(1, b"b", b"2")), None)
    with engine.snapshot() as snap:
        assert snap.get(1, b"a") == b"1"
        assert snap.get(2, b"a") is None
        assert snap.count(1) == 2
    engine.commit(batch(delete(1, b"a")), None)
    with engine.snapshot() as snap:
        assert snap.get(1, b"a") is None
        assert snap.count(1) == 1


def test_scan_is_ordered_bounded_and_limited(engine: StorageEngine) -> None:
    engine.commit(batch(*(put(1, bytes([k]), b"v") for k in [5, 1, 3, 2, 4])), None)
    with engine.snapshot() as snap:

        def keys(*bounds: bytes | None, **options: Any) -> list[bytes]:
            return [k for k, _ in snap.scan(1, *bounds, **options)]

        assert keys() == [bytes([i]) for i in range(1, 6)]
        assert keys(b"\x02", b"\x04") == [b"\x02", b"\x03"]
        assert keys(reverse=True) == [bytes([i]) for i in range(5, 0, -1)]
        assert keys(b"\x02", None, reverse=True, limit=2) == [b"\x05", b"\x04"]
        assert keys(limit=2) == [b"\x01", b"\x02"]
        assert keys(limit=0) == []
        assert list(snap.scan(99)) == []


Entries = list[tuple[bytes, bytes]]


def selected(
    snap: Snapshot,
    tree: int,
    lo: bytes | None = None,
    hi: bytes | None = None,
    *,
    limit: int,
    reverse: bool = False,
    docs: bool = True,
    **more: Any,
) -> tuple[Entries, list[int] | None, int, int]:
    """All parts of ``Snapshot.select`` put together, with the picks counted from
    the beginning of the first one."""
    rows: Entries = []
    picks: list[int] | None = None if more.get("matcher") is None else []
    sure = examined = 0
    while True:
        part, some, counted, looked, resume = snap.select(
            tree, lo, hi, limit=limit, reverse=reverse, docs=docs, **more
        )
        assert len(part) + counted <= limit
        assert (some is None) == (picks is None)
        rows += part
        if some is not None and picks is not None:
            assert len(some) == len(part)
            picks += [p + examined if p >= 0 else p - examined for p in some]
        sure += counted
        examined += looked
        if resume is None:
            return rows, picks, sure, examined
        lo, hi = (lo, resume) if reverse else (resume, hi)


def test_select_finds_what_the_matcher_finds(engine: StorageEngine) -> None:
    """Records, directly and through an index: in parts of any size, whatever the
    bounds, the direction and what is asked for."""
    rng = random.Random(8)
    records: list[tuple[bytes, bytes]] = []
    for n in range(700):
        # The matcher does not look into arrays: Python has to.
        found: Any = rng.choice([{"x": 1}, {"x": 2}, {"x": 2}, {"x": 2}, [{"x": 1}], None])
        pad = "p" * rng.choice([0, 10, 10, 100, 9_000 if n % 50 == 0 else 50])
        records.append((b"%05d" % n, encode_record({"_id": n, "v": found, "pad": pad})))
    order = rng.sample(range(700), 700)
    index = [(b"i%05d" % at, records[n][0]) for at, n in enumerate(order)]
    engine.commit(batch(*(put(1, k, v) for k, v in records), *(put(2, k, v) for k, v in index)), 0)
    program = compile_query({"v.x": 1}, Config())[1]
    matcher = Matcher(program)
    by_key = dict(records)
    with engine.snapshot() as snap:
        # What was written later belongs to later snapshots.
        engine.commit(batch(delete(1, b"00007"), put(1, b"00008", b"not a record")), None)
        for tree, entries in ((1, records), (2, [(pk, by_key[pk]) for _, pk in index])):
            keys = [key for key, _ in (records if tree == 1 else index)]
            verdicts = [matcher.matches(raw) for _, raw in entries]
            assert {True, False, None} == set(verdicts)
            for limit, looks in ((1, 1), (5, 1024), (64, 256), (64, 2**18), (5_000, 2**18)):
                a, b = sorted(rng.sample(range(700), 2)) if limit > 1 else (0, 90)
                for reverse in (False, True):
                    for lo, hi in ((keys[a], keys[b]), (None, keys[b]), (keys[a], None)):
                        at = list(range(0 if lo is None else a, 700 if hi is None else b))
                        if limit == 1 and len(at) > 100:
                            continue
                        if reverse:
                            at.reverse()
                        where: Any = {"limit": limit, "looks": looks, "reverse": reverse}
                        if tree == 2:
                            where["records"] = 1
                        want = [
                            (n if verdicts[i] else ~n, entries[i])
                            for n, i in enumerate(at)
                            if verdicts[i] is not False
                        ]
                        assert selected(snap, tree, lo, hi, matcher=matcher, **where) == (
                            [row for _, row in want],
                            [pick for pick, _ in want],
                            0,
                            len(at),
                        )
                        unsure = [(pick, row) for pick, row in want if pick < 0]
                        found = selected(snap, tree, lo, hi, matcher=matcher, docs=False, **where)
                        assert found == (
                            [row for _, row in unsure],
                            [pick for pick, _ in unsure],
                            len(want) - len(unsure),
                            len(at),
                        )
                        # Without a matcher, Python has to look at them all.
                        assert selected(snap, tree, lo, hi, **where) == (
                            [entries[i] for i in at],
                            None,
                            0,
                            len(at),
                        )
        # A tree that is not there, and an index of records that are not.
        assert selected(snap, 9, limit=5, looks=9) == ([], None, 0, 0)
        assert selected(snap, 2, limit=5, looks=9, records=9)[:3] == ([], None, 0)


def test_select_stops_at_the_last_one_it_needs(engine: StorageEngine) -> None:
    records = [(b"%05d" % n, encode_record({"n": n})) for n in range(5_000)]
    engine.commit(batch(*(put(1, k, v) for k, v in records)), 0)
    matcher = Matcher(compile_query({"n": trusted({"$in": [40, 41, 2_000]})}, Config())[1])
    with engine.snapshot() as snap:
        rows, picks, _, examined, resume = snap.select(1, limit=1, looks=1024, matcher=matcher)
        assert (rows, picks, examined) == ([records[40]], [40], 41)
        rows, picks, _, examined, resume = snap.select(
            1, resume, limit=1, looks=1024, matcher=matcher
        )
        assert (rows, picks, examined) == ([records[41]], [0], 1)
        # It gives up after a number of others, or a little later.
        rows, picks, _, examined, resume = snap.select(
            1, resume, limit=1, looks=640, matcher=matcher
        )
        assert (rows, picks) == ([], [])
        assert 0 < examined <= 640 + 64
        assert resume == records[42 + examined][0] or resume == records[41 + examined][0] + b"\0"


#: Makes of a record what is in it.
WHOLE = Decoder(frozenset(), False, "dict")


@pytest.mark.parametrize("decoder", [WHOLE, Decoder(frozenset({"_id", "v"}), True, "record")])
def test_documents_are_what_select_finds(engine: StorageEngine, decoder: Decoder) -> None:
    """In parts of any size, but not where Python has to look at a record itself."""
    rng = random.Random(9)
    records: list[tuple[bytes, bytes]] = []
    for n in range(700):
        found: Any = rng.choice([{"x": 1}, {"x": 2}, {"x": 2}, None])
        if n % 100 == 50:
            found = [{"x": 1}]  # the matcher does not look into arrays
        pad: Any = "p" * rng.choice([0, 10, 100, 9_000 if n % 50 == 0 else 50])
        if n % 100 == 30:
            pad = 10**40  # Python decodes it, and the others stay in one list with it
        raw = encode_record({"_id": n, "v": found, "pad": pad})
        records.append((b"%05d" % n, raw[:-1] if n % 200 == 120 else raw))
    order = rng.sample(range(700), 700)
    index = [(b"i%05d" % at, records[n][0]) for at, n in enumerate(order)]
    engine.commit(batch(*(put(1, k, v) for k, v in records), *(put(2, k, v) for k, v in index)), 0)
    by_key = dict(records)
    matcher = Matcher(compile_query({"v.x": 1}, Config())[1])
    refused = given = 0
    with engine.snapshot() as snap:
        engine.commit(batch(delete(1, b"00007"), put(1, b"00008", b"not a record")), None)
        for (tree, through), (limit, looks), (a, b, reverse), sieve in itertools.product(
            ((1, records), (2, index)),
            ((1, 1), (5, 1024), (64, 256), (5_000, 2**18)),
            ((0, 700, False), (30, 500, False), (90, 690, True)),
            (None, matcher),
        ):
            where: Any = {"reverse": reverse, "limit": limit, "looks": looks, "matcher": sieve}
            if tree == 2:
                where["records"] = 1
            pks = [entry[tree - 1] for entry in through[a:b]]
            span = [(pk, by_key[pk]) for pk in (reversed(pks) if reverse else pks)]
            lo: bytes | None = through[a][0]
            hi = None if b == 700 else through[b][0]
            seen = 0
            while True:
                part = snap.documents(tree, lo, hi, decoder=decoder, **where)
                if part is None:
                    refused += 1
                    near = span[seen : seen + looks + 64]
                    assert any(for_python(raw, sieve) for _, raw in near)
                    _, _, _, examined, resume = snap.select(tree, lo, hi, **where)
                else:
                    docs, last, examined, resume = part
                    rows = span[seen : seen + examined]
                    rows = [row for row in rows if sieve is None or sieve.matches(row[1])]
                    given += len(rows)
                    assert docs == [decoder.decode(raw) for _, raw in rows]
                    assert {type(doc) for doc in docs} <= {type(decoder.decode(records[0][1]))}
                    assert last == (rows[-1] if rows else None)
                    assert len(docs) <= limit
                seen += examined
                if resume is None:
                    break
                assert examined
                lo, hi = (lo, resume) if reverse else (resume, hi)
            assert seen == len(span)
        assert snap.documents(9, limit=5, looks=9, decoder=decoder) == ([], None, 0, None)
        assert snap.documents(1, limit=1, looks=9, decoder=decoder) == (
            [decoder.decode(records[0][1])],
            records[0],
            1,
            snap.select(1, limit=1, looks=9)[4],
        )
    assert refused > 50
    assert given > 5_000


def for_python(raw: bytes, sieve: Matcher | None) -> bool:
    """Whether ``documents`` leaves this record to Python."""
    verdict = True if sieve is None else sieve.matches(raw)
    if verdict:
        try:
            WHOLE.decode(raw)
        except SenoritaError:
            return True
    return verdict is None


def test_big_records_come_in_small_parts(engine: StorageEngine) -> None:
    big = encode_record({"n": 1, "blob": b"x" * 2**20})
    for n in range(10):
        engine.commit(batch(put(1, b"%02d" % n, big), put(2, b"i%02d" % n, b"%02d" % n)), None)
    if engine.name == "memory":
        pytest.skip("it copies nothing, so it has no limit")
    with engine.snapshot() as snap:
        for tree, more in ((1, {}), (2, {"records": 1})):
            rows, _, _, _, resume = snap.select(tree, limit=100, looks=100, **more)  # type: ignore[arg-type]
            assert 1 <= len(rows) <= CHUNK_BYTES // 2**20
            assert resume is not None
            part = snap.documents(tree, limit=100, looks=100, decoder=WHOLE, **more)
            assert part is not None
            assert part[0] == [{"n": 1, "blob": b"x" * 2**20}]
            assert part[3] is not None
        rows, resume = snap.chunk(1, limit=100)
        assert 1 <= len(rows) <= CHUNK_BYTES // 2**20
        assert resume is not None
        values = snap.get_many(1, [b"%02d" % n for n in range(10)])
        assert 1 <= len(values) <= CHUNK_BYTES // 2**20


def test_snapshots_see_one_moment(engine: StorageEngine) -> None:
    engine.commit(batch(put(1, b"a", b"old"), put(1, b"b", b"x")), None)
    snap = engine.snapshot()
    scan = snap.scan(1)
    engine.commit(batch(put(1, b"a", b"new"), delete(1, b"b"), put(1, b"c", b"y")), None)
    assert snap.get(1, b"a") == b"old"
    assert list(scan) == [(b"a", b"old"), (b"b", b"x")]
    assert snap.count(1) == 2
    assert latest(engine, 1) == [(b"a", b"new"), (b"c", b"y")]
    snap.release()


def test_dropped_trees_stay_visible_to_older_snapshots(engine: StorageEngine) -> None:
    engine.commit(batch(put(1, b"a", b"1")), None)
    with engine.snapshot() as snap:
        engine.commit(batch(drop(1)), None)
        assert latest(engine, 1) == []
        assert snap.get(1, b"a") == b"1"
        # Writing after a drop starts a new, separate tree.
        engine.commit(batch(put(1, b"fresh", b"2")), None)
        assert latest(engine, 1) == [(b"fresh", b"2")]
        assert contents(snap, 1) == [(b"a", b"1")]


def test_commit_timestamps(engine: StorageEngine) -> None:
    with engine.snapshot() as snap:
        assert snap.ts == 0
    assert engine.commit(batch(put(1, b"a", b"1")), None) == 1
    assert engine.commit(batch(put(1, b"b", b"1")), None) == 2
    with engine.snapshot() as snap:
        assert snap.ts == 2
    # An empty batch commits nothing; a batch of no-op writes still commits.
    assert engine.commit(WriteBatch(), None) == 2
    assert engine.commit(batch(delete(9, b"missing")), None) == 3


def test_first_committer_wins(engine: StorageEngine) -> None:
    engine.commit(batch(put(1, b"a", b"0"), put(1, b"b", b"0"), put(2, b"x", b"0")), None)
    with engine.snapshot() as snap:
        engine.commit(batch(put(1, b"a", b"first")), snap.ts)
        # Another batch from the same snapshot writing "a" loses, and changes nothing.
        with pytest.raises(WriteConflict, match="retry") as conflict:
            engine.commit(batch(put(1, b"c", b"x"), put(1, b"a", b"second")), snap.ts)
        assert conflict.value.retryable
        with pytest.raises(WriteConflict):
            engine.commit(batch(delete(1, b"a")), snap.ts)
        engine.commit(batch(put(1, b"b", b"fine")), snap.ts)  # disjoint keys
    assert latest(engine, 1) == [(b"a", b"first"), (b"b", b"fine")]

    # Writing into a tree dropped since the snapshot conflicts...
    with engine.snapshot() as snap:
        engine.commit(batch(drop(2)), snap.ts)
        with pytest.raises(WriteConflict):
            engine.commit(batch(put(2, b"y", b"1")), snap.ts)
    # ...but dropping a tree written to since the snapshot does not: the drop
    # removes that write too, as if it had run second.
    with engine.snapshot() as snap:
        engine.commit(batch(put(1, b"d", b"1")), snap.ts)
        engine.commit(batch(drop(1)), snap.ts)
        assert latest(engine, 1) == []
        # Two batches creating the same tree conflict.
        engine.commit(batch(put(8, b"k", b"1")), snap.ts)
        with pytest.raises(WriteConflict):
            engine.commit(batch(put(8, b"j", b"1")), snap.ts)
    # Deleting a missing key or dropping a missing tree writes nothing, so a
    # later write of it from the same snapshot does not conflict.
    with engine.snapshot() as snap:
        engine.commit(batch(delete(8, b"never"), drop(9)), snap.ts)
        engine.commit(batch(put(8, b"never", b"now"), put(9, b"k", b"v")), snap.ts)


def test_checks_conflict_like_writes_but_write_nothing(engine: StorageEngine) -> None:
    engine.commit(batch(put(0, b"meta", b"v1"), put(1, b"a", b"1")), None)
    # A batch whose writes depend on "meta" fails once "meta" changed.
    with engine.snapshot() as snap:
        engine.commit(batch(put(0, b"meta", b"v2")), snap.ts)
        with pytest.raises(WriteConflict):
            engine.commit(batch(check(0, b"meta"), put(1, b"a", b"2")), snap.ts)
    assert latest(engine, 1) == [(b"a", b"1")]
    # Checks never conflict with each other, and write nothing.
    with engine.snapshot() as snap:
        engine.commit(batch(check(0, b"meta"), put(1, b"b", b"1")), snap.ts)
        engine.commit(batch(check(0, b"meta"), put(1, b"c", b"1")), snap.ts)
        engine.commit(batch(put(0, b"meta", b"v3")), snap.ts)
        # A batch of checks alone commits nothing.
        last = engine.commit(WriteBatch(), None)
        assert engine.commit(batch(check(0, b"meta")), snap.ts) == last
    assert latest(engine, 0) == [(b"meta", b"v3")]


def test_read_timestamps_from_the_future_are_refused(engine: StorageEngine) -> None:
    engine.commit(batch(put(1, b"a", b"1")), None)
    with pytest.raises(ValidationError, match="future"):
        engine.commit(batch(put(1, b"a", b"2")), 5)


def test_released_snapshots_cannot_be_read(engine: StorageEngine) -> None:
    some_keys(engine)
    released = engine.snapshot()
    released.release()
    released.release()  # idempotent
    with engine.snapshot() as left:  # leaving the block releases it
        assert left.get(1, b"007") == encode_record({"n": 7})
    for snapshot in (released, left):
        for read in READS.values():
            with pytest.raises(InvalidOperation, match="released"):
                read(snapshot)


def test_vacuum_keeps_registered_snapshots_and_forgets_released_ones(
    engine: StorageEngine,
) -> None:
    engine.commit(batch(put(1, b"a", b"1"), put(1, b"b", b"1")), None)
    kept = engine.snapshot()
    gone = engine.snapshot()
    engine.commit(batch(put(1, b"a", b"2"), delete(1, b"b")), None)
    gone.release()
    engine.vacuum()
    # A registered snapshot reads, and is checked for conflicts, as before.
    assert contents(kept, 1) == [(b"a", b"1"), (b"b", b"1")]
    with pytest.raises(WriteConflict):
        engine.commit(batch(put(1, b"b", b"3")), kept.ts)
    kept.release()
    engine.vacuum()
    # Batches from released snapshots can no longer be checked: refused.
    with pytest.raises(InvalidOperation, match="too old"):
        engine.commit(batch(put(1, b"c", b"1")), kept.ts)
    assert latest(engine, 1) == [(b"a", b"2")]


def test_garbage_collected_snapshots_are_released(engine: StorageEngine) -> None:
    engine.commit(batch(put(1, b"a", b"1")), None)
    snap = engine.snapshot()
    ts = snap.ts
    engine.commit(batch(put(1, b"a", b"2")), None)
    del snap
    gc.collect()
    engine.vacuum()
    with pytest.raises(InvalidOperation, match="too old"):
        engine.commit(batch(put(1, b"a", b"3")), ts)


# --- snapshots for the thread of an event loop --------------------------------------------


@pytest.fixture
def no_hurry(monkeypatch: pytest.MonkeyPatch) -> None:
    """On a busy machine, any read can take long."""
    for module in (btree, memory):
        monkeypatch.setattr(module, "AT_ONCE", 3600)


@pytest.fixture
def thread() -> Iterator[ThreadPoolExecutor]:
    with ThreadPoolExecutor(1) as pool:
        yield pool


Read = Callable[[Snapshot], object]


def compare(
    what: object,
    read: Read,
    one: Snapshot,
    other: Snapshot,
    thread: ThreadPoolExecutor | None = None,
) -> None:
    """Both give the same, ``one`` perhaps to a ``thread``."""

    def check() -> None:
        try:
            found = read(one) if thread is None else thread.submit(read, one).result()
        except NotAtOnce as error:
            raise AssertionError(f"{what}: it took too long") from error
        assert found == read(other), what

    unhurried(check)


#: Small reads of tree 1, which has the keys 000 to 099.
READS: dict[str, Read] = {
    "get": lambda s: s.get(1, b"007"),
    "get nothing": lambda s: s.get(1, b"x"),
    "get_many": lambda s: s.get_many(1, [b"001", b"x", b"002"]),
    "scan": lambda s: list(s.scan(1, b"003", limit=4)),
    "chunk": lambda s: s.chunk(1, b"003", b"020", limit=5),
    "chunk, reversed": lambda s: s.chunk(1, reverse=True, limit=5),
    "select": lambda s: s.select(1, limit=3, looks=5),
    "documents": lambda s: s.documents(1, limit=3, looks=5, decoder=WHOLE),
    "count": lambda s: s.count(1),
    "count some": lambda s: s.count(1, lo=b"003", hi=b"009"),
    "count at most": lambda s: s.count(1, lo=b"003", most=9),
    "count nothing": lambda s: s.count(9),
}


def some_keys(engine: StorageEngine) -> None:
    records = (put(1, b"%03d" % n, encode_record({"n": n})) for n in range(100))
    engine.commit(batch(*records), None)


def test_a_snapshot_for_an_event_loop_reads_the_same(engine: StorageEngine, no_hurry: None) -> None:
    some_keys(engine)
    with engine.snapshot() as usual, engine.snapshot(at_once=True) as quick:
        assert quick.ts == usual.ts
        for name, read in READS.items():
            compare(name, read, quick, usual)
        engine.commit(batch(put(1, b"007", b"new")), None)
        assert quick.get(1, b"007") == encode_record({"n": 7})
    with pytest.raises(InvalidOperation, match="released"):
        quick.get(1, b"007")
    engine.close()
    with pytest.raises(InvalidOperation, match="closed"):
        engine.snapshot(at_once=True)


def test_it_stops_when_its_time_is_up(
    engine: StorageEngine, monkeypatch: pytest.MonkeyPatch, thread: ThreadPoolExecutor
) -> None:
    some_keys(engine)
    for module in (btree, memory):
        monkeypatch.setattr(module, "AT_ONCE", -1)
    with engine.snapshot() as usual, engine.snapshot(at_once=True) as quick:
        for name, read in READS.items():
            with pytest.raises(NotAtOnce):
                read(quick)
            # Another thread may take as long as it likes.
            compare(name, read, quick, usual, thread)


def test_what_it_reads_is_small(
    engine: StorageEngine, no_hurry: None, thread: ThreadPoolExecutor
) -> None:
    large = b"x" * AT_ONCE_BYTES
    engine.commit(batch(put(1, b"a", large), put(1, b"b", large[1:]), put(1, b"c", b"x")), None)
    keys = [b"%04d" % n for n in range(2 * AT_ONCE_ENTRIES)]
    engine.commit(batch(*(put(2, key, b"") for key in keys)), None)
    engine.commit(batch(*(put(3, key, encode_record({})) for key in keys)), None)
    with engine.snapshot() as usual, engine.snapshot(at_once=True) as quick:
        few: list[Read] = [
            lambda s: s.get(1, b"b"),
            lambda s: s.get_many(1, [b"b"]),
            lambda s: s.get_many(2, keys[:200]),
            lambda s: s.chunk(1, b"c", limit=2),
            lambda s: s.select(2, limit=200, looks=200),
            lambda s: s.documents(3, limit=200, looks=200, decoder=WHOLE),
            lambda s: s.count(2, hi=keys[1000]),
            lambda s: s.count(2, lo=b"0", most=5),
            lambda s: s.count(2, lo=b"0", most=1000),
        ]
        for n, read in enumerate(few):
            compare(n, read, quick, usual)
        much: list[Read] = [
            lambda s: s.get(1, b"a"),
            lambda s: s.get_many(1, [b"a"]),
            lambda s: s.get_many(1, [b"b", b"c"]),
            lambda s: s.get_many(2, keys),
            lambda s: s.chunk(1, limit=1),
            lambda s: s.chunk(1, b"b", limit=2),
            lambda s: s.select(1, limit=1, looks=1),
            lambda s: s.documents(1, limit=1, looks=1, decoder=WHOLE),
            lambda s: s.count(2, lo=b"0"),
            lambda s: s.count(2, hi=b"9"),
            lambda s: s.count(2, lo=b"0", most=1500),
        ]
        for n, read in enumerate(much):
            with pytest.raises(NotAtOnce):
                print(n, read(quick))
            compare(n, read, quick, usual, thread)


def test_the_memory_engine_has_no_large_reads_for_it(
    no_hurry: None, thread: ThreadPoolExecutor
) -> None:
    engine = MemoryEngine()
    keys = [b"%04d" % n for n in range(AT_ONCE_ENTRIES + 1)]
    engine.commit(batch(*(put(1, key, b"") for key in keys)), None)
    with engine.snapshot(at_once=True) as snap:
        assert snap.count(1) == len(keys)  # the number is at hand
        assert snap.count(1, lo=keys[1]) == AT_ONCE_ENTRIES
        assert snap.count(1, lo=keys[0], most=AT_ONCE_ENTRIES) == AT_ONCE_ENTRIES
        for most in (None, AT_ONCE_ENTRIES + 1):
            with pytest.raises(NotAtOnce):
                snap.count(1, lo=keys[0], most=most)
        assert len(snap.get_many(1, keys[1:])) == AT_ONCE_ENTRIES
        with pytest.raises(NotAtOnce):
            snap.get_many(1, keys)
        rows, resume = snap.chunk(1, limit=2 * AT_ONCE_ENTRIES)
        assert [key for key, _ in rows] == keys[:-1]
        assert resume is not None
        assert snap.chunk(1, resume, limit=2 * AT_ONCE_ENTRIES) == ([(keys[-1], b"")], None)
        rows, resume = thread.submit(snap.chunk, 1, limit=2 * AT_ONCE_ENTRIES).result()
        assert (len(rows), resume) == (len(keys), None)


def test_it_does_not_wait_for_a_commit(no_hurry: None) -> None:
    engine = MemoryEngine()
    with engine._lock, pytest.raises(NotAtOnce):
        engine.snapshot(at_once=True)
    with engine.snapshot(at_once=True) as snap:
        assert snap.count(1) == 0


@pytest.mark.parametrize("encrypted", [False, True])
def test_it_does_not_wait_for_the_disk(
    tmp_path: Path, no_hurry: None, thread: ThreadPoolExecutor, encrypted: bool
) -> None:
    def opened(create: bool) -> BTreeEngine:
        key = Encryption("env") if encrypted else None
        return BTreeEngine(tmp_path / "e", create=create, config=DISK_CONFIG, encryption=key)

    keys = [b"%04d" % n for n in range(2000)]
    engine = opened(create=True)
    record = encode_record({"x": "x" * 100})
    engine.commit(batch(*(put(1, key, record) for key in keys)), None)
    engine.close()
    engine = opened(create=False)
    reads: list[Read] = [
        lambda s: s.get(1, keys[300]),
        lambda s: s.get_many(1, [keys[700]]),
        lambda s: s.chunk(1, keys[1100], limit=1),
        lambda s: s.select(1, keys[1500], limit=1, looks=1),
        lambda s: s.documents(1, keys[1700], limit=1, looks=1, decoder=WHOLE),
        lambda s: s.count(1, lo=keys[1900], hi=keys[1901]),
    ]
    with engine.snapshot() as usual, engine.snapshot(at_once=True) as quick:
        for n, read in enumerate(reads):
            with pytest.raises(NotAtOnce):
                print(n, read(quick))
            thread.submit(read, quick).result()
            compare(n, read, quick, usual)  # it is in the cache now
    engine.close()


def test_many_puts_are_what_they_are_one_by_one(engine: StorageEngine) -> None:
    ops = [put(1, b"a", b"1"), put(1, b"b", b"22"), put(1, b"a", b"3"), delete(1, b"b")]
    ops += [put(2, b"x", b"4"), put(1, b"c", b"5"), check(1, b"q"), check(1, b"r")]
    one_by_one, together = batch(*ops), batch(*ops, together=True)
    assert (len(one_by_one.ops), len(together.ops)) == (8, 5)
    assert list(together) == list(one_by_one)
    assert len(together) == len(one_by_one) == 8
    assert together.size == one_by_one.size == 12
    before = engine.commit(batch(put(1, b"z", b"")), None)
    engine.commit(together, before)
    assert latest(engine, 1) == [(b"a", b"3"), (b"c", b"5"), (b"z", b"")]
    assert latest(engine, 2) == [(b"x", b"4")]
    late = batch(put(1, b"d", b""), put(1, b"c", b""), together=True)
    with pytest.raises(WriteConflict):
        engine.commit(late, before)
    checks = batch(check(1, b"q"), check(1, b"c"), together=True)
    assert not checks.writes
    checks.put(1, b"d", b"")
    with pytest.raises(WriteConflict):
        engine.commit(checks, before)
    engine.commit(checks, engine.snapshot().ts)
    assert latest(engine, 1)[-2:] == [(b"d", b""), (b"z", b"")]
    small = WriteBatch(max_bytes=6)
    small.put_many(1, [], [])
    assert not small.writes, "there is nothing to commit"
    small.put_many(1, [b"a", b"b"], [b"12", b"34"])
    with pytest.raises(ResourceLimitExceeded):
        small.put_many(1, [b"a"], [b""])
    with pytest.raises(ValueError, match="one value"):
        small.put_many(1, [b"a", b"b"], [b"1"])


def test_an_invalid_batch_applies_nothing(engine: StorageEngine) -> None:
    bad = WriteBatch()
    bad.put(1, b"a", b"1")
    bad.put(1, "not-bytes", b"2")  # type: ignore[arg-type]
    worse = WriteBatch()
    worse.put_many(1, [b"a", b"b"], [b"1", "not-bytes"])  # type: ignore[list-item]
    worst = WriteBatch()
    worst.put(1, b"a", b"1")
    worst.check_many(1, ["not-bytes"])  # type: ignore[list-item]
    for refused in (bad, worse, worst):
        with pytest.raises(TypeError):
            engine.commit(refused, None)
    assert latest(engine, 1) == []


def test_closed_engine(engine: StorageEngine) -> None:
    snap = engine.snapshot()
    engine.close()
    engine.close()  # idempotent
    assert engine.closed
    with pytest.raises(InvalidOperation):
        engine.snapshot()
    with pytest.raises(InvalidOperation):
        engine.commit(batch(put(1, b"a", b"1")), None)
    with pytest.raises(InvalidOperation):
        snap.get(1, b"a")
    snap.release()  # still allowed


def test_memory_engine_leaves_nothing_of_a_commit_cut_short(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = MemoryEngine()
    engine.commit(batch(put(1, b"a", b"old"), put(1, b"b", b"old"), put(2, b"x", b"old")), None)
    before = engine.snapshot()
    real = SortedMap.set

    def ctrl_c(tree: SortedMap[bytes], key: bytes, value: bytes, owner: object) -> Any:
        if key == b"b":
            raise KeyboardInterrupt
        return real(tree, key, value, owner)

    monkeypatch.setattr(SortedMap, "set", ctrl_c)
    with pytest.raises(KeyboardInterrupt):
        engine.commit(
            batch(
                put(1, b"a", b"new"),
                *(put(3, b"c", b"new"), put(3, b"d", b"new"), delete(3, b"d")),
                drop(2),
                put(1, b"b", b"new"),
            ),
            None,
        )
    monkeypatch.undo()
    for snapshot in (before, engine.snapshot()):
        assert contents(snapshot, 1) == [(b"a", b"old"), (b"b", b"old")]
        assert contents(snapshot, 2) == [(b"x", b"old")]
        assert contents(snapshot, 3) == []
        snapshot.release()
    engine.vacuum()  # it goes through what the commit had noted
    # A batch that was built before it may have to be tried again, but no conflict is missed.
    now = engine.snapshot().ts
    engine.commit(batch(put(1, b"a", b"newer"), put(2, b"x", b"newer")), now)
    engine.commit(batch(put(3, b"c", b"newer")), now)
    for op in (put(1, b"a", b"x"), delete(2, b"x"), put(3, b"c", b"x")):
        with pytest.raises(WriteConflict):
            engine.commit(batch(op), now)
    assert latest(engine, 1) == [(b"a", b"newer"), (b"b", b"old")]
    assert (latest(engine, 2), latest(engine, 3)) == ([(b"x", b"newer")], [(b"c", b"newer")])


def test_memory_engine_forgets_deletions_no_snapshot_needs() -> None:
    engine = MemoryEngine()
    for i in range(3000):
        key = i.to_bytes(4, "big")
        engine.commit(batch(put(1, key, b"v")), None)
        engine.commit(batch(delete(1, key)), None)
    # Conflict bookkeeping stays bounded although 3000 keys came and went.
    assert len(engine._dead) < 1024
    assert len(engine._key_ts[1]) < 1024
    # A registered snapshot keeps what a batch built from it may conflict with.
    snap = engine.snapshot()
    engine.commit(batch(put(1, b"k", b"v")), None)
    engine.commit(batch(delete(1, b"k")), None)
    engine.vacuum()
    assert b"k" in engine._key_ts[1]
    snap.release()
    engine.vacuum()
    assert b"k" not in engine._key_ts[1]
    assert not engine._dead
    engine.commit(batch(put(1, b"k", b"v"), drop(1)), None)
    engine.vacuum()
    assert not engine._key_ts and not engine._tree_ts


# --- a random model test ------------------------------------------------------------------


Trees = dict[int, dict[bytes, bytes]]


class Model:
    """The engine semantics in plain dicts: contents after every commit, and
    what first-committer-wins validation looks at."""

    def __init__(self) -> None:
        self.history: list[Trees] = [{}]  # history[ts]: the trees after commit ts
        self.key_ts: dict[tuple[int, bytes], int] = {}  # current incarnation of each tree
        self.tree_ts: dict[int, int] = {}  # newest creation or drop

    def conflicts(self, ops: list[Op], read_ts: int) -> bool:
        return any(
            self.tree_ts.get(tree, 0) > read_ts
            or (kind != "drop" and self.key_ts.get((tree, key), 0) > read_ts)
            for kind, tree, key, _ in ops
        )

    def apply(self, ops: list[Op]) -> None:
        ts = len(self.history)
        trees = {tree: dict(rows) for tree, rows in self.history[-1].items()}
        for kind, tree, key, value in ops:
            if kind == "put":
                if tree not in trees:
                    trees[tree] = {}
                    self.tree_ts[tree] = ts
                trees[tree][key] = value
                self.key_ts[(tree, key)] = ts
            elif kind == "del":
                if key in trees.get(tree, {}):
                    del trees[tree][key]
                    self.key_ts[(tree, key)] = ts
            elif kind == "drop" and tree in trees:
                del trees[tree]
                self.tree_ts[tree] = ts
                self.key_ts = {k: v for k, v in self.key_ts.items() if k[0] != tree}
        self.history.append(trees)


def random_ops(rng: random.Random) -> list[Op]:
    ops = []
    for _ in range(rng.randint(1, 8)):
        tree = rng.randrange(4)
        key = b"%02d" % rng.randrange(30)
        roll = rng.random()
        if roll < 0.08:
            ops.append(drop(tree))
        elif roll < 0.3:
            ops.append(delete(tree, key))
        elif roll < 0.4:
            ops.append(check(tree, key))
        else:
            size = 5000 if rng.random() < 0.03 else rng.randrange(20)  # some overflow pages
            ops.append(put(tree, key, rng.randbytes(size)))
    return ops


def check_reads(snap: Snapshot, want: Trees, context: str) -> None:
    for tree in range(4):
        expected = sorted(want.get(tree, {}).items())
        assert list(snap.scan(tree)) == expected, f"{context} tree {tree}"
        assert list(snap.scan(tree, reverse=True)) == expected[::-1], f"{context} tree {tree}"
        assert snap.count(tree) == len(expected), f"{context} tree {tree}"
        keys = [key for key, _ in expected]
        for lo, hi in ((None, b"k5"), (b"k2", None), (b"k1", b"k7"), (b"k7", b"k1")):
            part = [key for key in keys if (lo or b"") <= key and (hi is None or key < hi)]
            for most in (None, 1, len(part), len(part) + 1):
                number = len(part) if most is None else min(len(part), most)
                got = snap.count(tree, lo=lo, hi=hi, most=most)
                assert got == number, f"{context} tree {tree}: {lo!r} to {hi!r}, at most {most}"


@pytest.mark.parametrize("seed", range(3))
def test_random_histories_match_a_model(engine: StorageEngine, seed: int) -> None:
    rng = random.Random(seed)
    model = Model()
    snaps: list[Snapshot] = []
    conflicts = 0
    for step in range(100):
        context = f"seed {seed} step {step}"
        roll = rng.random()
        if roll < 0.1:
            snaps.append(engine.snapshot())
        elif roll < 0.15 and snaps:
            snaps.pop(rng.randrange(len(snaps))).release()
        elif roll < 0.18:
            engine.vacuum()
        else:
            ops = random_ops(rng)
            # Half of the batches are built on a registered, possibly stale,
            # snapshot: the model predicts which of them conflict.
            read_ts = rng.choice(snaps).ts if snaps and rng.random() < 0.5 else None
            writes = any(kind != "check" for kind, *_ in ops)
            # A batch of checks alone is not even validated.
            expect_conflict = writes and read_ts is not None and model.conflicts(ops, read_ts)
            try:
                ts = engine.commit(batch(*ops, together=rng.random() < 0.5), read_ts)
            except WriteConflict:
                assert expect_conflict, f"{context}: false conflict"
                conflicts += 1
            else:
                assert not expect_conflict, f"{context}: missed a conflict"
                if writes:
                    model.apply(ops)
                assert ts == len(model.history) - 1, context
        with engine.snapshot() as snap:
            check_reads(snap, model.history[-1], context)
        for snap in snaps:
            check_reads(snap, model.history[snap.ts], f"{context} at {snap.ts}")
    for snap in snaps:
        snap.release()
    assert conflicts > 0, "no conflict was exercised"
