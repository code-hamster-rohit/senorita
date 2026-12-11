from __future__ import annotations

import pytest

from senorita.errors import InvalidOperation
from senorita.storage import MemoryEngine, StorageEngine, WriteBatch


def batch(*ops: tuple[str, int, bytes, bytes | None]) -> WriteBatch:
    b = WriteBatch()
    for kind, tree, key, value in ops:
        if kind == "put":
            assert value is not None
            b.put(tree, key, value)
        else:
            b.delete(tree, key)
    return b


def test_implements_protocol() -> None:
    assert isinstance(MemoryEngine(), StorageEngine)


def test_put_get_delete() -> None:
    engine = MemoryEngine()
    engine.apply(batch(("put", 1, b"a", b"1"), ("put", 1, b"b", b"2")))
    view = engine.snapshot()
    assert view.get(1, b"a") == b"1"
    assert view.get(2, b"a") is None
    engine.apply(batch(("del", 1, b"a", None)))
    assert engine.snapshot().get(1, b"a") is None
    assert engine.snapshot().count(1) == 1


def test_scan_is_ordered_and_bounded() -> None:
    engine = MemoryEngine()
    engine.apply(batch(*(("put", 1, bytes([k]), b"v") for k in [5, 1, 3, 2, 4])))
    view = engine.snapshot()
    assert [k for k, _ in view.scan(1)] == [bytes([i]) for i in range(1, 6)]
    assert [k for k, _ in view.scan(1, b"\x02", b"\x04")] == [b"\x02", b"\x03"]
    assert [k for k, _ in view.scan(1, reverse=True)] == [bytes([i]) for i in range(5, 0, -1)]
    assert list(view.scan(99)) == []


def test_snapshot_does_not_see_later_writes() -> None:
    engine = MemoryEngine()
    engine.apply(batch(("put", 1, b"a", b"old")))
    snap = engine.snapshot()
    scan = snap.scan(1)
    engine.apply(batch(("put", 1, b"a", b"new"), ("put", 1, b"b", b"x")))
    assert snap.get(1, b"a") == b"old"
    assert list(scan) == [(b"a", b"old")]
    assert snap.count(1) == 1
    assert engine.snapshot().get(1, b"a") == b"new"


def test_drop_tree_keeps_snapshot_data() -> None:
    engine = MemoryEngine()
    engine.apply(batch(("put", 1, b"a", b"1")))
    snap = engine.snapshot()
    drop = WriteBatch()
    drop.drop_tree(1)
    engine.apply(drop)
    assert engine.snapshot().count(1) == 0
    assert snap.get(1, b"a") == b"1"


def test_invalid_batch_applies_nothing() -> None:
    engine = MemoryEngine()
    bad = WriteBatch()
    bad.put(1, b"a", b"1")
    bad.put(1, "not-bytes", b"2")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        engine.apply(bad)
    assert engine.snapshot().count(1) == 0


def test_sequence_numbers_increase() -> None:
    engine = MemoryEngine()
    first = engine.apply(batch(("put", 1, b"a", b"1")))
    second = engine.apply(batch(("put", 1, b"b", b"1")))
    assert second > first


def test_closed_engine() -> None:
    engine = MemoryEngine()
    engine.close()
    assert engine.closed
    with pytest.raises(InvalidOperation):
        engine.snapshot()
    with pytest.raises(InvalidOperation):
        engine.apply(batch(("put", 1, b"a", b"1")))
