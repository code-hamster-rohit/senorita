"""The storage engine interface (version 2), on both engines.

One suite for ``memory`` and ``btree``, so the memory engine stays the
semantic reference: snapshots, commit timestamps, first-committer-wins
conflicts and vacuum behave identically on both.
"""

from __future__ import annotations

import gc
import random
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from senorita import Encryption
from senorita.errors import InvalidOperation, ValidationError, WriteConflict
from senorita.storage import MemoryEngine, Snapshot, StorageEngine, WriteBatch
from senorita.storage.btree import BTreeEngine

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


def batch(*ops: Op) -> WriteBatch:
    b = WriteBatch()
    for kind, tree, key, value in ops:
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
    engine.commit(batch(put(1, b"a", b"1")), None)
    snap = engine.snapshot()
    snap.release()
    snap.release()  # idempotent
    reads: list[Callable[[], object]] = [
        lambda: snap.get(1, b"a"),
        lambda: list(snap.scan(1)),
        lambda: snap.count(1),
    ]
    for read in reads:
        with pytest.raises(InvalidOperation, match="released"):
            read()
    with engine.snapshot() as snap:
        assert snap.get(1, b"a") == b"1"
    with pytest.raises(InvalidOperation, match="released"):
        snap.get(1, b"a")  # leaving the block released it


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


def test_an_invalid_batch_applies_nothing(engine: StorageEngine) -> None:
    bad = WriteBatch()
    bad.put(1, b"a", b"1")
    bad.put(1, "not-bytes", b"2")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        engine.commit(bad, None)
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
                ts = engine.commit(batch(*ops), read_ts)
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
