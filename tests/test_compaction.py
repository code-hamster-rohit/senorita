"""Making the data file smaller while it is in use (M5 design, section 6).

Every moment a crash can happen in is tested in Rust (``care_tests.rs``).
"""

from __future__ import annotations

import asyncio
import shutil
import threading
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import F, InvalidOperation, ReadOnlyError
from senorita._client import _maintenance
from senorita._client.compaction import Compacting

from ._clusters import KINDS, PAGE, contents, contents_of, create, wait_for
from .conftest import DISK_CONFIG


def size(path: Path) -> int:
    return (path / "data.sdb").stat().st_size


def fill(cluster: senorita.Cluster, count: int = 3000) -> None:
    coll = cluster["db"]["c"]
    coll.create_index("n")
    for first in range(0, count, 500):
        coll.insert_many(
            [{"_id": i, "n": i % 50, "x": "y" * (i % 900)} for i in range(first, first + 500)]
        )


@pytest.mark.parametrize("kind", list(KINDS))
def test_compacting(tmp_path: Path, kind: str) -> None:
    path = tmp_path / "c"
    with create(path, kind) as cluster:
        fill(cluster)
        cluster._engine.checkpoint()  # type: ignore[attr-defined]
        before = size(path)
        cluster["db"]["c"].delete_many(F.n != 7)
        want = contents(cluster)
        report = cluster.compact()
        assert report.after < report.before / 5 and report.moved > 0
        assert size(path) == report.after < before / 5
        assert contents(cluster) == want
        assert cluster.check(deep=True)["ok"]
        again = cluster.compact()
        assert again.after <= report.after + 5 * PAGE
        fill_again = [{"_id": f"new {i}", "x": "z" * 900} for i in range(300)]
        cluster["db"]["c"].insert_many(fill_again)
        want = contents(cluster)
    assert contents_of(path, kind) == want


def test_compacting_while_others_write(tmp_path: Path) -> None:
    stop = threading.Event()
    errors: list[BaseException] = []
    counts = [0, 0, 0]

    def write(cluster: senorita.Cluster, who: int) -> None:
        coll = cluster["db"]["c"]
        try:
            while not stop.is_set():
                n = counts[who]
                coll.insert_one({"_id": f"{who}-{n}", "n": n % 50, "x": "y" * (n % 3000)})
                if n % 3 == 0:
                    coll.delete_one({"_id": f"{who}-{n // 2}"})
                    coll.insert_one({"_id": f"{who}-{n // 2}", "n": 99})
                assert coll.find_one({"_id": f"{who}-{n}"}) is not None
                counts[who] += 1
        except BaseException as exc:
            errors.append(exc)

    with create(tmp_path / "c") as cluster:
        fill(cluster, 6000)
        cluster["db"]["c"].delete_many(F.n > 2)
        threads = [threading.Thread(target=write, args=(cluster, i)) for i in range(3)]
        for thread in threads:
            thread.start()
        try:
            reports = [cluster.compact() for _ in range(3)]
        finally:
            stop.set()
            for thread in threads:
                thread.join()
        assert errors == []
        assert reports[0].after < reports[0].before
        assert cluster.check(deep=True)["ok"]
        ids = {doc["_id"] for doc in cluster["db"]["c"].find({}, {"_id": 1})}
        for who, count in enumerate(counts):
            assert {f"{who}-{n}" for n in range(count)} <= ids
        assert len(ids) == sum(counts) + 360


def test_one_that_was_interrupted_goes_on(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
        cluster["db"]["c"].delete_many(F.n != 7)
        want = contents(cluster)
        cluster._maintenance.stop()
        core = cluster._core
        assert core is not None
        cluster._engine.vacuum()  # type: ignore[attr-defined]
        core.start_compaction()
        while core.compact_step(64)[1] == 0:  # until something has moved
            pass
        shutil.copytree(path, tmp_path / "crashed", ignore=shutil.ignore_patterns("LOCK*"))
    for name in ("c", "crashed"):
        with create(tmp_path / name) as cluster:
            core = cluster._core
            assert core is not None
            wait_for(lambda core=core: not core.is_compacting())  # type: ignore[misc]
            assert cluster._maintenance.failures == 0
            assert core.stats()["page_count"] < 100
        assert contents_of(tmp_path / name) == want


def test_a_vacuum_that_was_under_way(tmp_path: Path) -> None:
    """It has passed what became garbage since: another one has to look at that."""
    with create(tmp_path / "c") as cluster:
        cluster._maintenance.stop()
        fill(cluster)
        engine = cluster._engine
        engine.vacuum()  # type: ignore[attr-defined]
        assert not engine.vacuum_step(5000)  # all records, and most of the index
        cluster["db"]["c"].delete_many(F.n != 7)
        report = cluster.compact()
        assert report.after < report.before / 5
        assert cluster.check(deep=True)["ok"]


def test_somebody_else_ends_it(tmp_path: Path) -> None:
    """The maintenance thread goes on with a compaction, too."""
    with create(tmp_path / "c") as cluster:
        cluster._maintenance.stop()
        fill(cluster)
        cluster["db"]["c"].delete_many(F.n != 7)
        core = cluster._core
        assert core is not None
        work = Compacting(cluster)
        while not work.report().moved:
            assert not work.step()
        while not core.compact_step(64)[0]:
            pass
        assert work.step()
        assert work.report().moved and work.report().after < work.report().before / 5


async def test_async_steps(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A cancelled caller gets away at once, and the cluster goes on."""
    monkeypatch.setattr(_maintenance, "INTERVAL", 0.05)
    async with senorita.open_async(tmp_path / "c", create=True, config=DISK_CONFIG) as cluster:
        coll = cluster["db"]["c"]
        for first in range(0, 6000, 500):
            await coll.insert_many([{"_id": first + i, "x": "y" * 700} for i in range(500)])
        # A part at a time: one transaction may touch at most the cache's worth.
        for first in range(100, 6000, 1000):
            await coll.delete_many((F._id > first) & (F._id <= first + 1000))
        core = cluster.sync._core
        assert core is not None
        task = asyncio.create_task(cluster.compact())
        while not core.is_compacting():
            await asyncio.sleep(0.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        for _ in range(500):
            if not core.is_compacting():
                break
            await asyncio.sleep(0.02)
        assert not core.is_compacting()
        assert core.page_count() < 200
        report = await cluster.compact()
        assert report.after <= report.before
        assert await coll.count() == 101


def test_when_it_is_not_possible(tmp_path: Path) -> None:
    with senorita.open_cluster() as memory, pytest.raises(InvalidOperation, match="in memory"):
        memory.compact()
    with create(tmp_path / "c") as cluster:
        cluster._maintenance.stop()
        cluster._health._enter("disk full", "a test")
        with pytest.raises(ReadOnlyError):
            cluster.compact()
    with pytest.raises(InvalidOperation, match="closed"):
        cluster.compact()


def test_an_empty_cluster(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        report: Any = cluster.compact()
        assert report.moved == 0 and report.after <= report.before
        assert cluster.check(deep=True)["ok"]
