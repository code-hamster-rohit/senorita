"""The read-only state, and the upkeep that runs in the background (M5 design,
sections 3 and 7)."""

from __future__ import annotations

import collections
import datetime as dt
import itertools
import logging
import shutil
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from senorita import DiskFullError, InvalidOperation, ReadOnlyError, StorageError
from senorita._client import _maintenance
from senorita._client._health import Health

from ._clusters import contents, contents_of, create, wait_for

MIB = 2**20
Usage = collections.namedtuple("Usage", "total used free")


class Disk:
    """Pretends how much space is left."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, free: int) -> None:
        self.free = free
        monkeypatch.setattr(shutil, "disk_usage", lambda path: Usage(10**12, 0, self.free))


# --- a full disk ------------------------------------------------------------------------------


def test_a_full_disk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    disk = Disk(monkeypatch, 10_000 * MIB)
    monkeypatch.setattr(_maintenance, "_EXPIRY_PAUSE", 0.1)
    with create(tmp_path / "c") as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": i} for i in range(50)])
        cluster["db"]["short"].create_index("at", expire_after=1)
        assert cluster.health() == {
            "status": "ok",
            "read_only": False,
            "maintenance_error": None,
            "checkpoint_failure": None,
            "archive_error": None,
            "backup_error": None,
        }
        cluster["db"]["short"].insert_one({"at": dt.datetime.now(dt.UTC)})
        disk.free = 100 * MIB
        wait_for(lambda: cluster._health.read_only)
        health = cluster.health()
        assert (health["status"], health["cause"]) == ("read-only", "disk full")
        assert "100 MiB are left on the disk, and min_free_space is 256 MiB" in health["reason"]
        assert health["since"].tzinfo is not None and "by itself" in health["advice"]
        with pytest.raises(ReadOnlyError, match="100 MiB are left"):
            coll.insert_one({"_id": 50})
        with pytest.raises(ReadOnlyError), cluster.transaction() as txn:
            txn["db"]["c"].delete_many({})
        assert coll.count() == 50  # reading goes on
        assert cluster.metrics()["health"]["read_only"]
        # A little more is not enough: it would go back and forth.
        disk.free = 260 * MIB
        time.sleep(2.2)
        assert cluster.health()["read_only"]
        # Meanwhile, the upkeep that writes waits. That is no failure.
        assert cluster.metrics()["health"]["maintenance_failures"] == 0
        disk.free = 400 * MIB
        wait_for(lambda: not cluster._health.read_only)
        coll.insert_one({"_id": 50})
    assert "read-only now (disk full)" in caplog.text
    assert "there is room on the disk again" in caplog.text
    assert len(contents_of(tmp_path / "c")["db.c"]) == 51


def test_opening_on_a_full_disk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    disk = Disk(monkeypatch, 5 * MIB)
    with create(tmp_path / "c", min_free_space=0) as cluster:  # never mind
        cluster["db"]["c"].insert_one({"_id": 1})
    with create(tmp_path / "c") as cluster:
        assert cluster._health.read_only  # from the first moment on
        assert contents(cluster) == {"db.c": {1: {"_id": 1}}}
        with pytest.raises(ReadOnlyError):
            cluster["db"]["c"].insert_one({"_id": 2})
        disk.free = 10_000 * MIB
        assert cluster.health()["status"] == "ok"  # health() looks at once


def test_a_checkpoint_may_make_room(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The log that it deletes may be what fills the disk."""
    disk = Disk(monkeypatch, 10_000 * MIB)
    with create(tmp_path / "c") as cluster:
        cluster["db"]["c"].insert_one({"_id": 1})
        core = cluster._core
        assert core is not None
        assert core.checkpoints()["done"] == 0
        disk.free = 100 * MIB
        wait_for(lambda: core.checkpoints()["done"] == 1)
        time.sleep(1.2)
        assert core.checkpoints()["done"] == 1  # nothing more to gain


def test_a_write_that_finds_the_disk_full(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with create(tmp_path / "c") as cluster:
        cluster._maintenance.stop()
        coll = cluster["db"]["c"]
        coll.insert_one({"_id": 1})

        def full(*_: Any, **__: Any) -> int:
            raise DiskFullError("no space left")

        with monkeypatch.context() as patch:
            patch.setattr(cluster._engine, "commit", full)
            with pytest.raises(DiskFullError):
                coll.insert_one({"_id": 2})
        with pytest.raises(ReadOnlyError, match="a write found the disk full"):
            coll.insert_one({"_id": 2})
        assert cluster.metrics()["operations"]["commit"]["errors"] == 1
        cluster._health.look()  # there is room
        coll.insert_one({"_id": 2})


# --- damage, and failed syncs -----------------------------------------------------------------


class FakeCore:
    closed = False

    def __init__(self) -> None:
        self.found: tuple[str, str] | None = None

    def trouble(self) -> tuple[str, str] | None:
        return self.found

    def forget_damage(self) -> None:
        if self.found is not None and self.found[0] == "damage":
            self.found = None


def test_the_rules_of_the_read_only_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    disk = Disk(monkeypatch, 10**12)
    core = FakeCore()
    health = Health(core, tmp_path, 100, 10)
    health.check()
    # A full disk goes by itself, but not if there is worse.
    disk.free = 50
    health.look()
    with pytest.raises(ReadOnlyError, match="disk full"):
        health.check()
    core.found = ("damage", "page 7 is bad")
    with pytest.raises(ReadOnlyError, match=r"damage\): page 7 is bad.*repair"):
        health.check()
    health._enter("disk full", "it was found a moment before")
    assert health.cause == "damage"
    disk.free = 10**12
    health.look()
    assert health.cause == "damage"
    # Repairing needs to write.
    with health.allow():
        health.check()
        with health.allow():
            health.check()
        health.check()
        other = threading.Thread(target=lambda: errors.append(failing(health.check)))
        errors: list[BaseException | None] = []
        other.start()
        other.join()
        assert isinstance(errors[0], ReadOnlyError)  # this thread only
    with pytest.raises(ReadOnlyError):
        health.check()
    health.resume("a test")
    health.check()
    # Nothing helps against a failed sync, which is worse than damage.
    core.found = ("damage", "page 8 is bad")
    health.look()
    assert health.cause == "damage"
    core.found = ("failed sync", "the disk is gone")
    health.failed(StorageError("x"))
    with pytest.raises(ReadOnlyError, match="Close the cluster and open it again"):
        health.check()
    with pytest.raises(InvalidOperation, match="closed"):
        health.resume("a test")
    assert health.read_only


def failing(call: Any) -> BaseException | None:
    try:
        call()
    except BaseException as exc:
        return exc
    return None


def test_an_unreadable_disk_is_no_reason(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(path: Path) -> None:
        raise PermissionError("no")

    monkeypatch.setattr(shutil, "disk_usage", fail)
    health = Health(FakeCore(), tmp_path, 100, 10)
    health.look()
    assert health.disk_free() is None and not health.read_only


# --- the maintenance thread -------------------------------------------------------------------


def test_one_failing_job_does_not_stop_the_others(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="senorita")
    monkeypatch.setattr(_maintenance, "INTERVAL", 0.02)
    with create(tmp_path / "c", checkpoint_interval="50ms") as cluster:
        broken = True
        attempts = []

        def vacuum_step(budget: int) -> bool:
            attempts.append(time.monotonic())
            if broken:
                raise RuntimeError("a bug")
            return True

        monkeypatch.setattr(cluster._engine, "vacuum_step", vacuum_step)
        cluster["db"]["c"].insert_one({"_id": 1})
        wait_for(lambda: len(attempts) >= 5)
        assert cluster.stats()["maintenance_error"] == "vacuum: RuntimeError: a bug"
        health = cluster.health()
        assert health["status"] == "degraded"
        assert health["maintenance_error"] == "vacuum: RuntimeError: a bug"
        assert "[problem] maintenance: vacuum: RuntimeError: a bug" in map(str, cluster.doctor())
        cluster["db"]["c"].insert_one({"_id": 2})  # it can be used
        core = cluster._core
        assert core is not None
        wait_for(lambda: core.checkpoints()["done"] > 0)
        waits = [b - a for a, b in itertools.pairwise(attempts)]
        assert waits[3] > waits[0]  # it waits longer and longer
        failures = [r for r in caplog.records if "vacuum failed" in r.message]
        assert len(failures) == 1 and failures[0].exc_info  # and is logged once, with the place
        broken = False
        wait_for(lambda: cluster.health()["status"] == "ok")
        assert "vacuum works again" in caplog.text
        assert cluster.metrics()["health"]["maintenance_failures"] >= 5


def test_a_full_disk_of_the_archive_is_no_reason(tmp_path: Path) -> None:
    """It can be another one."""
    with create(tmp_path / "c", wal_archive=str(tmp_path / "archive")) as cluster:
        upkeep = cluster._maintenance
        upkeep.stop()
        for name, read_only in (("archive", False), ("vacuum", True)):
            (job,) = [job for job in upkeep._jobs if job.name == name]
            upkeep._failed(job, DiskFullError("no space left"), cluster)
            assert cluster._health.read_only is read_only


def test_writes_while_a_vacuum_runs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """They leave something for the next one."""
    with create(tmp_path / "c") as cluster:
        cluster["db"]["c"].insert_one({"_id": 1})
        upkeep = cluster._maintenance
        upkeep.stop()
        steps = []

        def vacuum_step(budget: int) -> bool:
            if not steps:
                cluster["db"]["c"].insert_one({"_id": 2})
            steps.append(budget)
            return True

        monkeypatch.setattr(cluster._engine, "vacuum_step", vacuum_step)
        for _ in range(4):
            upkeep._vacuum(cluster)
        assert len(steps) == 2


def test_checkpoints_by_time(tmp_path: Path) -> None:
    with create(tmp_path / "c", checkpoint_interval="300ms") as cluster:
        core = cluster._core
        assert core is not None
        cluster["db"]["c"].insert_one({"_id": 1})
        wait_for(lambda: core.checkpoints()["done"] >= 1)
        wait_for(lambda: cluster._maintenance.vacuumed_at == cluster._commits)
        time.sleep(1.2)
        done = core.checkpoints()["done"]
        time.sleep(1.2)
        assert core.checkpoints()["done"] == done  # nothing was written, so none is due
        stats = core.stats()
        assert stats["wal_lsn"] == stats["checkpoint_lsn"]
    with create(tmp_path / "c", checkpoint_interval="inf") as cluster:
        core = cluster._core
        assert core is not None
        cluster["db"]["c"].insert_one({"_id": 2})
        time.sleep(0.7)
        assert core.checkpoints()["done"] == 0


def test_a_failed_checkpoint_shows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with create(tmp_path / "c") as cluster:
        cluster._maintenance.stop()

        class Core:
            def __getattr__(self, name: str) -> Any:
                return getattr(real, name)

            def checkpoints(self) -> dict[str, Any]:
                return {**real.checkpoints(), "failure": "a test"}

        real = cluster._core
        assert real is not None
        monkeypatch.setattr(cluster, "_core", Core())
        health = cluster.health()
        assert (health["status"], health["checkpoint_failure"]) == ("degraded", "a test")
        assert "[problem] checkpoints: a test" in map(str, cluster.doctor())


def test_closing_in_the_middle_of_a_round(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_maintenance, "INTERVAL", 0.0)
    for n in range(20):
        cluster = create(tmp_path / f"c{n}", checkpoint_interval="1ms", scrub_interval="1s")
        cluster["db"]["c"].create_index("at", expire_after=1)
        cluster["db"]["c"].insert_many([{"_id": i} for i in range(30)])
        cluster.close()
        assert not cluster._maintenance.is_alive()
        assert cluster._maintenance.failures == 0
