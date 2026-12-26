"""Backups that a cluster makes by itself: ``[backup]`` in ``senorita.toml`` (M7
design, step 7b). That a backup is a good one is tested in ``test_backup.py``."""

from __future__ import annotations

import datetime as dt
import gc
import json
import logging
import math
import shutil
import threading
import time
import weakref
from pathlib import Path
from typing import Any

import pytest

import senorita
import senorita.asyncio
from senorita import BackupInfo, Config, ConfigurationError, InvalidOperation, list_backups
from senorita._client import _schedule
from senorita._client import backup as backup_module
from senorita._client._schedule import Schedule

from ._clusters import KINDS, contents, contents_of, create, wait_for
from .conftest import DISK_CONFIG
from .test_backup import fake, names

DAY = 86400.0


@pytest.fixture
def often(monkeypatch: pytest.MonkeyPatch) -> None:
    """Backups can be made every moment, and failures are tried again at once."""
    monkeypatch.setattr("senorita._config._SHORTEST_PAUSE", 0.0)
    monkeypatch.setattr(_schedule, "_RETRY", 0.05)
    monkeypatch.setattr(_schedule, "_LONGEST_RETRY", 0.2)


def is_from(backup: BackupInfo, ago: dt.timedelta) -> None:
    """Make a backup so old."""
    file = backup.path / "BACKUP.json"
    facts = json.loads(file.read_text("utf-8"))
    facts["created"] = (dt.datetime.now(dt.UTC) - ago).isoformat()
    file.write_text(json.dumps(facts), encoding="utf-8")


def schedule_of(cluster: senorita.Cluster) -> Schedule:
    assert cluster._schedule is not None
    return cluster._schedule


# --- when they are made -----------------------------------------------------------------------


@pytest.mark.parametrize("kind", list(KINDS))
def test_the_age_of_the_newest_one_decides(tmp_path: Path, kind: str) -> None:
    path, folder = tmp_path / "c", tmp_path / "backups"
    for n in range(5):  # a program that runs only briefly, again and again
        with create(path, kind, backup_folder=str(folder)) as cluster:
            cluster["shop"]["items"].insert_one({"_id": n})
    (first,) = list_backups(folder)
    assert first.kind == "full"

    is_from(first, dt.timedelta(hours=23, minutes=59))
    with create(path, kind, backup_folder=str(folder)) as cluster:
        wait_for(lambda: schedule_of(cluster).due)
        assert 0 < schedule_of(cluster).due - time.time() < 60  # type: ignore[operator]
    assert len(list_backups(folder)) == 1

    is_from(first, dt.timedelta(hours=24, minutes=1))
    with create(path, kind, backup_folder=str(folder)) as cluster:
        want = contents(cluster)
    old, new = list_backups(folder)
    assert (new.kind, new.base) == ("incremental", old.id)
    result = senorita.restore(folder, tmp_path / "r", encryption=KINDS[kind][1])
    assert result.backups == [old.path, new.path]
    assert contents_of(tmp_path / "r", kind) == want


@pytest.mark.usefixtures("often")
def test_they_go_on_while_the_program_runs(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    with create(tmp_path / "c", backup_folder=folder, backup_every=0.2) as cluster:
        for n in range(100_000):
            cluster["shop"]["items"].insert_one({"_id": n})
            if n % 50 == 0 and len(list_backups(folder)) >= 4:
                break
        want = contents(cluster)
        numbers = cluster.metrics()["backups"]
        assert 0 <= numbers["age"] < 60 and numbers["failed"] == 0
        assert "\nsenorita_backup_age_seconds " in cluster.metrics_text()
        wait_for(lambda: not schedule_of(cluster).busy)
        cluster.backup(folder / "by hand", incremental=True)
    backups = list_backups(folder)
    assert [b.kind for b in backups] == ["full", *["incremental"] * (len(backups) - 1)]
    senorita.restore(folder / "by hand", tmp_path / "r")
    assert contents_of(tmp_path / "r") == want


def test_a_restored_cluster_begins_again(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    with create(tmp_path / "c", backup_folder=str(folder)) as cluster:
        cluster["shop"]["items"].insert_one({"_id": 1})
    senorita.restore(folder, tmp_path / "r")
    create(tmp_path / "r", backup_folder=str(folder)).close()
    first, second = list_backups(folder)
    assert first.history != second.history and second.kind == "full"


def test_two_in_the_same_second(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Two services that start with the computer, for example."""
    folder = tmp_path / "backups"
    monkeypatch.setattr(_schedule.time, "strftime", lambda *_: "2026-12-24-020000")
    for name in ("a", "b", "c"):
        create(tmp_path / name, backup_folder=folder).close()
    assert names(folder) == [f"2026-12-24-020000{end}" for end in ("", "-2", "-3")]
    assert len(list_backups(folder)) == 3


def test_a_clock_that_was_wrong(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    create(tmp_path / "c", backup_folder=str(folder)).close()
    (first,) = list_backups(folder)
    is_from(first, dt.timedelta(days=-400))  # made when the clock was a year ahead
    create(tmp_path / "c", backup_folder=str(folder)).close()
    assert len(list_backups(folder)) == 2
    # And it can be set back while the program runs.
    with create(tmp_path / "c", backup_folder=str(folder)) as cluster:
        schedule = schedule_of(cluster)
        wait_for(lambda: schedule.due)
        schedule.stop()
        schedule.due = time.time() + 400 * DAY
        assert schedule._look(cluster) == DAY
        assert schedule.due < time.time() + 2 * DAY
        assert len(list_backups(folder)) == 3


# --- the end of the program ----------------------------------------------------------------------


@pytest.fixture
def slow(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """Backups that take until this is set."""
    go_on, back_up = threading.Event(), backup_module.back_up

    def slowly(cluster: senorita.Cluster, target: Any, **options: Any) -> BackupInfo:
        assert go_on.wait(30)
        return back_up(cluster, target, **options)

    monkeypatch.setattr(backup_module, "back_up", slowly)
    return go_on


def test_closing_waits_for_the_one_that_is_made(
    tmp_path: Path, slow: threading.Event, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, "senorita")
    cluster = create(tmp_path / "c", backup_folder=str(tmp_path / "backups"))
    cluster["shop"]["items"].insert_one({"_id": 1})
    wait_for(lambda: schedule_of(cluster).busy)
    closing = threading.Thread(target=cluster.close)
    closing.start()
    wait_for(lambda: "waiting for the backup" in caplog.text)
    cluster["shop"]["items"].insert_one({"_id": 2})  # it is open as long as that takes
    slow.set()
    closing.join()
    assert cluster.closed
    assert not schedule_of(cluster).is_alive()
    senorita.restore(tmp_path / "backups", tmp_path / "r")
    assert set(contents_of(tmp_path / "r")["shop.items"]) == {1, 2}


def test_one_by_hand_waits_for_it(tmp_path: Path, slow: threading.Event) -> None:
    with create(tmp_path / "c", backup_folder=str(tmp_path / "backups")) as cluster:
        wait_for(lambda: schedule_of(cluster).busy)
        threading.Timer(0.3, slow.set).start()
        assert cluster.backup(tmp_path / "backups" / "by hand").kind == "full"
        assert len(list_backups(tmp_path / "backups")) == 2
        # Two at once by hand are a mistake, as ever.
        slow.clear()
        errors: list[BaseException] = []

        def another() -> None:
            wait_for(lambda: cluster._backing_up.locked())
            try:
                cluster.backup(tmp_path / "backups" / "second")
            except InvalidOperation as error:
                errors.append(error)
            finally:
                slow.set()

        thread = threading.Thread(target=another)
        thread.start()
        cluster.backup(tmp_path / "backups" / "first")
        thread.join()
        assert "another backup of this cluster is running" in str(errors)


def test_a_cluster_that_nobody_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_schedule, "_LOOK", 0.05)
    cluster = create(tmp_path / "c", backup_folder=str(tmp_path / "backups"))
    schedule = schedule_of(cluster)
    wait_for(lambda: len(list_backups(tmp_path / "backups")) == 1)
    left = weakref.ref(cluster)
    del cluster

    def is_gone() -> bool:
        gc.collect()
        return left() is None and not schedule.is_alive()

    wait_for(is_gone)


async def test_from_asyncio(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    opening = senorita.asyncio.open(tmp_path / "c", config=DISK_CONFIG, backup_folder=folder)
    async with opening as db:
        await db.items.add(n=1)
    assert len(list_backups(folder)) == 1


# --- when something is wrong ----------------------------------------------------------------------


@pytest.mark.usefixtures("often")
def test_failures_are_told_and_tried_again(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    folder = tmp_path / "backups"
    folder.write_text("a file is in the way", encoding="utf-8")
    caplog.set_level(logging.INFO, "senorita")
    with create(tmp_path / "c", backup_folder=str(folder)) as cluster:
        wait_for(lambda: cluster.metrics()["backups"]["failed"] >= 3)
        health = cluster.health()
        assert health["status"] == "degraded"
        assert "Error" in health["backup_error"]
        (found,) = [f for f in cluster.doctor() if f.topic == "backups" and f.level == "problem"]
        assert "the last one could not be made" in found.message
        assert cluster.metrics()["backups"]["age"] is None
        told = [r for r in caplog.records if "although one is due" in r.getMessage()]
        assert len(told) == 1 and told[0].levelno == logging.ERROR  # once, not every time
        folder.unlink()
        wait_for(lambda: list_backups(folder))
        wait_for(lambda: cluster.health()["status"] == "ok")
        assert "the backups work again" in caplog.text
        assert cluster.metrics()["backups"]["age"] < 60


def test_retries_become_rarer(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    with create(tmp_path / "c", backup_folder=str(folder)) as cluster:
        schedule = schedule_of(cluster)
        wait_for(lambda: list_backups(folder))
        schedule.stop()
        waits = [schedule._failed(cluster, OSError("no disk")) for _ in range(9)]
        assert waits == [60, 120, 240, 480, 960, 1920, 3600, 3600, 3600]


def test_old_ones_that_cannot_be_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def fail(*_: Any) -> None:
        raise PermissionError("somebody reads it")

    monkeypatch.setattr(backup_module, "prune", fail)
    with create(tmp_path / "c", backup_folder=str(tmp_path / "backups")) as cluster:
        wait_for(lambda: "old backups could not be deleted" in caplog.text)
        assert cluster.health()["status"] == "ok"  # the backup itself is good


def test_what_doctor_says(tmp_path: Path) -> None:
    def said(cluster: senorita.Cluster) -> str:
        return "\n".join(str(f) for f in cluster.doctor() if f.topic == "backups")

    path, folder = tmp_path / "c", tmp_path / "backups"
    with create(path) as cluster:
        assert 'write [backup] folder = "..." into senorita.toml' in said(cluster)
    with create(path, backup_folder=str(folder)) as cluster:
        wait_for(lambda: "[ok] backups: the last one is from" in said(cluster))
        assert "is on the same disk as the database" in said(cluster)
        # Those from before this cluster was restored have another history, too.
        fake(folder, 2, dt.datetime.now(dt.UTC) - dt.timedelta(days=1), None, "before")
        assert "another database" not in said(cluster)
        fake(folder, 1, dt.datetime.now(dt.UTC) + dt.timedelta(minutes=1), None, "another")
        assert f"another database has its backups in {folder}" in said(cluster)
        schedule_of(cluster).stop()

        def last_was(ago: dt.timedelta) -> None:
            def op(view: Any, batch: Any) -> None:
                time = dt.datetime.now(dt.UTC) - ago
                senorita._client._catalog.put_backup(view, batch, "x", time, "h", 1)

            cluster._auto._write(op)

        last_was(dt.timedelta(hours=47))
        assert "[ok] backups" in said(cluster)
        last_was(dt.timedelta(hours=49))
        assert "[warning] backups: the last one is 2 days old: they are made every day" in said(
            cluster
        )


# --- which ones stay ------------------------------------------------------------------------------


def test_all_of_the_last_day_stay_and_then_the_newest_of_each(tmp_path: Path) -> None:
    folder, now = tmp_path / "backups", dt.datetime.now().astimezone()
    for n in range(6 * 60):  # every four hours for 60 days
        fake(folder, n, now - dt.timedelta(hours=4 * (6 * 60 - 1 - n), minutes=1), None)
    backup_module.prune(folder, None, None)
    ages = [now - b.created for b in list_backups(folder)]
    assert sum(age < dt.timedelta(days=1) for age in ages) == 6
    older = [(now - age).date() for age in ages if age >= dt.timedelta(days=1)]
    assert len(set(older)) == len(older)
    assert {(now - dt.timedelta(days=n)).date() for n in range(2, 7)} <= set(older)
    assert len(older) <= 7 + 4 + 12


def test_a_duration_keeps_all_that_are_younger(tmp_path: Path) -> None:
    folder, now = tmp_path / "backups", dt.datetime.now(dt.UTC)
    for n in range(40):  # a full one on every tenth day; the others build on the day before
        created = now - dt.timedelta(days=39 - n, hours=1)
        fake(folder, n, created, None if n % 10 == 0 else n - 1)
    backup_module.prune(folder, math.inf, None)
    backup_module.prune(folder, 1e300, None)
    assert len(names(folder)) == 40
    backup_module.prune(folder, 15 * DAY, None)
    # 25 to 39 are young enough, and 20 to 24 are what the first of these build on.
    assert names(folder) == [f"b{n:04}" for n in range(20, 40)]
    backup_module.prune(folder, 60.0, None)
    assert names(folder) == [f"b{n:04}" for n in range(30, 40)]  # the newest one always stays


@pytest.mark.parametrize(("keep", "days"), [(None, 7), (20 * DAY, 20)])
def test_how_far_the_archive_goes_back(tmp_path: Path, keep: float | None, days: int) -> None:
    folder, logs = tmp_path / "backups", tmp_path / "archive" / "h"
    now = dt.datetime.now(dt.UTC)
    logs.mkdir(parents=True)
    for n in range(100):
        fake(folder, n, now - dt.timedelta(days=99 - n, minutes=1), None)
        header = bytes(24) + (n * 100).to_bytes(8, "little")
        (logs / f"{n:04}.wal").write_bytes(header + bytes(100))
    backup_module.prune(folder, keep, str(tmp_path / "archive"))
    # The log since the oldest backup of the last days: any moment since then can be restored.
    assert names(logs) == [f"{n:04}.wal" for n in range(100 - days, 100)]
    assert (len(list_backups(folder)) > days) is (keep is None)


def test_old_ones_go_after_each_backup(tmp_path: Path) -> None:
    path, folder = tmp_path / "c", tmp_path / "backups"
    settings: dict[str, Any] = {"backup_folder": folder, "backup_keep": "3d"}
    create(path, **settings).close()
    (first,) = list_backups(folder)
    shutil.copytree(first.path, tmp_path / "copy")
    is_from(first, dt.timedelta(days=8))  # so that the next one does not build on it
    create(path, **settings).close()
    (second,) = list_backups(folder)
    assert second.id != first.id and second.kind == "full"


# --- the settings ---------------------------------------------------------------------------------


def test_the_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    toml = tmp_path / "senorita.toml"
    toml.write_text('[backup]\nfolder = "backups"\nevery = "6h"\nkeep = "30d"\n', encoding="utf-8")
    config = Config.load(toml)
    assert config.backup_folder == str(tmp_path / "backups")  # as seen from the file
    assert (config.backup_every, config.backup_keep) == (6 * 3600, 30 * DAY)
    assert (Config().backup_every, Config().backup_keep) == (DAY, None)
    environment = {"SENORITA_BACKUP__FOLDER": "", "SENORITA_BACKUP__KEEP": "inf"}
    config = Config.load(toml, env=environment)
    assert (config.backup_folder, config.backup_keep) == (None, math.inf)
    config = config.with_overrides(backup_folder=Path("x"), wal_archive=Path("y"), backup_keep=None)
    assert (config.backup_folder, config.wal_archive, config.backup_keep) == ("x", "y", None)
    wrong: list[dict[str, Any]] = [
        {"backup_every": 1},
        {"backup_every": "59s"},
        {"backup_every": "daily"},
        {"backup_every": math.nan},
        {"backup_keep": 0},
        {"backup_keep": math.nan},
        {"backup_keep": 7.5 - 8},
        {"backup_folder": 5},
    ]
    for settings in wrong:
        with pytest.raises(ConfigurationError):
            Config().with_overrides(**settings)
    with pytest.raises(ConfigurationError, match='write "1d" for a day'):
        Config(backup_every=1)


def test_where_there_are_none(tmp_path: Path) -> None:
    for folder in ("c", "c/backups"):
        with pytest.raises(ConfigurationError, match="backup_folder must not be inside"):
            create(tmp_path / "c", backup_folder=str(tmp_path / folder))
    # A test in memory can use the setup file of the program.
    folder = tmp_path / "backups"
    with senorita.open_cluster(":memory:", backup_folder=folder) as cluster:
        assert cluster._schedule is None
        assert cluster.health()["backup_error"] is None
    with create(tmp_path / "c", backup_folder=folder, backup_every="inf") as cluster:
        assert cluster._schedule is None
    assert not folder.exists()


def test_the_working_directory_may_change(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "elsewhere").mkdir()
    settings = {
        "wal_archive": "archive",
        "wal_segment_size": "64KiB",
        "checkpoint_wal_size": "256KiB",
    }
    with create(Path("c"), backup_folder="backups", **settings) as cluster:
        monkeypatch.chdir(tmp_path / "elsewhere")
        assert schedule_of(cluster).folder == tmp_path / "backups"
        assert cluster.config.wal_archive == str(tmp_path / "archive")
        wait_for(lambda: list_backups(tmp_path / "backups"))
        for n in range(200):  # new files of the log, and checkpoints
            cluster["shop"]["items"].insert_one({"_id": n, "text": "x" * 5000})
        cluster.backup(tmp_path / "by hand")
        want = contents(cluster)
        assert cluster.health()["status"] == "ok"
    assert contents_of(tmp_path / "c") == want
    assert not list((tmp_path / "elsewhere").iterdir())
    assert len(list((tmp_path / "archive").rglob("*.wal"))) > 1
