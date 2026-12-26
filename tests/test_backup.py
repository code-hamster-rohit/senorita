"""Backups, restoring, the log archive, and looking after old backups (M5
design, section 4).

That a copy taken during writes is consistent, and what a crash leaves at any
moment, is tested in Rust (``crates/senorita-core``). Here: which backups belong
together, going back to a moment, and everything that can be wrong.
"""

from __future__ import annotations

import ctypes
import datetime as dt
import json
import logging
import os
import re
import shutil
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

import senorita
from senorita import (
    BackupInfo,
    ConfigurationError,
    CorruptionError,
    Encryption,
    EncryptionKeyError,
    F,
    IncompatibleFormatError,
    InvalidOperation,
    ValidationError,
    list_backups,
    prune_backups,
    restore,
    verify_backup,
)
from senorita import _files as files
from senorita._client import backup as backup_module

from ._clusters import (
    KINDS,
    PAGE,
    RECORDS,
    Contents,
    contents,
    contents_of,
    create,
    damage,
    pages,
    wait_for,
)

both_kinds = pytest.mark.parametrize("kind", list(KINDS))


def fill(cluster: senorita.Cluster, first: int = 0, count: int = 300) -> None:
    orders = cluster["shop"]["orders"]
    orders.insert_many(
        [{"_id": i, "total": i % 17, "text": "x" * (i % 500)} for i in range(first, first + count)]
    )
    cluster["shop"]["big"].insert_one({"_id": first, "blob": bytes(30_000)})


def restored(source: Path, target: Path, kind: str = "plain", **more: Any) -> Contents:
    result = restore(source, target, encryption=KINDS[kind][1], **more)
    assert result.path == target and result.reached
    return contents_of(target, kind)


# --- taking and restoring --------------------------------------------------------------------


@both_kinds
def test_full_and_incremental_backups(tmp_path: Path, kind: str) -> None:
    folder = tmp_path / "backups"
    states: list[tuple[BackupInfo, Contents]] = []
    with create(tmp_path / "c", kind) as cluster:
        # Vacuum in the background would change pages between the backups, and
        # an incremental one holds what changed: only the test changes them here.
        cluster._maintenance.stop()
        fill(cluster, count=900)
        cluster["shop"]["orders"].create_index("total")
        for n in range(4):
            info = cluster.backup(folder / f"b{n}", incremental=n > 0)
            states.append((info, contents(cluster)))
            fill(cluster, 1000 * (n + 1), 20)
            cluster["shop"]["orders"].delete_many(F._id == n * 7)
    infos = [info for info, _ in states]
    assert [i.kind for i in infos] == ["full", "incremental", "incremental", "incremental"]
    assert [i.base for i in infos] == [None, *(i.id for i in infos[:3])]
    assert all(i.size < infos[0].size / 2 for i in infos[1:]), [i.size for i in infos]
    assert all(i.encrypted is (kind == "encrypted") for i in infos)
    assert list_backups(folder) == infos
    for n, (info, want) in enumerate(states):
        assert restored(folder / f"b{n}", tmp_path / f"r{n}", kind) == want
        assert verify_backup(info.path) == info
    # A folder of backups stands for the newest one.
    assert restored(folder, tmp_path / "newest", kind) == states[-1][1]


def test_backups_while_others_write(tmp_path: Path) -> None:
    """Every backup holds a state that existed: here, two collections that a
    transaction always changes together."""
    stop = threading.Event()
    errors: list[BaseException] = []

    def both(txn: senorita.Transaction, record: dict[str, int]) -> None:
        txn["shop"]["a"].insert_one(record)
        txn["shop"]["b"].insert_one(record)

    def write(cluster: senorita.Cluster, who: int) -> None:
        try:
            n = 0
            while not stop.is_set():
                # Retried after a conflict, as transactions of several threads
                # must be: the first writes into a new collection create its
                # tree, so they conflict with each other.
                cluster.run_transaction(both, {"_id": who * 1_000_000 + n, "n": n})
                n += 1
        except BaseException as exc:
            errors.append(exc)

    with create(tmp_path / "c") as cluster:
        fill(cluster)
        for name in ("a", "b"):
            cluster["shop"].create_collection(name)
        threads = [threading.Thread(target=write, args=(cluster, i)) for i in range(3)]
        for thread in threads:
            thread.start()
        try:
            for n in range(4):
                cluster.backup(tmp_path / "backups" / f"b{n}", incremental=True)
        finally:
            stop.set()
            for thread in threads:
                thread.join()
    assert errors == []
    seen = 0
    for n in range(4):
        got = restored(tmp_path / "backups" / f"b{n}", tmp_path / f"r{n}")
        assert got["shop.a"] == got["shop.b"]
        for who in range(3):  # and nothing is missing in between
            ids = sorted(i for i in got["shop.a"] if i // 1_000_000 == who)
            assert ids == list(range(who * 1_000_000, who * 1_000_000 + len(ids)))
        assert len(got["shop.a"]) >= seen
        seen = len(got["shop.a"])
    assert seen > 0


def test_where_an_incremental_backup_goes(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        first = cluster.backup(folder / "first", incremental=True)
        assert first.kind == "full"  # there was nothing to build on
        second = cluster.backup(folder / "second", incremental=True)
        assert (second.kind, second.base) == ("incremental", first.id)
        # Only backups in the same folder count.
        assert cluster.backup(tmp_path / "elsewhere" / "x", incremental=True).kind == "full"
        # The full one is too old...
        manifest = folder / "first" / "BACKUP.json"
        text = manifest.read_text(encoding="utf-8")
        facts = json.loads(text)
        facts["created"] = (first.created - dt.timedelta(days=8)).isoformat()
        manifest.write_text(json.dumps(facts), encoding="utf-8")
        third = cluster.backup(folder / "third", incremental=True, full_every=None)
        assert third.base == second.id
        assert cluster.backup(folder / "fourth", incremental=True).kind == "full"
        shutil.rmtree(folder / "fourth")
        manifest.write_text(text, encoding="utf-8")
        # ...or a part of the chain is gone.
        (folder / "second").rename(tmp_path / "second")
        fifth = cluster.backup(folder / "fifth", incremental=True)
        assert fifth.base == first.id
        with pytest.raises(ConfigurationError, match="missing"):
            restore(folder / "third", tmp_path / "r")
        # Names do not matter.
        (tmp_path / "second").rename(folder / "renamed")
        restore(folder / "third", tmp_path / "r")


def change_manifest(backup: Path, change: Callable[[dict[str, Any]], object]) -> None:
    file = backup / "BACKUP.json"
    facts = json.loads(file.read_text(encoding="utf-8"))
    change(facts)
    file.write_text(json.dumps(facts), encoding="utf-8")


def test_nothing_builds_on_a_damaged_backup(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    folder = tmp_path / "backups"

    def next_base(cluster: senorita.Cluster) -> str | None:
        made = cluster.backup(folder / "next", incremental=True)
        shutil.rmtree(made.path)
        return made.base

    with create(tmp_path / "c") as cluster:
        fill(cluster)
        infos = []
        for n in range(3):
            infos.append(cluster.backup(folder / str(n), incremental=n > 0))
            fill(cluster, 1000 * (n + 1), 5)
        assert next_base(cluster) == infos[2].id
        # A manifest in the middle that does not fit the others: the first one is whole.
        good = (folder / "1" / "BACKUP.json").read_bytes()
        change_manifest(folder / "1", lambda facts: facts.update(history="0" * 32))
        assert next_base(cluster) == infos[0].id
        (folder / "1" / "BACKUP.json").write_bytes(good)
        assert next_base(cluster) == infos[2].id
        assert "will build on" not in caplog.text
        # A file that is gone, or that a disk gave back too short.
        file = folder / "1" / "pages.sdb"
        whole = file.read_bytes()
        file.unlink()
        assert next_base(cluster) == infos[0].id
        assert f"on the one in {folder / '2'} any more: {file} is not there" in caplog.text
        file.write_bytes(whole[:-1])
        assert next_base(cluster) == infos[0].id
        (folder / "0" / "data.sdb").unlink()
        assert next_base(cluster) is None


def test_clusters_can_share_a_folder_of_backups(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    want = {}
    for name in ("a", "b"):
        with create(tmp_path / name) as cluster:
            fill(cluster, count=10 if name == "a" else 20)
            assert cluster.backup(folder / f"{name}1", incremental=True).kind == "full"
            fill(cluster, 500, 5)
            assert cluster.backup(folder / f"{name}2", incremental=True).kind == "incremental"
            want[name] = contents(cluster)
    for name in ("a", "b"):
        assert restored(folder / f"{name}2", tmp_path / f"r-{name}") == want[name]


def test_a_restored_cluster_starts_its_own_chain(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        first = cluster.backup(folder / "first")
        second = cluster.backup(folder / "second", incremental=True)
        assert second.base == first.id
    for backup in (first, second):  # a cluster made from the second one remembers the first
        name = backup.path.name
        restore(backup.path, tmp_path / name)
        with create(tmp_path / name) as copy:
            fill(copy, 1000, 5)
            own = copy.backup(folder / f"after {name}", incremental=True)
            assert own.kind == "full" and own.history != first.history


def test_an_older_copy_put_back_by_hand(tmp_path: Path) -> None:
    """Its later backups look like its own, but they are from another future."""
    path, folder = tmp_path / "c", tmp_path / "backups"
    with create(path) as cluster:
        fill(cluster)
        first = cluster.backup(folder / "1")
    shutil.copytree(path, tmp_path / "copy")
    with create(path) as cluster:
        fill(cluster, 1000, 50)
        assert cluster.backup(folder / "2", incremental=True).base == first.id
    shutil.rmtree(path)
    shutil.copytree(tmp_path / "copy", path)
    with create(path) as cluster:
        fill(cluster, 2000, 80)
        third = cluster.backup(folder / "3", incremental=True)
        assert third.base == first.id  # not "2"
        want = contents(cluster)
    assert restored(folder / "3", tmp_path / "r") == want


def test_the_settings_file_comes_along(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path = tmp_path / "c"
    path.mkdir()
    (path / "senorita.toml").write_text('[security]\nencryption = "none"\n', encoding="utf-8")
    with senorita.open_cluster(path, create=True) as cluster:
        info = cluster.backup(tmp_path / "b")
    assert "senorita.toml" in info.files
    restore(tmp_path / "b", tmp_path / "r")
    assert (tmp_path / "r" / "senorita.toml").read_text(encoding="utf-8").startswith("[security]")
    # A damaged one could mean anything. The data is as good as ever.
    copy = tmp_path / "b" / "senorita.toml"
    copy.write_text('[security]\nencryption = "NONE"\n', encoding="utf-8")
    with pytest.raises(CorruptionError, match="delete the file to restore without it"):
        restore(tmp_path / "b", tmp_path / "r2")
    assert not (tmp_path / "r2").exists()
    copy.unlink()
    caplog.clear()
    restore(tmp_path / "b", tmp_path / "r2")
    assert "lost its senorita.toml, so the new cluster has none" in caplog.text
    assert not (tmp_path / "r2" / "senorita.toml").exists()
    # Somebody may also want to give it one.
    change_manifest(tmp_path / "b", lambda facts: facts["files"].pop("senorita.toml"))
    caplog.clear()
    restore(tmp_path / "b", tmp_path / "r3")
    assert "lost its" not in caplog.text
    copy.write_text("# mine", encoding="utf-8")
    restore(tmp_path / "b", tmp_path / "r4")
    assert (tmp_path / "r4" / "senorita.toml").read_text(encoding="utf-8") == "# mine"


def test_the_copy_can_open_with_something_else(tmp_path: Path) -> None:
    other = Encryption("passphrase", passphrase=senorita.generate_key())
    with create(tmp_path / "c", "encrypted") as cluster:
        fill(cluster)
        recovery = cluster.encryption.create_recovery_key()
        cluster.backup(tmp_path / "b", encryption=other)
        want = contents(cluster)
        with pytest.raises(ConfigurationError, match="only opens"):
            cluster.backup(tmp_path / "x", encryption=Encryption("env", recovery_key=recovery))
    with pytest.raises(ConfigurationError, match="is encrypted"):
        restore(tmp_path / "b", tmp_path / "r")
    with pytest.raises(EncryptionKeyError):
        restore(tmp_path / "b", tmp_path / "r", encryption=Encryption("env"))
    assert not (tmp_path / "r").exists()
    restore(tmp_path / "b", tmp_path / "r", encryption=other)
    config = KINDS["plain"][0].with_overrides(encryption="auto")
    with senorita.open_cluster(tmp_path / "r", config=config, encryption=other) as cluster:
        assert contents(cluster) == want
    # Its recovery key is still the original's.
    saved = Encryption("env", recovery_key=recovery)
    restore(tmp_path / "b", tmp_path / "r2", encryption=saved)
    assert contents_of(tmp_path / "r2", "encrypted") == want
    with (
        create(tmp_path / "plain") as plain,
        pytest.raises(senorita.SenoritaError, match="enable"),
    ):
        plain.backup(tmp_path / "y", encryption=other)


def test_a_plain_backup_opens_with_none(tmp_path: Path) -> None:
    """As ``open_cluster()`` takes it."""
    wrong: Any = "my secret"
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        want = contents(cluster)
        cluster.backup(tmp_path / "b")
        for key in ("none", wrong):
            with pytest.raises(ConfigurationError, match=r"must be a senorita\.Encryption") as info:
                cluster.backup(tmp_path / "x", encryption=key)
            assert wrong not in str(info.value)
    verify_backup(tmp_path / "b", drill=True, encryption="none")
    restore(tmp_path / "b", tmp_path / "r", encryption="none")
    assert contents_of(tmp_path / "r") == want
    with pytest.raises(ConfigurationError, match=r"a senorita\.Encryption, or 'none'") as info:
        restore(tmp_path / "b", tmp_path / "r2", encryption=wrong)
    assert wrong not in str(info.value)
    # A folder can hold plain and encrypted ones, so a key too many is no mistake.
    restore(tmp_path / "b", tmp_path / "r3", encryption=KINDS["encrypted"][1])
    assert contents_of(tmp_path / "r3") == want
    with create(tmp_path / "e", "encrypted") as cluster:
        cluster.backup(tmp_path / "be")
    with pytest.raises(ConfigurationError, match="is encrypted"):
        restore(tmp_path / "be", tmp_path / "r2", encryption="none")


# --- what goes wrong while taking one ---------------------------------------------------------


def test_places_that_are_refused(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        with pytest.raises(ConfigurationError, match="inside the cluster"):
            cluster.backup(tmp_path / "c" / "backup")
        (tmp_path / "used").mkdir()
        (tmp_path / "used" / "mine.txt").write_text("mine", encoding="utf-8")
        with pytest.raises(senorita.SenoritaError, match="not empty"):
            cluster.backup(tmp_path / "used")
        assert [p.name for p in (tmp_path / "used").iterdir()] == ["mine.txt"]
        cluster.backup(tmp_path / "b")
        with pytest.raises(senorita.SenoritaError, match="not empty"):
            cluster.backup(tmp_path / "b")
        verify_backup(tmp_path / "b")
    with senorita.open_cluster() as memory, pytest.raises(InvalidOperation, match="in memory"):
        memory.backup(tmp_path / "x")
    with pytest.raises(InvalidOperation, match="closed"):
        cluster.backup(tmp_path / "x")


def test_a_backup_is_not_a_cluster(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        cluster.backup(tmp_path / "b")
    before = {p: p.read_bytes() for p in (tmp_path / "b").rglob("*") if p.is_file()}
    with pytest.raises(ConfigurationError, match=r"is a backup.*senorita\.restore"):
        create(tmp_path / "b")
    assert {p: p.read_bytes() for p in (tmp_path / "b").rglob("*") if p.is_file()} == before


def test_an_interrupted_backup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "backups" / "b"
    with create(tmp_path / "c") as cluster:
        fill(cluster)

        def fail(*_: Any) -> None:
            raise OSError("no more")

        with monkeypatch.context() as patch:
            patch.setattr(backup_module, "_write_manifest", fail)
            with pytest.raises(OSError, match="no more"):
                cluster.backup(target)
            assert not target.exists()  # nothing that could be mistaken for one
            # As if the process had died: nobody cleaned up.
            patch.setattr(backup_module, "_clear", lambda path: None)
            with pytest.raises(OSError, match="no more"):
                cluster.backup(target)
        assert (target / "BACKUP.incomplete").exists()
        assert list_backups(target.parent) == []
        with pytest.raises(ConfigurationError, match="not complete"):
            restore(target, tmp_path / "r")
        with pytest.raises(ConfigurationError, match="is a backup"):
            create(target)
        # Only the files of the backup go. One that somebody has put there stays.
        other = shutil.copytree(target, tmp_path / "other")
        (other / "mine.txt").write_text("mine", encoding="utf-8")
        with pytest.raises(senorita.SenoritaError, match="not empty"):
            cluster.backup(other)
        assert [p.name for p in other.iterdir()] == ["mine.txt"]
        cluster.backup(target)  # the next attempt starts over
        want = contents(cluster)
    assert restored(target, tmp_path / "r") == want


def test_a_backup_that_was_completed_but_for_its_marker(tmp_path: Path) -> None:
    """The program ended in that moment. It is a whole backup, and nobody deletes it."""
    folder = tmp_path / "backups"
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        info = cluster.backup(folder / "b")
        (folder / "b" / "BACKUP.incomplete").touch()
        long_ago = time.time() - 2 * 86400
        os.utime(folder / "b" / "BACKUP.incomplete", (long_ago, long_ago))
        with pytest.raises(senorita.SenoritaError, match="not empty"):
            cluster.backup(folder / "b")
    assert prune_backups(folder) == []
    assert verify_backup(folder / "b", drill=True) == info


def test_one_backup_at_a_time(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        with cluster._backing_up, pytest.raises(InvalidOperation, match="is running"):
            cluster.backup(tmp_path / "b")
        cluster.backup(tmp_path / "b")


def test_a_damaged_cluster_is_not_backed_up(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
    damage(path, next(page for page, (_, tree) in pages(path).items() if tree == RECORDS))
    with create(path) as cluster:
        with pytest.raises(CorruptionError, match="was given up"):
            cluster.backup(tmp_path / "b")
        assert cluster.health()["cause"] == "damage"
        assert not (tmp_path / "b").exists()
        (tmp_path / "mine").mkdir()
        with pytest.raises(CorruptionError, match="was given up"):
            cluster.backup(tmp_path / "mine")
    assert list((tmp_path / "mine").iterdir()) == []  # a folder that was there stays


def test_a_cluster_that_cannot_be_written_to_can_be_backed_up(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        want = contents(cluster)
        cluster._maintenance.stop()  # it would find room on the disk
        cluster._health._enter("disk full", "a test")
        cluster.backup(tmp_path / "b")
        assert "could not note the backup" in caplog.text
    assert restored(tmp_path / "b", tmp_path / "r") == want


# --- what goes wrong while restoring ----------------------------------------------------------


def test_damaged_backups(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        cluster.backup(folder / "1")
        fill(cluster, 1000, 30)
        last = cluster.backup(folder / "2", incremental=True)
        want = contents(cluster)
    assert verify_backup(folder / "2", drill=True) == last
    files = [p for p in folder.rglob("*") if p.is_file()]
    assert {p.name for p in files} >= {"data.sdb", "pages.sdb", "BACKUP.json"}
    for file in files:
        good = file.read_bytes()
        if file.name == "BACKUP.json":
            file.write_bytes(good[: len(good) // 2])
        else:
            bad = bytearray(good)
            bad[len(bad) // 2] ^= 1
            file.write_bytes(bad)
        with pytest.raises(senorita.SenoritaError):
            verify_backup(folder / "2")
        file.unlink()
        with pytest.raises(senorita.SenoritaError):
            verify_backup(folder / "2")
        file.write_bytes(good)
    verify_backup(folder / "2")
    assert restored(folder / "2", tmp_path / "r") == want


def test_a_copy_without_empty_folders_restores(tmp_path: Path) -> None:
    """Storage for objects, git and many archives keep files only."""
    folder = tmp_path / "backups"
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        cluster.backup(folder / "1")
        fill(cluster, 1000, 30)
        info = cluster.backup(folder / "2", incremental=True)
        want = contents(cluster)
    assert not any(name.startswith("wal/") for name in info.files)
    assert [path.name for path in folder.rglob("*") if path.is_dir()] == ["1", "2"]
    assert restored(folder / "2", tmp_path / "r1") == want
    (folder / "2" / "wal").mkdir()  # as development builds left it
    assert restored(folder / "2", tmp_path / "r2") == want


@pytest.mark.parametrize("name", ["1/data.sdb", "2/pages.sdb"])
def test_restoring_names_what_is_lost(tmp_path: Path, name: str) -> None:
    folder = tmp_path / "backups"
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        cluster.backup(folder / "1")
        fill(cluster, 1000, 30)
        cluster.backup(folder / "2", incremental=True)
    lost = folder / name
    lost.write_bytes(lost.read_bytes()[:-1])
    for _ in range(2):
        with pytest.raises(CorruptionError, match=re.escape(f"{lost} is not there, or not as")):
            restore(folder / "2", tmp_path / "r")
        assert not (tmp_path / "r").exists()
        lost.unlink(missing_ok=True)


def test_a_damaged_page_in_a_backup_never_becomes_a_cluster(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        cluster.backup(tmp_path / "b")
    data, empty = tmp_path / "b" / "data.sdb", tmp_path / "empty"
    empty.mkdir()
    good = data.read_bytes()
    for page in range(2, len(good) // PAGE, 9):
        bad = bytearray(good)
        bad[page * PAGE + 700] ^= 1
        data.write_bytes(bad)
        with pytest.raises(CorruptionError):
            restore(tmp_path / "b", tmp_path / "r")
        assert not (tmp_path / "r").exists()
        with pytest.raises(CorruptionError):
            restore(tmp_path / "b", empty)
        assert list(empty.iterdir()) == []


def test_a_drill_finds_what_the_manifest_does_not_know(tmp_path: Path) -> None:
    """As if the page was damaged before its file was looked at."""
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        cluster.backup(tmp_path / "b")
    damage(tmp_path / "b", 2)
    data = backup_module._describe(tmp_path / "b" / "data.sdb")
    change_manifest(tmp_path / "b", lambda facts: facts["files"].update({"data.sdb": data}))
    verify_backup(tmp_path / "b")
    with pytest.raises(CorruptionError):
        verify_backup(tmp_path / "b", drill=True)


def test_a_damaged_manifest_does_not_get_in_the_way_of_others(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    folder = tmp_path / "backups"
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        infos = [cluster.backup(folder / str(n)) for n in range(3)]
        (folder / "1" / "BACKUP.json").write_text("{}", encoding="utf-8")
        (folder / "2" / "BACKUP.json").write_text('{"format": 99}', encoding="utf-8")
        assert list_backups(folder) == infos[:1]
        assert "is damaged" in caplog.text and "newer Senorita (backup format 99;" in caplog.text
        assert cluster.backup(folder / "4", incremental=True).base == infos[0].id
    with pytest.raises(CorruptionError, match="is damaged"):
        restore(folder / "1", tmp_path / "r")
    with pytest.raises(
        IncompatibleFormatError, match=r"backup format 99; this build reads format 1"
    ):
        restore(folder / "2", tmp_path / "r")


@pytest.mark.parametrize("format", ['"MARKER"', "null", "1.0", "true", "[1]"])
def test_a_manifest_without_a_format_number_is_damaged(tmp_path: Path, format: str) -> None:
    (tmp_path / "BACKUP.json").write_text(f'{{"format": {format}}}', encoding="utf-8")
    with pytest.raises(CorruptionError, match="is damaged") as caught:
        restore(tmp_path, tmp_path / "r")
    assert "MARKER" not in str(caught.value)


#: What no manifest says: the key, and values for it.
WRONG: dict[str, list[Any]] = {
    "id": [None, 5, ["x"]],
    "kind": ["incremental", "other", None],
    "created": [5, "yesterday", "2026-12-20T10:15:00", "0001-01-01T00:00:00+05:30", None],
    "base": ["x", 5],
    "last_time": [-1, 1.5, True, "5", 10**30, None],
    "last_ts": [-1, 1.5, True, "5", None],
    "encrypted": [0, "no", None],
    "history": ["../x", "a/b", "a\\b", "C:", "..", "", 5, None],
    "from": [-1, "5", None],
    "to": [-1, "5", None],
    "page_size": [-1, "5", None],
    "files": [[], "x", None],
}
#: Whoever opened one of these would leave the backup, or tell another machine who
#: they are.
NAMES = [
    "../x",
    "..",
    ".",
    "",
    "/x",
    "C:x",
    "C:/x",
    "a//x",
    "a/../x",
    "a\\x",
    "//server/x/y",
    "x:y",
]


@pytest.mark.parametrize("key", list(WRONG))
def test_manifests_that_make_no_sense(tmp_path: Path, key: str) -> None:
    folder = tmp_path / "backups"
    fake(folder, 1, NOON, None)
    fake(folder, 2, NOON, None)
    for value in WRONG[key]:
        change_manifest(folder / "b0002", lambda facts, value=value: facts.update({key: value}))
        # None of them stops who looks for others.
        assert [backup.id for backup in list_backups(folder)] == ["h-1"], value
        with pytest.raises(CorruptionError, match="is damaged"):
            verify_backup(folder / "b0002")
    change_manifest(folder / "b0002", lambda facts: facts.pop(key))
    with pytest.raises(CorruptionError, match="is damaged"):
        verify_backup(folder / "b0002")


def test_files_that_are_not_in_the_backup(tmp_path: Path) -> None:
    fake(tmp_path, 1, NOON, None)
    good = {"size": 1, "sha256": "x"}
    for name in NAMES:
        change_manifest(
            tmp_path / "b0001", lambda facts, name=name: facts.update(files={name: good})
        )
        with pytest.raises(CorruptionError, match="the manifest of the backup"):
            verify_backup(tmp_path / "b0001")
    for wrong in ({"size": -1}, {"size": "1"}, {"sha256": 5}, {"size": None}):
        files = {"x": good | wrong}
        change_manifest(tmp_path / "b0001", lambda facts, files=files: facts.update(files=files))
        with pytest.raises(CorruptionError, match="the manifest of the backup"):
            verify_backup(tmp_path / "b0001")
    change_manifest(tmp_path / "b0001", lambda facts: facts.update(files={"wal/0.x-1": good}))
    with pytest.raises(CorruptionError, match=r"lost its file wal/0\.x-1"):
        verify_backup(tmp_path / "b0001")


def test_targets_that_are_refused(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        cluster.backup(tmp_path / "b")
        want = contents(cluster)
    with pytest.raises(ConfigurationError, match="not an empty folder"):
        restore(tmp_path / "b", tmp_path / "c")
    assert contents_of(tmp_path / "c") == want
    (tmp_path / "file").write_text("x", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="not an empty folder"):
        restore(tmp_path / "b", tmp_path / "file")
    (tmp_path / "empty").mkdir()
    assert restored(tmp_path / "b", tmp_path / "empty") == want
    with pytest.raises(ConfigurationError, match="no backup in"):
        restore(tmp_path / "nothing", tmp_path / "r")
    assert list_backups(tmp_path / "nothing") == []


# --- going back to a moment -------------------------------------------------------------------


@both_kinds
def test_every_moment_can_be_restored(tmp_path: Path, kind: str) -> None:
    folder, archive = tmp_path / "backups", tmp_path / "archive"
    states: list[tuple[int, dt.datetime, Contents]] = []
    with create(tmp_path / "c", kind, wal_archive=str(archive)) as cluster:
        coll = cluster["shop"]["orders"]
        coll.create_index("n")
        for n in range(24):
            coll.insert_one({"_id": n, "n": n % 3, "text": "x" * 3000})
            coll.update_many({"n": 1}, {"$inc": {"n": 1}})
            if n % 4 == 0:
                coll.delete_one({"_id": n // 2})
            stats = cluster._engine.stats()  # type: ignore[attr-defined]
            when = dt.datetime.fromtimestamp(0, dt.UTC) + dt.timedelta(
                microseconds=stats["last_commit_time"]
            )
            states.append((stats["last_ts"], when, contents(cluster)))
            time.sleep(0.002)  # so that no two happen at the same time
            if n in (8, 16):
                cluster.backup(folder / f"b{n}", incremental=True)
    for n in (8, 9, 13, 16, 17, 23):
        ts, when, want = states[n]
        local = when.astimezone(dt.timezone(dt.timedelta(hours=5, minutes=30)))
        result = restore(
            folder,
            tmp_path / f"time-{n}",
            archive=archive,
            until=local.isoformat(),
            encryption=KINDS[kind][1],
        )
        assert (result.last_commit, result.last_ts) == (when, ts)
        assert result.reached is (n != 23)  # nothing came after that one
        assert contents_of(tmp_path / f"time-{n}", kind) == want
        by_number = restore(
            folder / "b8",
            tmp_path / f"ts-{n}",
            archive=archive,
            until=ts,
            encryption=KINDS[kind][1],
        )
        assert by_number.last_ts == ts and by_number.reached
        assert contents_of(tmp_path / f"ts-{n}", kind) == want
    # Without a moment: everything.
    assert restored(folder, tmp_path / "all", kind, archive=archive) == states[-1][2]
    with pytest.raises(ConfigurationError, match="the oldest one is from"):
        restore(folder, tmp_path / "r", archive=archive, until=states[5][1])


def test_the_moment_of_a_backup(tmp_path: Path) -> None:
    """That one is the one to use, and it needs no log."""
    folder = tmp_path / "backups"
    infos = []
    with create(tmp_path / "c") as cluster:
        for n in range(3):
            fill(cluster, 1000 * n, 5)
            infos.append(cluster.backup(folder / str(n)))
    for n, until in enumerate((infos[1].last_ts, infos[1].last_commit)):
        result = restore(folder, tmp_path / f"r{n}", until=until)
        assert result.backups == [infos[1].path]
        assert result.last_ts == infos[1].last_ts


def test_the_log_may_end_before_the_moment(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        cluster.backup(tmp_path / "b")
        want = contents(cluster)
        fill(cluster, 1000, 5)  # nothing says that these exist
    later = dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)
    result = restore(tmp_path / "b", tmp_path / "r", until=later)
    assert not result.reached and result.last_commit is not None
    assert "the log ends before the moment" in caplog.text
    assert contents_of(tmp_path / "r") == want


def test_moments_that_make_no_sense(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        cluster.backup(tmp_path / "b")
    wrong: list[tuple[Any, str]] = [
        ("yesterday", "must be a time such as"),
        ("2026-12-20", "needs a time zone"),
        (dt.datetime(2026, 12, 20), "needs a time zone"),
        (3.5, "until must be"),
        (True, "until must be"),
    ]
    for until, message in wrong:
        with pytest.raises(ValidationError, match=message):
            restore(tmp_path / "b", tmp_path / "r", until=until)
    with pytest.raises(ConfigurationError, match="has no log of the cluster"):
        restore(tmp_path / "b", tmp_path / "r", archive=tmp_path)
    for before in (dt.datetime(2020, 1, 1, tzinfo=dt.UTC), "1950-01-01T00:00:00Z", 0, -5, -(2**70)):
        with pytest.raises(senorita.SenoritaError, match="use an older one"):
            restore(tmp_path / "b", tmp_path / "r", until=before)
        assert not (tmp_path / "r").exists()
    (tmp_path / "backups").mkdir()
    (tmp_path / "b").rename(tmp_path / "backups" / "b")
    with pytest.raises(ConfigurationError, match="is newer than the moment"):
        restore(tmp_path / "backups", tmp_path / "r", until=-5)
    # Nothing was ever so late: the result is as new as possible.
    for n, after in enumerate((2**63, 2**64, 2**70, "9999-12-31T23:59:59Z")):
        assert not restore(tmp_path / "backups", tmp_path / f"r{n}", until=after).reached


def test_what_the_archive_missed_gets_there_later(tmp_path: Path) -> None:
    path, archive = tmp_path / "c", tmp_path / "archive"
    settings = {"wal_archive": str(archive), "checkpoint_wal_size": "1MiB"}
    with create(path, **settings) as cluster:
        fill(cluster)
        cluster.backup(tmp_path / "b")
        history = cluster._engine.stats()["history"]  # type: ignore[attr-defined]
    shutil.move(archive, tmp_path / "away")
    archive.write_text("a file in its place", encoding="utf-8")
    with create(path, **settings) as cluster:
        for n in range(12):
            fill(cluster, 1000 * (n + 1), 200)  # more than a segment, and checkpoints
        wait_for(lambda: cluster.health()["archive_error"])
        health = cluster.health()
        assert health["status"] == "degraded" and not health["read_only"]
        archive.unlink()
        shutil.move(tmp_path / "away", archive)
        wait_for(lambda: not cluster.health()["archive_error"])
        want = contents(cluster)
    assert [p.name for p in archive.iterdir()] == [history]
    assert restored(tmp_path / "b", tmp_path / "r", archive=archive) == want


def test_programs_that_run_only_briefly_are_archived(tmp_path: Path) -> None:
    settings = {"wal_archive": str(tmp_path / "archive")}
    with create(tmp_path / "c", **settings) as cluster:
        fill(cluster)
        cluster.backup(tmp_path / "b")
    for n in range(5):
        with create(tmp_path / "c", **settings) as cluster:
            fill(cluster, 1000 * (n + 1), 5)
            want = contents(cluster)
    assert restored(tmp_path / "b", tmp_path / "r", archive=tmp_path / "archive") == want


def test_the_archive_must_not_be_in_the_cluster(tmp_path: Path) -> None:
    for folder in ("c", "c/archive"):
        with pytest.raises(ConfigurationError, match="wal_archive must not be inside"):
            create(tmp_path / "c", wal_archive=str(tmp_path / folder))
    assert not (tmp_path / "c").exists()


def test_notes_about_the_archive(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path, small = tmp_path / "c", {"wal_segment_size": "128KiB"}
    settings = {"wal_archive": str(tmp_path / "archive"), **small}
    with create(path, **settings) as cluster:
        fill(cluster)
    shutil.copytree(path, tmp_path / "copy")
    # Without it, for a few segments: a checkpoint deletes those before the
    # one that it starts from.
    with create(path, **small) as cluster:
        for n in range(10):
            fill(cluster, 1000 * (n + 1), 300)
            cluster._engine.checkpoint()  # type: ignore[attr-defined]
    caplog.clear()
    with create(path, **settings) as cluster:
        fill(cluster, 50_000, 5)
    assert "log is missing in the archive" in caplog.text
    # And an older copy, whose log does not fit what the archive has.
    shutil.rmtree(path)
    shutil.copytree(tmp_path / "copy", path)
    caplog.clear()
    create(path, **settings).close()
    assert "an older copy of the cluster's files was put back" in caplog.text
    assert len(list((tmp_path / "archive").iterdir())) == 2


# --- pruning ----------------------------------------------------------------------------------


def fake(folder: Path, n: int, created: dt.datetime, base: int | None, history: str = "h") -> None:
    path = folder / f"b{n:04}"
    path.mkdir(parents=True)
    facts = {
        "format": 1,
        "id": f"{history}-{n}",
        "kind": "full" if base is None else "incremental",
        "created": created.isoformat(),
        "base": None if base is None else f"{history}-{base}",
        "last_time": 0,
        "last_ts": n,
        "encrypted": False,
        "files": {},
        "history": history,
        "from": n * 100,
        "to": n * 100 + 50,
        "page_size": 4096,
    }
    (path / "BACKUP.json").write_text(json.dumps(facts), encoding="utf-8")


def names(folder: Path) -> list[str]:
    return sorted(p.name for p in folder.iterdir())


NOON = dt.datetime(2026, 12, 15, 12).astimezone()


def test_the_rules_for_keeping(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    for n in range(400):
        fake(folder, n, NOON - dt.timedelta(days=399 - n), None)
    would_go = prune_backups(folder, dry_run=True)
    assert len(names(folder)) == 400
    assert sorted(prune_backups(folder)) == sorted(would_go)
    days = {399 - int(name[1:]) for name in names(folder)}  # days ago
    assert days >= set(range(7))
    kept = {(NOON - dt.timedelta(days=d)).date() for d in days}
    assert len({(d.year, d.month) for d in kept}) == 12
    assert len({d.isocalendar()[:2] for d in kept}) >= 4
    assert len(kept) <= 7 + 4 + 12
    assert dt.date(2026, 11, 30) in kept  # the newest one of its month
    assert prune_backups(folder) == []  # nothing more the second time
    assert len(prune_backups(folder, daily=0, weekly=0, monthly=0)) == len(kept) - 1
    assert names(folder) == ["b0399"]  # the newest one always stays


def test_what_others_build_on_stays(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    for n in range(20):  # a full one on days 0 and 10; the others build on the day before
        fake(folder, n, NOON + dt.timedelta(days=n), None if n % 10 == 0 else n - 1)
    gone = prune_backups(folder, daily=1, weekly=0, monthly=0)
    assert names(folder) == [f"b{n:04}" for n in range(10, 20)]
    # Those that build on others go first: if this is interrupted, the rest is whole.
    assert [p.name for p in gone] == [f"b{n:04}" for n in reversed(range(10))]


def test_backups_that_build_on_themselves(tmp_path: Path) -> None:
    """By a damaged manifest. Following them must come to an end."""
    for n, base in ((1, 1), (2, 3), (3, 2)):
        fake(tmp_path, n, NOON, base)
    for n in (1, 2, 3):
        with pytest.raises(CorruptionError, match="says that it builds on itself"):
            verify_backup(tmp_path / f"b{n:04}")
    assert prune_backups(tmp_path, daily=1, weekly=0, monthly=0) == [tmp_path / "b0001"]


@given(
    hours=st.lists(st.integers(0, 24 * 90), min_size=1, max_size=25, unique=True),
    chain=st.integers(1, 6),
    daily=st.integers(0, 5),
    weekly=st.integers(0, 3),
    monthly=st.integers(0, 2),
)
def test_pruning_never_breaks_a_chain(
    tmp_path_factory: pytest.TempPathFactory,
    hours: list[int],
    chain: int,
    daily: int,
    weekly: int,
    monthly: int,
) -> None:
    folder = tmp_path_factory.mktemp("prune") / "backups"
    times = [NOON + dt.timedelta(hours=h) for h in sorted(hours)]
    for n, created in enumerate(times):
        fake(folder, n, created, None if n % chain == 0 else n - 1)
    prune_backups(folder, daily=daily, weekly=weekly, monthly=monthly)
    left = {b.id: b for b in list_backups(folder)}
    assert f"h-{len(times) - 1}" in left
    assert all(b.base is None or b.base in left for b in left.values())
    recent = sorted({t.astimezone().date() for t in times}, reverse=True)[:daily]
    for day in recent:  # the last one of each day
        last = max(n for n, t in enumerate(times) if t.astimezone().date() == day)
        assert f"h-{last}" in left


def test_clusters_are_pruned_one_by_one(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    for n in range(5):
        fake(folder, n, NOON + dt.timedelta(days=n), None, "one")
        fake(folder, n + 100, NOON - dt.timedelta(days=200 - n), None, "two")
    prune_backups(folder, daily=1, weekly=0, monthly=0)
    assert names(folder) == ["b0004", "b0104"]


def test_the_archive_is_trimmed_too(tmp_path: Path) -> None:
    folder, archive = tmp_path / "backups", tmp_path / "archive"
    settings = {"wal_archive": str(archive), "wal_segment_size": "128KiB"}
    with create(tmp_path / "c", **settings) as cluster:
        for n in range(4):
            for k in range(4):
                fill(cluster, 10_000 * n + 1000 * k, 200)
            cluster.backup(folder / f"b{n}")
        fill(cluster, 90_000, 200)
        want = contents(cluster)
    (logs,) = archive.iterdir()
    before = names(logs)
    gone = prune_backups(folder, daily=1, weekly=0, monthly=0, archive=archive)
    after = names(logs)
    assert names(folder) == ["b3"]
    assert 0 < len(after) < len(before) and after == before[-len(after) :]
    assert {p.name for p in gone if p.parent == logs} == set(before) - set(after)
    assert restored(folder, tmp_path / "r", archive=archive) == want


def test_leftovers_go_after_a_day(tmp_path: Path) -> None:
    folder = tmp_path / "backups"
    fake(folder, 1, NOON, None)
    for name in ("fresh", "old"):
        (folder / name).mkdir()
        (folder / name / "BACKUP.incomplete").touch()
    (folder / "other").mkdir()  # not a backup at all
    long_ago = time.time() - 2 * 86400
    os.utime(folder / "old" / "BACKUP.incomplete", (long_ago, long_ago))
    assert prune_backups(folder) == [folder / "old"]
    assert names(folder) == ["b0001", "fresh", "other"]
    assert prune_backups(tmp_path / "nothing") == []
    with pytest.raises(ValidationError, match="daily"):
        prune_backups(folder, daily=-1)


def test_one_that_cannot_be_deleted(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="senorita")
    folder = tmp_path / "backups"
    long_ago = time.time() - 2 * 86400
    for n in range(5):
        fake(folder, n, NOON + dt.timedelta(days=n), None)
        (folder / f"b{n:04}" / "data.sdb").write_bytes(b"x")
        os.utime(folder / f"b{n:04}" / "BACKUP.json", (long_ago, long_ago))
    with (folder / "b0002" / "data.sdb").open("rb"), pytest.raises(PermissionError):
        prune_backups(folder, daily=1, weekly=0, monthly=0)  # somebody reads it
    assert names(folder) == ["b0002", "b0004"]  # the others went
    assert "deleted 3 old backups" in caplog.text
    # What is left of it is no backup any more, and goes the next time.
    assert [backup.id for backup in list_backups(folder)] == ["h-4"]
    with pytest.raises(ConfigurationError, match="is not complete"):
        restore(folder / "b0002", tmp_path / "r")
    assert prune_backups(folder) == [folder / "b0002"]
    assert names(folder) == ["b0004"]


@contextmanager
def held(path: Path, seconds: float | None = None) -> Iterator[None]:
    """Somebody has ``path`` open, for so long or all the time, and nobody else can
    open, rename or delete it: what a virus scanner does, and Windows itself during a
    rename."""
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.restype = ctypes.c_void_p
    read, existing = 0x80000000, 3
    handle = kernel.CreateFileW(str(path), read, 0, None, existing, 0, None)
    assert handle not in (None, ctypes.c_void_p(-1).value), ctypes.WinError(ctypes.get_last_error())
    done = threading.Event()
    release = threading.Thread(
        target=lambda: (done.wait(seconds), kernel.CloseHandle(ctypes.c_void_p(handle)))
    )
    release.start()
    try:
        yield
    finally:
        if seconds is None:
            done.set()
        release.join()


def test_a_file_that_is_held_for_a_moment(tmp_path: Path) -> None:
    """``list_backups()`` failed on GitHub because the maintenance thread was just
    putting the manifest of a new backup in its place."""
    folder = tmp_path / "backups"
    fake(folder, 0, NOON, None)
    manifest = folder / "b0000" / "BACKUP.json"
    with held(manifest, 0.05):
        with pytest.raises(PermissionError):
            manifest.read_bytes()
        assert [backup.id for backup in list_backups(folder)] == ["h-0"]
    with create(tmp_path / "c") as cluster:
        cluster["shop"]["a"].insert_one({"_id": 1})
        exported = tmp_path / "a.ndjson"
        cluster["shop"]["a"].export_ndjson(exported)
        with held(exported, 0.05):
            assert cluster["shop"]["a"].export_ndjson(exported) == 1
    with held(manifest, 0.05):
        backup_module._delete_backup(folder / "b0000")
    assert names(folder) == []


def test_one_that_is_held_for_long(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    waited: list[float] = []
    monkeypatch.setattr(files, "time", SimpleNamespace(sleep=waited.append))
    folder = tmp_path / "backups"
    fake(folder, 0, NOON, None)
    with held(folder / "b0000" / "BACKUP.json"), pytest.raises(PermissionError):
        list_backups(folder)
    assert 0.6 < sum(waited) < 0.7


def test_the_log_that_an_archive_still_gets(tmp_path: Path) -> None:
    """The cluster keeps it until then, so it counts as there."""
    assert backup_module.archive_reaches(tmp_path, 500, upto=500)
    assert not backup_module.archive_reaches(tmp_path, 499, upto=500)
    assert not backup_module.archive_reaches(tmp_path, 500)


def test_files_that_somebody_else_deletes(tmp_path: Path) -> None:
    """Two programs may look after the same folder."""
    assert backup_module._segment(tmp_path / "gone.wal") is None
    assert not backup_module._is_given_up(tmp_path / "gone")


# --- what the logs say ------------------------------------------------------------------------


def test_backups_are_logged(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="senorita")
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        info = cluster.backup(tmp_path / "b")
    restore(tmp_path / "b", tmp_path / "r")
    events: dict[str, Any] = {}
    for record in caplog.records:
        facts = record.senorita  # type: ignore[attr-defined]
        events[facts["event"]] = facts
    assert events["backup"]["bytes"] == info.size and events["backup"]["kind"] == "full"
    assert events["restore"]["path"] == str(tmp_path / "r")
