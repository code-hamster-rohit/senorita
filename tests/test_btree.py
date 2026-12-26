"""The durable btree engine through the public API."""

from __future__ import annotations

import os
import random
import subprocess
import sys
import time
from pathlib import Path

import pytest

import senorita
from senorita import F, _core
from senorita._client import cluster as cluster_module

from .conftest import DISK_CONFIG, ENCRYPTED_CONFIG


def open_disk(path: Path, *, create: bool = False, encrypted: bool = False) -> senorita.Cluster:
    config = ENCRYPTED_CONFIG if encrypted else DISK_CONFIG
    return senorita.open_cluster(path, create=create, config=config)


@pytest.mark.parametrize("encrypted", [False, True])
def test_data_survives_close_and_reopen(tmp_path: Path, encrypted: bool) -> None:
    path = tmp_path / "c"
    with open_disk(path, create=True, encrypted=encrypted) as cluster:
        products = cluster["shop"]["products"]
        products.insert_many(
            [{"_id": i, "name": f"p{i}", "tags": ["x"] * (i % 3)} for i in range(500)]
        )
        products.update_many(F._id < 10, {"$set": {"sale": True}})
        products.delete_one({"_id": 499})
        cluster["crm"].create_collection("leads")
    with open_disk(path, encrypted=encrypted) as cluster:
        assert cluster.list_databases() == ["crm", "shop"]
        assert cluster["crm"].list_collections() == ["leads"]
        products = cluster["shop"]["products"]
        assert products.count() == 499
        assert products.count({"sale": True}) == 10
        assert products.find_one({"_id": 250}) == {"_id": 250, "name": "p250", "tags": ["x"]}
        assert cluster.check()["ok"]


def test_big_records_and_many_collections(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with open_disk(path, create=True) as cluster:
        for i in range(30):
            cluster["db"][f"c{i}"].insert_one({"_id": 1, "blob": bytes([i]) * 50_000})
        cluster["db"]["c3"].drop()
    with open_disk(path) as cluster:
        assert len(cluster["db"].list_collections()) == 29
        assert cluster["db"]["c7"].find_one({})["blob"] == bytes([7]) * 50_000  # type: ignore[index]
        assert cluster["db"]["c3"].count() == 0


def test_create_and_open_rules(tmp_path: Path) -> None:
    with pytest.raises(senorita.ConfigurationError, match="create=True"):
        senorita.open_cluster(tmp_path / "missing")
    busy = tmp_path / "busy"
    busy.mkdir()
    (busy / "notes.txt").write_text("mine", encoding="utf-8")
    with pytest.raises(senorita.ConfigurationError, match="not an empty directory"):
        senorita.open_cluster(busy, create=True)
    assert sorted(p.name for p in busy.iterdir()) == ["notes.txt"]  # untouched
    odd = tmp_path / "odd"
    (odd / "wal").mkdir(parents=True)
    with pytest.raises(senorita.ConfigurationError, match="not an empty directory"):
        senorita.open_cluster(odd, create=True)

    path = tmp_path / "c"
    open_disk(path, create=True).close()
    with open_disk(path, create=True) as cluster:  # create=True opens an existing cluster
        assert cluster.list_databases() == []


def test_a_cluster_whose_data_file_is_missing(tmp_path: Path) -> None:
    """The log can hold all there is: no new cluster takes its place."""
    path = tmp_path / "c"
    with open_disk(path, create=True) as cluster:
        cluster["db"]["c"].insert_many([{"_id": n} for n in range(100)])
    (path / "data.sdb").unlink()
    log = {file.name: file.read_bytes() for file in (path / "wal").iterdir()}
    for create in (False, True):
        with pytest.raises(senorita.CorruptionError, match=r"data file .* is missing.*salvage"):
            open_disk(path, create=create)
        with pytest.raises(senorita.CorruptionError, match=r"data file .* is missing.*salvage"):
            senorita.open(path, create=create, encryption="none")
    assert {file.name: file.read_bytes() for file in (path / "wal").iterdir()} == log
    report = senorita.salvage(path, tmp_path / "new")
    assert report.records == {"db.c": 100}
    # With this file, it is what a crash left of a cluster that was never complete.
    (path / "data.sdb.new").write_bytes(b"")
    with open_disk(path, create=True) as cluster:
        assert cluster.list_databases() == []


def test_second_open_is_locked_out(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cluster_module, "_PATIENCE", 60)  # for other programs, not for this one
    path = tmp_path / "c"
    again = pytest.raises(senorita.ClusterLockedError, match=r"this program has .* open already")
    began = time.monotonic()
    with open_disk(path, create=True), again:
        open_disk(path)
    open_disk(path).close()  # released on close
    assert time.monotonic() - began < 30


def test_a_program_that_is_just_ending(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A server that starts again waits for the one before to let go of the folder."""
    path = tmp_path / "c"
    code = (
        "import sys, time, senorita\n"
        "cluster = senorita.open_cluster(sys.argv[1], create=True, encryption='none')\n"
        "print('open', flush=True)\n"
        "sys.stdin.readline()\n"
        "time.sleep(0.3)\n"
        "cluster.close()\n"
    )
    with subprocess.Popen(
        [sys.executable, "-c", code, str(path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as other:
        assert other.stdout is not None and other.stdin is not None
        assert other.stdout.readline() == "open\n"
        monkeypatch.setattr(cluster_module, "_PATIENCE", 0.1)
        with pytest.raises(senorita.ClusterLockedError, match=r"another program has .* \(pid "):
            open_disk(path)
        monkeypatch.setattr(cluster_module, "_PATIENCE", 60)
        other.stdin.write("\n")
        other.stdin.flush()
        open_disk(path).close()


def test_config_file_in_the_cluster_directory(tmp_path: Path) -> None:
    path = tmp_path / "c"
    path.mkdir()
    (path / "senorita.toml").write_text(
        '[storage]\npage_size = "8KiB"\n[limits]\nmax_nesting_depth = 7\n', encoding="utf-8"
    )
    with senorita.open_cluster(path, create=True, encryption="none") as cluster:
        assert cluster.config.max_nesting_depth == 7
        assert cluster._engine.stats()["page_size"] == 8192  # type: ignore[attr-defined]


def test_cloud_synced_folder_warns(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OneDrive", str(tmp_path))
    with pytest.warns(senorita.CloudSyncWarning, match="cloud"):
        open_disk(tmp_path / "c", create=True).close()


def test_closed_cluster(tmp_path: Path) -> None:
    cluster = open_disk(tmp_path / "c", create=True)
    coll = cluster["a"]["b"]
    coll.insert_one({})
    cluster.close()
    cluster.close()
    with pytest.raises(senorita.InvalidOperation):
        coll.count()


def test_transaction_too_large_for_the_cache(tmp_path: Path) -> None:
    config = DISK_CONFIG.with_overrides(cache_size="256KiB")  # 64 pages
    with senorita.open_cluster(tmp_path / "c", create=True, config=config) as cluster:
        coll = cluster["a"]["b"]
        with pytest.raises(senorita.ResourceLimitExceeded, match="cache"):
            coll.insert_many([{"blob": b"x" * 3000} for _ in range(500)])
        assert coll.count() == 0  # nothing applied
        coll.insert_many([{"blob": b"x" * 3000} for _ in range(20)])
        assert coll.count() == 20


def test_engine_errors_map_to_senorita_exceptions(tmp_path: Path) -> None:
    with (
        open_disk(tmp_path / "c", create=True) as cluster,
        pytest.raises(senorita.ValidationError, match="key"),
    ):
        cluster["a"]["b"].insert_one({"_id": "k" * 5000})  # key over the page limit


def raw_engine(path: Path) -> _core.BTreeEngine:
    return _core.BTreeEngine(
        str(path),
        create=True,
        page_size=4096,
        cache_pages=64,
        wal_segment_size=1 << 20,
        checkpoint_wal_size=1 << 21,
        owner="test",
    )


def test_core_engine_directly(tmp_path: Path) -> None:
    engine = raw_engine(tmp_path / "raw")
    assert engine.commit([(0, 7, b"b", b"2"), (0, 7, b"a", b"1")]) == 1
    assert engine.scan(7) == [(b"a", b"1"), (b"b", b"2")]
    assert engine.scan(7, b"b", None, True) == [(b"b", b"2")]
    assert engine.get(7, b"a") == b"1"
    assert engine.count(7) == 2
    engine.close()
    with pytest.raises(senorita.InvalidOperation):
        engine.get(7, b"a")


def test_core_engine_refuses_what_it_does_not_know(tmp_path: Path) -> None:
    engine = raw_engine(tmp_path / "raw")
    for operation in [
        (9, 7, None, None),
        (0, 7, b"a", None),
        (1, 7, None, None),
        (2, 7, b"", None),
        (3, 7, b"a", b""),
        (4, 7, b"", None),
        (5, 7, [b"a"], None),
        (6, 7, [b"a"], [b""]),
        (6, 7, None, None),
        (7, 7, None, None),
    ]:
        with pytest.raises(ValueError, match="malformed operation"):
            engine.commit([operation])
    with pytest.raises(ValueError, match="one value"):
        engine.commit([(5, 7, [b"a", b"b"], [b""])])
    assert engine.count(7) == 0
    with pytest.raises(ValueError, match='unknown durability "quick"'):
        engine.commit([], durability="quick")
    with pytest.raises(ValueError, match='unknown key provider "paper"'):
        engine.enable_encryption("paper", None, "auto")
    with pytest.raises(ValueError, match='unknown cipher "rot13"'):
        engine.enable_encryption("env", bytes(32), "rot13")
    engine.close()
    with pytest.raises(ValueError, match='unknown point "day"'):
        _core.restore([str(tmp_path / "raw")], str(tmp_path / "new"), end=0, until=("day", 1))
    assert not (tmp_path / "new").exists()


def test_core_engine_snapshots_conflicts_and_vacuum(tmp_path: Path) -> None:
    engine = raw_engine(tmp_path / "raw")
    engine.commit([(0, 7, b"a", b"1"), (0, 7, b"b", b"1")])
    snap, ts = engine.snapshot()
    engine.commit([(0, 7, b"a", b"2"), (1, 7, b"b", None)], read_ts=ts)
    # The snapshot still reads the old state.
    assert engine.scan(7, ts=ts) == [(b"a", b"1"), (b"b", b"1")]
    assert engine.get(7, b"a", ts) == b"1"
    assert engine.get_many(7, [b"a", b"b"], ts) == [b"1", b"1"]
    assert engine.count(7, ts) == 2
    assert engine.scan(7) == [(b"a", b"2")]
    # First committer wins: another batch built on the same snapshot loses.
    with pytest.raises(senorita.WriteConflict, match="retry") as conflict:
        engine.commit([(0, 7, b"a", b"3")], read_ts=ts)
    assert conflict.value.retryable
    stats = engine.stats()
    assert (stats["snapshots"], stats["oldest_snapshot_ts"]) == (1, ts)
    assert stats["last_ts"] == stats["visible_ts"] == ts + 1

    assert engine.release(snap)
    assert not engine.release(snap)
    report = engine.vacuum()
    # The old "a", and both versions of the deleted "b".
    assert (report["removed"], report["abandoned"], report["finished"]) == (3, 0, True)
    with pytest.raises(senorita.InvalidOperation, match="too old"):
        engine.get(7, b"a", ts)
    with pytest.raises(senorita.ValidationError, match="future"):
        engine.get(7, b"a", ts + 5)
    assert engine.scan(7) == [(b"a", b"2")]
    engine.close()
    assert not engine.release(snap)


@pytest.mark.parametrize("version", [1, 2])
def test_clusters_written_by_older_builds_are_refused(tmp_path: Path, version: int) -> None:
    """Format 1 (M1 and M2) stored plain keys, and format 2 (M3) had no room in
    its pages for encryption; this build reads only format 3."""
    path = tmp_path / "c"
    open_disk(path, create=True).close()
    page_size = DISK_CONFIG.page_size
    with (path / "data.sdb").open("r+b") as f:
        for slot in range(2):  # both meta pages
            f.seek(slot * page_size)
            page = bytearray(f.read(page_size))
            page[40:44] = version.to_bytes(4, "little")  # body offset 8: format version
            page[0:4] = _core.crc32c(bytes(page[4:])).to_bytes(4, "little")
            f.seek(slot * page_size)
            f.write(page)
    with pytest.raises(senorita.IncompatibleFormatError, match=r"older Senorita build.*Export"):
        open_disk(path)


WORKER = Path(__file__).with_name("crash_worker.py")


@pytest.mark.parametrize("mode", ["plain", "encrypted"])
def test_killed_processes_never_lose_acknowledged_writes(tmp_path: Path, mode: str) -> None:
    """Kill a writing process at random moments; every acknowledged insert must
    survive, and the store must pass its integrity check every time."""
    rounds = int(os.environ.get("SENORITA_KILL_ROUNDS", "6"))
    path = tmp_path / "c"
    rng = random.Random(1234)
    next_id = 0
    for round_no in range(rounds):
        proc = subprocess.Popen(
            [sys.executable, str(WORKER), str(path), str(next_id), "1", "group", mode],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert proc.stdout is not None
        target = rng.randint(1, 80)
        acked = next_id - 1
        for _ in range(target):
            line = proc.stdout.readline()
            if not line:
                break
            acked = int(line)
        proc.kill()  # TerminateProcess: no cleanup runs
        rest, err = proc.communicate(timeout=30)
        for line in rest.split():
            acked = int(line)  # printed before the kill: also acknowledged
        assert acked >= next_id, f"round {round_no}: the worker never wrote ({err[-500:]})"

        with open_disk(path, encrypted=mode != "plain") as cluster:
            assert cluster.check()["ok"]
            records = cluster["crash"]["records"]
            ids = [d["_id"] for d in records.find(projection={"_id": 1})]
            assert ids[: acked + 1] == list(range(acked + 1)), f"round {round_no}"
            assert len(ids) <= acked + 2  # at most the one write in flight
            next_id = len(ids)


@pytest.mark.parametrize(
    ("durability", "mode"),
    [
        ("group", "plain"),
        ("relaxed", "plain"),
        ("relaxed", "encrypted"),
        ("group", "rotating"),
        ("group", "compacting"),
    ],
)
def test_killed_processes_with_concurrent_writers_never_lose_acknowledged_writes(
    tmp_path: Path, durability: str, mode: str
) -> None:
    """Four threads commit at once: with group commit they share log syncs,
    relaxed ones don't wait for a sync at all. A kill at a random moment must
    lose no acknowledged write either way: a relaxed commit returns only once
    its record is in the operating system's file cache, which outlives the
    process (only a power loss could take it). "rotating": meanwhile, the data
    key changes again and again. "compacting": the file gets smaller."""
    rounds = int(os.environ.get("SENORITA_KILL_ROUNDS", "6"))
    threads = 4
    path = tmp_path / "c"
    rng = random.Random(4321)
    for round_no in range(rounds):
        first = round_no * 1_000_000  # each round its own ids
        proc = subprocess.Popen(
            [sys.executable, str(WORKER), str(path), str(first), str(threads), durability, mode],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert proc.stdout is not None
        acked: set[int] = set()
        for _ in range(rng.randint(1, 160)):
            line = proc.stdout.readline()
            if not line:
                break
            acked.add(int(line))
        proc.kill()
        rest, err = proc.communicate(timeout=30)
        acked.update(int(line) for line in rest.split())
        assert acked, f"round {round_no}: the worker never wrote ({err[-500:]})"

        with open_disk(path, encrypted=mode in ("encrypted", "rotating")) as cluster:
            assert cluster.check(deep=True)["ok"]
            records = cluster["crash"]["records"]
            found = records.find(F._id >= first, projection={"_id": 1})
            present = {d["_id"] for d in found}
            lost = sorted(acked - present)
            assert not lost, f"round {round_no}: acknowledged writes lost: {lost[:5]}"
            # At most one write in flight per thread was durable but not printed.
            assert len(present) <= len(acked) + threads, f"round {round_no}"


def test_relaxed_durability(tmp_path: Path) -> None:
    path = tmp_path / "c"
    config = DISK_CONFIG.with_overrides(durability="relaxed", sync_interval="20ms")
    with senorita.open_cluster(path, create=True, config=config) as cluster:
        coll = cluster["db"]["c"]
        before = cluster._engine.stats()  # type: ignore[attr-defined]
        for i in range(50):
            coll.insert_one({"_id": i})
        assert coll.count() == 50  # visible as soon as each insert returns
        after = cluster._engine.stats()  # type: ignore[attr-defined]
        # Commits don't wait for syncs: the background flusher syncs them.
        commits = after["commits"] - before["commits"]
        assert after["wal_syncs"] - before["wal_syncs"] < commits
    with open_disk(path) as cluster:  # closing synced everything
        assert cluster["db"]["c"].count() == 50
