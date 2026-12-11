"""The durable btree engine through the public API."""

from __future__ import annotations

import os
import random
import subprocess
import sys
from pathlib import Path

import pytest

import senorita
from senorita import _core

from .conftest import DISK_CONFIG


def open_disk(path: Path, *, create: bool = False) -> senorita.Cluster:
    return senorita.open(path, create=create, config=DISK_CONFIG)


def test_data_survives_close_and_reopen(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with open_disk(path, create=True) as cluster:
        products = cluster["shop"]["products"]
        products.insert_many(
            [{"_id": i, "name": f"p{i}", "tags": ["x"] * (i % 3)} for i in range(500)]
        )
        products.update_many({"_id": {"$lt": 10}}, {"$set": {"sale": True}})
        products.delete_one({"_id": 499})
        cluster["crm"].create_collection("leads")
    with open_disk(path) as cluster:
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
        senorita.open(tmp_path / "missing")
    busy = tmp_path / "busy"
    busy.mkdir()
    (busy / "notes.txt").write_text("mine", encoding="utf-8")
    with pytest.raises(senorita.ConfigurationError, match="not an empty directory"):
        senorita.open(busy, create=True)
    assert sorted(p.name for p in busy.iterdir()) == ["notes.txt"]  # untouched

    path = tmp_path / "c"
    open_disk(path, create=True).close()
    with open_disk(path, create=True) as cluster:  # create=True opens an existing cluster
        assert cluster.list_databases() == []


def test_second_open_is_locked_out(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with open_disk(path, create=True), pytest.raises(senorita.ClusterLockedError, match="pid"):
        open_disk(path)
    open_disk(path).close()  # released on close


def test_config_file_in_the_cluster_directory(tmp_path: Path) -> None:
    path = tmp_path / "c"
    path.mkdir()
    (path / "senorita.toml").write_text(
        '[storage]\npage_size = "8KiB"\n[limits]\nmax_nesting_depth = 7\n', encoding="utf-8"
    )
    with senorita.open(path, create=True) as cluster:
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
    with senorita.open(tmp_path / "c", create=True, config=config) as cluster:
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


def test_core_engine_directly(tmp_path: Path) -> None:
    engine = _core.BTreeEngine(
        str(tmp_path / "raw"),
        create=True,
        page_size=4096,
        cache_pages=64,
        wal_segment_size=1 << 20,
        checkpoint_wal_size=1 << 21,
        owner="test",
    )
    engine.apply([(0, 7, b"b", b"2"), (0, 7, b"a", b"1")])
    assert engine.scan(7) == [(b"a", b"1"), (b"b", b"2")]
    assert engine.scan(7, b"b", None, True) == [(b"b", b"2")]
    assert engine.get(7, b"a") == b"1"
    assert engine.count(7) == 2
    with pytest.raises(ValueError, match="malformed"):
        engine.apply([(9, 7, None, None)])
    engine.close()
    with pytest.raises(senorita.InvalidOperation):
        engine.get(7, b"a")


WORKER = Path(__file__).with_name("crash_worker.py")


def test_killed_processes_never_lose_acknowledged_writes(tmp_path: Path) -> None:
    """Kill a writing process at random moments; every acknowledged insert must
    survive, and the store must pass its integrity check every time."""
    rounds = int(os.environ.get("SENORITA_KILL_ROUNDS", "6"))
    path = tmp_path / "c"
    rng = random.Random(1234)
    next_id = 0
    for round_no in range(rounds):
        proc = subprocess.Popen(
            [sys.executable, str(WORKER), str(path), str(next_id)],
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
        proc.kill()  # SIGKILL / TerminateProcess: no cleanup runs
        rest, err = proc.communicate(timeout=30)
        for line in rest.split():
            acked = int(line)  # printed before the kill: also acknowledged
        assert acked >= next_id, f"round {round_no}: the worker never wrote ({err[-500:]})"

        with open_disk(path) as cluster:
            assert cluster.check()["ok"]
            records = cluster["crash"]["records"]
            ids = [d["_id"] for d in records.find(projection={"_id": 1})]
            assert ids[: acked + 1] == list(range(acked + 1)), f"round {round_no}"
            assert len(ids) <= acked + 2  # at most the one write in flight
            next_id = len(ids)
