"""Metrics, logs, slow operations and the doctor (M5 design, section 9)."""

from __future__ import annotations

import asyncio
import datetime as dt
import io
import json
import logging
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import F, Finding, InvalidOperation, JsonFormatter, request_id, trusted
from senorita._client import _catalog, doctor
from senorita._client._metrics import OPERATIONS, Timer
from senorita._logs import shape

from ._clusters import contents_of, create, wait_for
from .conftest import DISK_CONFIG
from .test_redaction import MARKER

# --- metrics ----------------------------------------------------------------------------------


def test_operations_are_counted_and_timed(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    assert set(cluster.metrics()["operations"]) == set(OPERATIONS)
    coll.insert_many([{"_id": i, "n": i % 5} for i in range(300)])
    coll.insert_one({"_id": 1000})
    coll.find({"n": 1}).to_list()
    coll.find_one({"_id": 5})
    assert next(coll.find()) is not None  # not read to the end: counts once it is closed
    coll.count()
    coll.distinct("n")
    coll.aggregate([{"$match": {"n": 2}}, {"$count": "x"}]).to_list()
    coll.update_one({"_id": 1}, {"$set": {"x": 1}})
    coll.replace_one({"_id": 2}, {"x": 1})
    coll.delete_one({"_id": 3})
    with pytest.raises(senorita.DuplicateKeyError):
        coll.insert_one({"_id": 1000})
    with cluster.transaction() as txn:
        txn["db"]["c"].insert_one({"_id": 2000})
        metrics = cluster.metrics()
        assert metrics["snapshots"]["open"] >= 1 and metrics["snapshots"]["oldest_age"] > 0
    operations = cluster.metrics()["operations"]
    counts = {name: times["count"] for name, times in operations.items()}
    assert counts["insert"] == 4 and operations["insert"]["errors"] == 1
    assert counts["find"] in (2, 3)  # the garbage collector may take its time
    assert [counts[n] for n in ("count", "distinct", "aggregate", "update", "delete")] == [
        1,
        1,
        1,
        2,
        1,
    ]
    for times in operations.values():
        assert 0 <= times["p50"] <= times["p95"] <= times["p99"] <= times["p999"]
        assert times["p999"] <= times["max"] * 1.1 + 1e-6 and times["max"] <= times["sum"] + 1e-9
        assert times["sum"] < 60
    # insert_many (which creates the collection), insert_one, update_one,
    # replace_one, delete_one and the transaction; the failed insert is none.
    assert cluster.metrics()["commits"]["done"] >= 6
    assert cluster.metrics()["health"] == {"read_only": False, "maintenance_failures": 0}


def test_conflicts_are_not_errors(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 1, "n": 0})
    txn = cluster.transaction()
    txn["db"]["c"].update_one({"_id": 1}, {"$inc": {"n": 1}})
    coll.update_one({"_id": 1}, {"$inc": {"n": 1}})
    with pytest.raises(senorita.WriteConflict):
        txn.commit()
    metrics = cluster.metrics()
    assert metrics["commits"]["conflicts"] == 1
    assert metrics["operations"]["commit"]["errors"] == 0


def test_what_somebody_stopped_is_no_error(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    for reason in (KeyboardInterrupt, SystemExit, asyncio.CancelledError, OSError):
        with pytest.raises(reason), Timer(coll, "find"):
            raise reason
    find = cluster.metrics()["operations"]["find"]
    assert (find["count"], find["errors"]) == (4, 1)


def test_only_the_time_of_the_operation_counts(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i} for i in range(5)])
    for _ in coll.find():
        time.sleep(0.1)  # the reader's business
    assert cluster.metrics()["operations"]["find"]["max"] < 0.4


def test_numbers_about_the_storage(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": i, "x": "y" * 500} for i in range(500)])
        coll.find().to_list()
        metrics = cluster.metrics()
        assert metrics["log"]["written_bytes"] > 250_000
        assert metrics["log"]["since_checkpoint_bytes"] > 250_000
        assert metrics["log"]["sync"]["count"] >= 1 and metrics["cache"]["dirty_pages"] > 50
        cluster._engine.checkpoint()  # type: ignore[attr-defined]
        metrics = cluster.metrics()
        assert metrics["log"]["since_checkpoint_bytes"] == metrics["cache"]["dirty_pages"] == 0
        assert metrics["checkpoints"]["done"] == 1 and metrics["checkpoints"]["age"] < 60
        assert metrics["storage"]["file_bytes"] == (tmp_path / "c" / "data.sdb").stat().st_size
        assert metrics["storage"]["disk_free_bytes"] > 0 and metrics["cache"]["hits"] > 0
        assert "archive" not in metrics
        # Who held the engine's latch, and for how long (M7 design, step 1).
        latch = metrics["latch"]
        holders = {"commit", "checkpoint", "vacuum", "compaction", "encryption", "other"}
        assert set(latch["held"]) == holders and set(latch["waited"]) == holders | {"read"}
        assert latch["held"]["commit"]["count"] >= 1 and latch["held"]["checkpoint"]["count"] == 1
        assert latch["held"]["commit"]["count"] == latch["waited"]["commit"]["count"]
        for times in [*latch["held"].values(), *latch["waited"].values()]:
            assert 0 <= times["p50"] <= times["p99"] <= times["max"] <= times["sum"] + 1e-9
    with pytest.raises(InvalidOperation, match="closed"):
        cluster.metrics()


LINE = re.compile(r'senorita_[a-z_]+(\{[a-z]+="[a-z0-9.]+"(,[a-z]+="[a-z0-9.]+")*\})? -?[0-9.e+-]+')


def test_the_format_of_prometheus(cluster: senorita.Cluster) -> None:
    cluster["db"]["c"].insert_one({"_id": 1})
    text = cluster.metrics_text()
    assert text.endswith("\n")
    types: dict[str, str] = {}
    seen = set()
    for line in text.splitlines():
        if line.startswith("# TYPE "):
            _, _, name, kind = line.split(" ")
            assert name not in types
            types[name] = kind
        elif not line.startswith("# HELP "):
            assert LINE.fullmatch(line), line
            name = re.split(r"[{ ]", line)[0]
            base = re.sub("_(sum|count)$", "", name)
            assert types.get(name) or types[base] == "summary", line
            key = line.rsplit(" ", 1)[0]
            assert key not in seen
            seen.add(key)
    assert 'senorita_operation_seconds_count{operation="insert"} 1' in text.splitlines()
    assert types["senorita_commits_total"] == "counter"
    assert ("senorita_log_sync_seconds" in types) is ("storage" in cluster.metrics())
    for name in ("senorita_latch_held_seconds", "senorita_latch_wait_seconds"):
        assert (name in types) is ("storage" in cluster.metrics())


# --- the log ----------------------------------------------------------------------------------


def facts_of(caplog: pytest.LogCaptureFixture, logger: str = "senorita.slow") -> list[Any]:
    return [r.senorita for r in caplog.records if r.name == logger]  # type: ignore[attr-defined]


@pytest.fixture
def everything_is_slow(tmp_path: Path) -> Iterator[senorita.Cluster]:
    with create(tmp_path / "c", slow_query_threshold=1e-9) as cluster:
        yield cluster


def test_slow_operations(
    everything_is_slow: senorita.Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    cluster = everything_is_slow
    coll = cluster["db"]["c"]
    coll.create_index("city")
    coll.insert_many([{"_id": i, "city": f"c{i % 10}", "age": i} for i in range(100)])
    caplog.clear()
    coll.find({"city": "c1", "age": trusted({"$gt": 50})}, sort=("age", -1)).to_list()
    (facts,) = facts_of(caplog)
    took = facts.pop("ms")
    assert took >= 0
    assert facts == {
        "event": "slow operation",
        "operation": "find",
        "collection": "db.c",
        "plan": "IXSCAN",
        "index": "city_1",
        "sorted_in_memory": True,
        "keys_examined": 10,
        "records_examined": 10,
        "returned": 5,
        "filter": {"city": "str", "age": {"$gt": "int"}},
        "sort": {"age": "int"},
    }
    (record,) = [r for r in caplog.records if r.name == "senorita.slow"]
    assert re.fullmatch(
        r"slow find on db\.c \(index city_1, 10 records examined\): [0-9.e-]+ ms", record.message
    )
    caplog.clear()
    coll.update_many(F.age < 5, {"$set": {"age": 7}, "$push": {"tags": trusted({"$each": ["a"]})}})
    by_name = {facts["operation"]: facts for facts in facts_of(caplog)}
    assert set(by_name) == {"commit", "update"}
    assert by_name["update"]["update"] == {
        "$set": {"age": "int"},
        "$push": {"tags": {"$each": "list of 1"}},
    }
    assert by_name["update"]["plan"] == "COLLSCAN"
    caplog.clear()
    coll.aggregate([{"$match": {"city": "c1"}}, {"$group": {"_id": "$age"}}]).to_list()
    (facts,) = facts_of(caplog)
    assert facts["pipeline"] == [{"$match": {"city": "str"}}, {"$group": {"_id": "str"}}]
    assert facts["operation"] == "aggregate" and facts["index"] == "city_1"
    assert cluster.metrics()["slow"] >= 4


def test_slow_writes_to_one_record(
    everything_is_slow: senorita.Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    coll = everything_is_slow["db"]["c"]
    coll.create_index("at", expire_after="1h")
    now = dt.datetime.now(dt.UTC)
    coll.insert_many([{"_id": 1, "at": now}, {"_id": 2, "at": now - dt.timedelta(hours=2)}])
    for write in (
        lambda which: coll.update_one(which, {"$set": {"n": 1}}).matched_count,
        lambda which: coll.delete_one(which).deleted_count,
    ):
        # A record that is there, one that has expired, and none.
        for key, there, found in ((1, 1, 1), (2, 1, 0), (3, 0, 0)):
            caplog.clear()
            assert write({"_id": key}) == found
            facts = facts_of(caplog)[-1]
            assert (facts["plan"], facts["index"]) == ("IDHACK", "_id_")
            assert facts["keys_examined"] == 1
            assert (facts["records_examined"], facts["returned"]) == (there, found)


@pytest.mark.parametrize("redact", [True, False])
def test_the_log_shows_no_values(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, redact: bool
) -> None:
    settings = {"slow_query_threshold": 1e-9, "redact_literals": redact}
    with create(tmp_path / "c", **settings) as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": MARKER, "a": MARKER}, {"_id": 2, "a": [MARKER]}])
        coll.find({"a": MARKER, "b": trusted({"$in": [MARKER, {"x": MARKER}]})}).to_list()
        coll.find(F.a.matches(MARKER) & (F["b.c"] == MARKER), sort="a").to_list()
        coll.count({"$or": [{"a": MARKER}, {"a": senorita.literal({"$gt": MARKER})}]})
        coll.distinct("a", {"a": MARKER})
        coll.update_one({"_id": MARKER}, {"$set": {"b": {"c": [MARKER]}}, "$unset": {"d": MARKER}})
        coll.aggregate([{"$match": {"a": MARKER}}, {"$set": {"z": MARKER}}]).to_list()
        coll.delete_many({"a": MARKER})
        with pytest.raises(senorita.SenoritaError):
            coll.insert_many([{"_id": MARKER}, {"_id": MARKER}])
    assert len(facts_of(caplog)) >= 8
    out = io.StringIO()
    handler = logging.StreamHandler(out)
    handler.setFormatter(JsonFormatter())
    for record in caplog.records:
        handler.emit(record)
    assert (MARKER in out.getvalue()) is not redact
    assert (MARKER in caplog.text) is False


def test_shapes() -> None:
    assert shape({"a": 1, "b": {"c": None}}) == {"a": "int", "b": {"c": "NoneType"}}
    assert shape((F.a > 1) | (F.b == "x")) == {"$or": [{"a": {"$gt": "int"}}, {"b": "str"}]}
    assert shape({"a": [1, 2, 3]}) == {"a": "list of 3"}
    many = shape({f"f{i}": i for i in range(50)})
    assert len(many) == 21 and many["..."] == "30 more"
    deep: Any = 1
    for _ in range(20):
        deep = {"a": deep}
    assert "..." in str(shape(deep)) and len(str(shape(deep))) < 100
    assert shape({"x" * 500: 1}) == {"x" * 77 + "...": "int"}
    assert shape({"a": "v" * 500}, values=True)["a"].endswith("...")
    assert shape({5: 1}) == {"int": "int"}  # a wrong filter, as a client may send it


def test_json_lines() -> None:
    out = io.StringIO()
    handler = logging.StreamHandler(out)
    handler.setFormatter(JsonFormatter())
    logger = logging.Logger("app")
    logger.addHandler(handler)
    logger.info("hello %s", "wörld")
    token = request_id.set("r-1")
    try:
        logger.warning("x", extra={"senorita": {"event": "backup", "path": Path("a"), "n": 5}})
        try:
            raise RuntimeError("boom")
        except RuntimeError:
            logger.exception("failed")
    finally:
        request_id.reset(token)
    first, second, third = (json.loads(line) for line in out.getvalue().splitlines())
    assert first.pop("time").endswith("Z")
    assert first == {"level": "INFO", "logger": "app", "message": "hello wörld"}
    assert (second["event"], second["path"], second["n"]) == ("backup", "a", 5)
    assert second["request_id"] == third["request_id"] == "r-1"
    assert "RuntimeError: boom" in third["exception"]


async def test_the_request_is_in_every_line(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Also from the threads that do the work."""
    config = DISK_CONFIG.with_overrides(slow_query_threshold=1e-9)
    async with senorita.open_async(tmp_path / "c", create=True, config=config) as cluster:

        async def handle(number: int) -> None:
            request_id.set(f"r{number}")
            await cluster["db"][f"c{number}"].insert_one({"_id": number})
            await asyncio.sleep(0)
            assert await cluster["db"][f"c{number}"].find_one({"_id": number})

        await asyncio.gather(*(handle(n) for n in range(10)))
        await cluster["db"]["other"].count()
    facts = [f for f in facts_of(caplog) if "collection" in f]
    for n in range(10):
        mine = [f for f in facts if f["collection"] == f"db.c{n}"]
        assert {f["operation"] for f in mine} == {"insert", "find"}
        assert {f["request_id"] for f in mine} == {f"r{n}"}
    assert all("request_id" not in f for f in facts if f["collection"] == "db.other")


def test_opening_is_logged(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="senorita")
    with create(tmp_path / "c") as cluster:
        cluster["db"]["c"].insert_one({"_id": 1})
        cluster["db"]["c"].insert_one({"_id": 2})
        shutil.copytree(tmp_path / "c", tmp_path / "x", ignore=shutil.ignore_patterns("LOCK*"))
    create(tmp_path / "c").close()
    create(tmp_path / "x").close()
    messages = [r.message for r in caplog.records if r.senorita["event"] == "open"]  # type: ignore[attr-defined]
    assert messages[0] == f"created the cluster at {tmp_path / 'c'}"
    assert messages[1] == f"opened the cluster at {tmp_path / 'c'}"
    assert re.search(r"after recovering \d+ commits from the log", messages[2])
    assert contents_of(tmp_path / "x")["db.c"].keys() == {1, 2}


def test_silent_by_default(capfd: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    """A library does not write to the console of its application."""
    code = (
        "import senorita\n"
        f"c = senorita.open_cluster({str(tmp_path / 'c')!r}, create=True, encryption='none',"
        " slow_query_threshold=1e-9)\n"
        "c['db']['c'].insert_one({'_id': 1})\n"
        "c.close()\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)
    out, err = capfd.readouterr()
    assert out == err == ""


# --- the doctor -------------------------------------------------------------------------------


def found(cluster: senorita.Cluster) -> dict[str, Finding]:
    return {finding.topic: finding for finding in cluster.doctor()}


def test_a_good_deployment(tmp_path: Path) -> None:
    settings = {"wal_archive": str(tmp_path / "archive")}
    with create(tmp_path / "c", "encrypted", **settings) as cluster:
        cluster["db"]["c"].insert_one({"_id": 1})
        cluster.encryption.create_recovery_key()
        cluster.backup(tmp_path / "b")
        cluster["db"]["c"].insert_one({"_id": 2})
        findings = cluster.doctor()
        levels = {f.topic: f.level for f in findings}
        assert levels.pop("disk", "warning") == "warning"  # depends on this machine
        assert set(levels.values()) == {"ok"}, findings
        assert set(levels) == {
            "health",
            "disk space",
            "permissions",
            "encryption",
            "backups",
            "log archive",
        }
        assert str(findings[-1]).startswith("[ok] ")


def test_what_could_be_better(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "c"
    with create(path, durability="relaxed") as cluster:
        coll = cluster["db"]["c"]
        coll.insert_one({"_id": 1})
        findings = found(cluster)
        assert findings["backups"].level == "warning"
        assert findings["encryption"].level == findings["log archive"].level == "advice"
        assert "a power loss can lose the last 0.1 s" in findings["durability"].message
        # The worst comes first.
        order = [f.level for f in cluster.doctor()]
        assert order == sorted(order, key=["problem", "warning", "advice", "ok"].index)
        # An old backup.
        long_ago = dt.datetime.now(dt.UTC) - dt.timedelta(days=30)
        cluster._auto._write(
            lambda view, batch: _catalog.put_backup(view, batch, "x", long_ago, "h", 5)
        )
        assert "30 days old" in found(cluster)["backups"].message
        # Everybody may read the folder.
        everyone = "*S-1-1-0"
        for rights, seen in [("(W)", False), ("(OI)(CI)(R)", True)]:
            subprocess.run(
                ["icacls", str(path), "/grant", f"{everyone}:{rights}"],
                check=True,
                capture_output=True,
            )
            permissions = found(cluster)["permissions"]
            assert (permissions.level == "warning") is seen, permissions
        assert "everyone can read the folder" in permissions.message
        # The clock was set back.
        with monkeypatch.context() as patch:
            core = cluster._core
            assert core is not None

            class Ahead:
                def __getattr__(self, name: str) -> Any:
                    return getattr(core, name)

                def stats(self) -> dict[str, Any]:
                    stats = core.stats()
                    return {**stats, "last_commit_time": stats["last_commit_time"] + 10**9}

            patch.setattr(cluster, "_core", Ahead())
            clock = found(cluster)["clock"]
            assert clock.level == "problem" and "before the last commit" in clock.message
        # It cannot be written to: the disk is as good as full.
        cluster._maintenance.stop()
        monkeypatch.setattr(cluster._health, "disk_free", lambda: 2**20)
        first = cluster.doctor()[0]
        assert first.topic in ("health", "folder") and first.level == "problem"
        assert cluster.health()["cause"] == "disk full"
        assert "read-only (disk full)" in found(cluster)["health"].message
    with senorita.open_cluster() as memory:
        assert [f.topic for f in memory.doctor()] == ["storage"]


def test_places_that_are_no_good(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with create(tmp_path / "c") as cluster:
        assert "folder" not in found(cluster)
        monkeypatch.setenv("OneDrive", str(tmp_path))
        assert "a cloud service syncs" in found(cluster)["folder"].message
        monkeypatch.delenv("OneDrive")
        assert not doctor._on_network(tmp_path)
        monkeypatch.setattr(doctor, "_on_network", lambda path: True)
        assert "a network drive" in found(cluster)["folder"].message


def test_an_archive_that_cannot_start(tmp_path: Path) -> None:
    """The log stays until it is archived, so it grows and grows: that must show."""
    (tmp_path / "archive").write_text("a file is in the way", encoding="utf-8")
    with create(tmp_path / "c", wal_archive=str(tmp_path / "archive")) as cluster:
        wait_for(lambda: cluster.health()["archive_error"])
        behind = [cluster.metrics()["archive"]["behind_bytes"]]
        for n in range(3):
            cluster["db"]["c"].insert_one({"_id": n, "text": "x" * 5000})
            cluster._engine.checkpoint()  # type: ignore[attr-defined]
            behind.append(cluster.metrics()["archive"]["behind_bytes"])
        assert behind == sorted(set(behind))
        assert f"senorita_archive_behind_bytes {behind[-1]}" in cluster.metrics_text()
        (tmp_path / "archive").unlink()
        wait_for(lambda: cluster.metrics()["archive"]["behind_bytes"] == 0, 90)


def test_files_that_vanish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A checkpoint deletes log while ``doctor()`` counts."""
    archive = tmp_path / "archive"
    with create(tmp_path / "c", wal_archive=str(archive)) as cluster:
        cluster["db"]["c"].insert_one({"_id": 1})
        cluster.backup(tmp_path / "b")
        (before,) = [f for f in cluster.doctor() if f.topic == "disk space"]
        walk = Path.walk

        def with_ghosts(self: Path) -> Any:
            for at, folders, names in walk(self):
                yield at, folders, [*names, "00000099.wal"]

        monkeypatch.setattr(Path, "walk", with_ghosts)
        (after,) = [f for f in cluster.doctor() if f.topic == "disk space"]
        assert (
            after.message.partition("the cluster has")[2]
            == (before.message.partition("the cluster has")[2])
        )

        def fail(*_: Any) -> bool:
            raise OSError("the network path was not found")

        monkeypatch.setattr("senorita._client.doctor.archive_reaches", fail)
        assert "[problem] log archive: it cannot be read: the network path was not found" in [
            str(finding) for finding in cluster.doctor()
        ]


def test_an_archive_with_a_gap(tmp_path: Path) -> None:
    path, settings = tmp_path / "c", {"wal_archive": str(tmp_path / "archive")}

    def more(cluster: senorita.Cluster) -> None:
        docs = [{"x": "y" * 900} for _ in range(400)]
        for _ in range(5):
            cluster["db"]["c"].insert_many(docs)
            cluster._engine.checkpoint()  # type: ignore[attr-defined]

    with create(path, **settings) as cluster:
        more(cluster)
        cluster.backup(tmp_path / "b1")
        more(cluster)
        assert found(cluster)["log archive"].level == "ok"
    with create(path) as cluster:
        more(cluster)  # without the archive
    with create(path, **settings) as cluster:
        more(cluster)
        cluster._maintenance.stop()
        finding = found(cluster)["log archive"]
        assert finding.level == "warning" and "take a new one" in finding.message
        cluster.backup(tmp_path / "b2")
        more(cluster)
        assert cluster._core is not None
        cluster._core.archive_step()
        assert found(cluster)["log archive"].level == "ok"


def test_unused_space_and_old_snapshots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(doctor, "_MIB", 1)  # so that little is enough
    with create(tmp_path / "c") as cluster:
        cluster["db"]["c"].insert_many([{"_id": i, "x": "y" * 900} for i in range(500)])
        cluster["db"]["c"].drop()
        cluster._engine.vacuum()  # type: ignore[attr-defined]
        assert "cluster.compact()" in found(cluster)["file size"].message
        with cluster.transaction():
            (lease,) = [lease for _, lease in cluster._open_snapshots()]
            lease.taken -= 3600
            lease.kind = "operation"  # so that it does not expire
            assert "open for 60 minutes" in found(cluster)["snapshots"].message
