"""Files that earlier releases wrote (M7 design, step 3; ``docs/format.md``).

Every release adds a set of fixtures under ``tests/compat/<release>/``, made
once by the program beside them (``make.py``). This build must read every set
as it is: the clusters, whose last commits recovery must replay; the backups,
with and without the log archive; and the NDJSON exports. What they hold is
compared with the set's ``expected.ndjson``, and then the clusters are written
to. The layout version of the catalog is tested here too.
"""

from __future__ import annotations

import datetime as dt
import functools
import importlib.util
import json
import shutil
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

import senorita
from senorita import (
    CorruptionError,
    Encryption,
    IncompatibleFormatError,
    ejson,
    restore,
    verify_backup,
)
from senorita._client import _catalog
from senorita._codec import decode_record, encode_record
from senorita.storage import Snapshot, WriteBatch

COMPAT = Path(__file__).parent / "compat"
RELEASES = sorted(path for path in COMPAT.iterdir() if (path / "expected.ndjson").is_file())
FIXTURES = ("plain", "encrypted")
#: A record with every type, written into the clusters of earlier releases.
EVERY_TYPE: dict[str, Any] = {
    "_id": 1000,
    "none": None,
    "bools": [True, False],
    "int": -(2**63),
    "big": 2**80,
    "float": 0.1,
    "nan": float("nan"),
    "text": "ñ漢🙂",
    "bytes": b"\x00\xff",
    "when": dt.datetime(2026, 12, 21, 1, 2, 3, 4, tzinfo=dt.UTC),
    "day": dt.date(2026, 12, 21),
    "money": Decimal("-12.50"),
    "uid": uuid.UUID(int=12345),
    "deep": {"a": [{"b": []}]},
}


@dataclass
class Expected:
    """What a set's ``expected.ndjson`` says, by fixture and state."""

    #: (fixture, state, "db.collection") -> each record as extended JSON
    records: dict[tuple[str, str, str], list[str]] = field(
        default_factory=lambda: defaultdict(list)
    )
    #: (fixture, state) -> {database: [collection, ...]}
    databases: dict[tuple[str, str], dict[str, list[str]]] = field(default_factory=dict)
    #: (fixture, database) -> [[version, name], ...]
    migrations: dict[tuple[str, str], list[list[Any]]] = field(default_factory=dict)
    #: fixture -> [("db.collection", filter, sort, hint, ids)]
    queries: dict[str, list[tuple[str, Any, Any, str, list[Any]]]] = field(
        default_factory=lambda: defaultdict(list)
    )


@functools.cache
def release_of(path: Path) -> tuple[ModuleType, Expected]:
    """The program that made a set, and what the set holds."""
    spec = importlib.util.spec_from_file_location(
        f"make_{path.name.replace('.', '_')}", path / "make.py"
    )
    assert spec is not None and spec.loader is not None
    program = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(program)
    expected = Expected()
    for text in (path / "expected.ndjson").read_text(encoding="utf-8").splitlines():
        line = json.loads(text)
        fixture, state = line["fixture"], line["state"]
        if "record" in line:
            record = ejson.dumps(ejson.from_json(line["record"]))
            expected.records[fixture, state, line["collection"]].append(record)
        elif "databases" in line:
            expected.databases[fixture, state] = line["databases"]
        elif "migrations" in line:
            expected.migrations[fixture, line["database"]] = line["migrations"]
        else:
            filter, ids = ejson.from_json(line["filter"]), ejson.from_json(line["ids"])
            expected.queries[fixture].append(
                (line["collection"], filter, line["sort"], line["hint"], ids)
            )
    return program, expected


def encryption_of(
    program: ModuleType, fixture: str, monkeypatch: pytest.MonkeyPatch
) -> Encryption | None:
    if fixture != "encrypted":
        return None
    monkeypatch.setenv(program.KEY_VARIABLE, program.key())
    return Encryption("env", variable=program.KEY_VARIABLE)


def opened(path: Path, encryption: Encryption | None) -> senorita.Cluster:
    return senorita.open_cluster(path, encryption=encryption if encryption is not None else "none")


def assert_holds(cluster: senorita.Cluster, expected: Expected, fixture: str, state: str) -> None:
    """``cluster`` holds what ``fixture`` held in ``state``, in the same order."""
    databases = {db: sorted(cluster[db].list_collections()) for db in cluster.list_databases()}
    assert databases == expected.databases[fixture, state]
    for db, names in databases.items():
        for name in names:
            coll = cluster[db][name]
            want = expected.records[fixture, state, f"{db}.{name}"]
            assert [ejson.dumps(record) for record in coll.find()] == want, f"{db}.{name}"
            for text in want:  # and each one found by its key
                key, record_id = next(iter(ejson.loads(text).items()))
                assert ejson.dumps(coll.find_one({key: senorita.literal(record_id)})) == text


def cases(*names: str) -> list[Any]:
    return [
        pytest.param(release, fixture, id=f"{release.name}-{fixture}")
        for release in RELEASES
        for fixture in names
    ]


def test_every_release_has_its_fixtures() -> None:
    assert [release.name for release in RELEASES][:1] == ["1.0.0"]
    for release in RELEASES:
        for part in (*FIXTURES, "backups", "archive", "export", "make.py"):
            assert (release / part).exists(), f"{release.name}: {part}"


@pytest.mark.parametrize(("release", "fixture"), cases(*FIXTURES))
def test_a_cluster_opens_holds_what_it_held_and_takes_writes(
    release: Path, fixture: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    program, expected = release_of(release)
    encryption = encryption_of(program, fixture, monkeypatch)
    path = tmp_path / "cluster"
    shutil.copytree(release / fixture, path)
    with opened(path, encryption) as cluster:
        assert cluster._core is not None
        assert cluster._core.stats()["recovered_records"] > 0, "the log was replayed"
        cluster.check(deep=True)
        assert_holds(cluster, expected, fixture, "final")
        for (of, db), applied in expected.migrations.items():
            if of == fixture:
                assert [[m.version, m.name] for m in cluster[db].migrations()] == applied
        assert expected.queries[fixture]
        for collection, filter, sort, hint, ids in expected.queries[fixture]:
            db, name = collection.split(".")
            coll, filter = cluster[db][name], program.as_filter(filter)
            found = coll.find(filter, sort=sort, hint=hint)
            ids_found = [next(iter(record.values())) for record in found]
            assert ids_found == ids, (collection, filter, hint)
            same = coll.find(filter, sort=sort, hint="$natural").to_list()
            assert sorted(map(ejson.dumps, same)) == sorted(map(ejson.dumps, coll.find(filter)))
            assert len(same) == len(ids)

        items = cluster["shop"]["items"]
        items.insert_one(EVERY_TYPE)
        items.update_one({"_id": 4}, {"$set": {"stock": 99}})
        items.delete_one({"_id": 6})
        cluster["shop"]["new"].insert_one({"_id": 1, "x": "y"})
        after = [ejson.dumps(record) for record in items.find()]
    with opened(path, encryption) as cluster:
        cluster.check(deep=True)
        items = cluster["shop"]["items"]
        assert [ejson.dumps(record) for record in items.find()] == after
        assert ejson.dumps(items.find_one({"_id": 1000})) == ejson.dumps(EVERY_TYPE)
        assert items.find_one({"_id": 4})["stock"] == 99
        assert items.find_one({"_id": 6}) is None
        assert cluster["shop"]["new"].find_one({"_id": 1}) == {"_id": 1, "x": "y"}


@pytest.mark.parametrize(("release", "fixture"), cases(*FIXTURES))
@pytest.mark.parametrize(
    ("backup", "archived", "state"),
    [
        ("full", False, "full"),
        ("incremental", False, "incremental"),
        ("incremental", True, "closed"),
    ],
)
def test_a_backup_restores(
    release: Path,
    fixture: str,
    backup: str,
    archived: bool,
    state: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    program, expected = release_of(release)
    encryption = encryption_of(program, fixture, monkeypatch)
    shutil.copytree(release / "backups", tmp_path / "backups")
    archive = None
    if archived:
        archive = tmp_path / "archive"
        shutil.copytree(release / "archive" / fixture, archive)
    path = tmp_path / "backups" / f"{fixture}-{backup}"
    verify_backup(path)
    result = restore(path, tmp_path / "restored", archive=archive, encryption=encryption)
    assert result.reached
    with opened(tmp_path / "restored", encryption) as cluster:
        assert_holds(cluster, expected, fixture, state)


@pytest.mark.parametrize(("release", "fixture"), cases(*FIXTURES))
def test_an_export_imports(release: Path, fixture: str) -> None:
    _, expected = release_of(release)
    with senorita.open_cluster() as cluster:
        items = cluster["shop"]["items"]
        items.import_ndjson(release / "export" / f"{fixture}-items.ndjson")
        want = expected.records[fixture, "final", "shop.items"]
        assert [ejson.dumps(record) for record in items.find()] == want


# --- the layout version -------------------------------------------------------------------


def layout_record(cluster: senorita.Cluster) -> dict[str, Any] | None:
    with cluster._snapshot() as view:
        raw = view.get(_catalog.CATALOG_TREE, _catalog._FORMAT_KEY)
    return None if raw is None else decode_record(raw)


def set_layout_record(cluster: senorita.Cluster, record: dict[str, Any] | None) -> None:
    def op(view: Snapshot, batch: WriteBatch) -> None:
        if record is None:
            batch.delete(_catalog.CATALOG_TREE, _catalog._FORMAT_KEY)
        else:
            raw = encode_record(record, check_names=False)
            batch.put(_catalog.CATALOG_TREE, _catalog._FORMAT_KEY, raw)

    cluster._auto._write(op)


def test_the_first_collection_says_how_the_cluster_is_laid_out() -> None:
    with senorita.open_cluster() as cluster:
        assert layout_record(cluster) is None
        cluster.create_database("empty")
        assert layout_record(cluster) is None, "only trees need it"
        cluster["db"]["c"].insert_one({"_id": 1})
        assert layout_record(cluster) == {"version": _catalog.LAYOUT_VERSION} == {"version": 1}
        cluster["db"]["d"].insert_one({"_id": 1})
        assert layout_record(cluster) == {"version": 1}


def test_a_cluster_laid_out_by_a_newer_build_is_refused_before_anything_is_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "c"
    with senorita.open_cluster(path, create=True, encryption="none") as cluster:
        cluster["db"]["c"].insert_one({"_id": 1, "x": 1})
        cluster["db"]["c"].create_index("x")

        # As if building that index was interrupted: opening drops it, which writes.
        def unfinished(view: Snapshot, batch: WriteBatch) -> None:
            meta = _catalog.get_coll(view, "db", "c")
            assert meta is not None
            indexes = [{**index, "state": "building"} for index in meta["indexes"]]
            _catalog.put_coll(batch, "db", "c", {**meta, "indexes": indexes})

        cluster._auto._write(unfinished)
        set_layout_record(cluster, {"version": 2})
    with pytest.raises(
        IncompatibleFormatError,
        match=r"newer Senorita \(layout version 2; this build reads up to 1\)",
    ):
        senorita.open_cluster(path)
    # A build that knows version 2 finds the index as it was: nothing was written.
    monkeypatch.setattr(_catalog, "LAYOUT_VERSION", 2)
    monkeypatch.setattr(senorita.Cluster, "_drop_unfinished_indexes", lambda self: None)
    with senorita.open_cluster(path) as cluster:
        with cluster._snapshot() as view:
            meta = _catalog.get_coll(view, "db", "c")
        assert meta is not None
        assert [index["state"] for index in meta["indexes"]] == ["building"]


def test_a_cluster_without_the_record_is_of_the_first_version(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with senorita.open_cluster(path, create=True, encryption="none") as cluster:
        cluster["db"]["c"].insert_one({"_id": 1})
        set_layout_record(cluster, None)
    with senorita.open_cluster(path) as cluster:
        assert layout_record(cluster) is None
        assert cluster["db"]["c"].find_one({"_id": 1}) == {"_id": 1}
        cluster["db"]["d"].insert_one({"_id": 2})
        assert layout_record(cluster) is None, "only a cluster's first tree writes it"


@pytest.mark.parametrize("version", ["1", 0, -1, None, True, 1.0])
def test_a_damaged_layout_record_is_refused(tmp_path: Path, version: Any) -> None:
    path = tmp_path / "c"
    with senorita.open_cluster(path, create=True, encryption="none") as cluster:
        cluster["db"]["c"].insert_one({"_id": 1})
        set_layout_record(cluster, {"version": version})
    with pytest.raises(CorruptionError, match="format record is damaged"):
        senorita.open_cluster(path)
