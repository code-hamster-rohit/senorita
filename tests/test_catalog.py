"""Cluster, database and collection level operations."""

from __future__ import annotations

import pytest

import senorita
from senorita.errors import (
    AlreadyExistsError,
    CollectionNotFound,
    DatabaseNotFound,
    InvalidOperation,
    ValidationError,
)


def test_lazy_creation_on_first_write(cluster: senorita.Cluster) -> None:
    db = cluster["shop"]
    coll = db["products"]
    assert cluster.list_databases() == []
    assert not db.exists() and not coll.exists()
    assert coll.find_one({}) is None
    assert coll.count() == 0
    coll.insert_one({"x": 1})
    assert cluster.list_databases() == ["shop"]
    assert db.list_collections() == ["products"]


def test_explicit_create(cluster: senorita.Cluster) -> None:
    cluster.create_database("crm")
    with pytest.raises(AlreadyExistsError):
        cluster.create_database("crm")
    cluster.create_database("crm", exist_ok=True)
    db = cluster["crm"]
    db.create_collection("leads")
    with pytest.raises(AlreadyExistsError):
        db.create_collection("leads")
    assert db.create_collection("leads", exist_ok=True) == db["leads"]
    assert db.list_collections() == ["leads"]


def test_listing_is_sorted(cluster: senorita.Cluster) -> None:
    for name in ["b", "a", "c"]:
        cluster["db1"][name].insert_one({})
        cluster[f"db_{name}"].create_collection("x")
    assert cluster["db1"].list_collections() == ["a", "b", "c"]
    assert cluster.list_databases() == ["db1", "db_a", "db_b", "db_c"]


def test_drop_collection_and_database(cluster: senorita.Cluster) -> None:
    cluster["shop"]["a"].insert_many([{"i": i} for i in range(3)])
    cluster["shop"]["b"].insert_one({})
    assert cluster["shop"].drop_collection("a") is True
    assert cluster["shop"].drop_collection("a") is False
    assert cluster["shop"]["a"].count() == 0
    assert cluster["shop"].drop() is True
    assert cluster.list_databases() == []
    assert cluster.drop_database("shop") is False


def test_recreated_collection_starts_empty(cluster: senorita.Cluster) -> None:
    coll = cluster["shop"]["a"]
    coll.insert_many([{"i": i} for i in range(3)])
    coll.drop()
    coll.insert_one({"i": 99})
    assert [d["i"] for d in coll.find()] == [99]


def test_truncate(cluster: senorita.Cluster) -> None:
    coll = cluster["shop"]["a"]
    assert coll.truncate() == 0
    coll.insert_many([{"i": i} for i in range(4)])
    assert coll.truncate() == 4
    assert coll.exists() and coll.count() == 0
    coll.insert_one({"i": 1})
    assert coll.count() == 1


def test_rename_collection(cluster: senorita.Cluster) -> None:
    coll = cluster["shop"]["old"]
    coll.insert_one({"_id": 1})
    renamed = coll.rename("new")
    assert renamed.find_one({"_id": 1}) == {"_id": 1}
    assert cluster["shop"].list_collections() == ["new"]
    with pytest.raises(CollectionNotFound):
        coll.rename("other")
    cluster["shop"]["taken"].insert_one({})
    with pytest.raises(AlreadyExistsError):
        renamed.rename("taken")


def test_rename_database(cluster: senorita.Cluster) -> None:
    cluster["old"]["c1"].insert_one({"_id": 1})
    cluster["old"]["c2"].insert_one({"_id": 2})
    new = cluster["old"].rename("new")
    assert cluster.list_databases() == ["new"]
    assert new.list_collections() == ["c1", "c2"]
    assert new["c2"].find_one({}) == {"_id": 2}
    with pytest.raises(DatabaseNotFound):
        cluster["old"].rename("x")
    cluster.create_database("taken")
    with pytest.raises(AlreadyExistsError):
        new.rename("taken")


@pytest.mark.parametrize("name", ["", "-x", "a/b", "a.b", "con", "LPT1", "system", "x" * 65, 3])
def test_invalid_database_names(cluster: senorita.Cluster, name: object) -> None:
    with pytest.raises(ValidationError):
        cluster.database(name)  # type: ignore[arg-type]


@pytest.mark.parametrize("name", ["", ".x", "a..b", "a.", "system.users", "a$b", "x" * 121])
def test_invalid_collection_names(cluster: senorita.Cluster, name: str) -> None:
    with pytest.raises(ValidationError):
        cluster["shop"].collection(name)


def test_valid_names(cluster: senorita.Cluster) -> None:
    cluster["my-db_1"]["orders.2026-12"].insert_one({})


def test_stats(cluster: senorita.Cluster) -> None:
    cluster["a"]["x"].insert_many([{}, {}])
    cluster["a"]["y"].insert_one({})
    cluster["b"]["z"].insert_one({"k": "v"})
    stats = cluster.stats()
    assert stats["engine"] in ("memory", "btree")
    assert {k: stats[k] for k in ("databases", "collections", "records")} == {
        "databases": 2,
        "collections": 3,
        "records": 4,
    }
    assert cluster["a"].stats()["records"] == 3
    stats = cluster["b"]["z"].stats()
    assert stats["records"] == 1 and stats["size_bytes"] > 0


def test_closed_cluster_refuses_work() -> None:
    cluster = senorita.open_cluster(config=senorita.Config())
    coll = cluster["shop"]["p"]
    coll.insert_one({})
    cursor = coll.find()
    cluster.close()
    cluster.close()  # idempotent
    assert cluster.closed
    for call in (coll.count, cluster.list_databases, lambda: coll.insert_one({})):
        with pytest.raises(InvalidOperation):
            call()
    with pytest.raises(InvalidOperation):
        next(cursor)


def test_handles_compare_by_name(cluster: senorita.Cluster) -> None:
    assert cluster["a"] == cluster.database("a")
    assert cluster["a"]["b"] == cluster["a"]["b"]
    assert len({cluster["a"]["b"], cluster["a"]["b"]}) == 1
    assert cluster["a"]["b"].full_name == "a.b"
