"""Fast paths for simple operations (M6 design, step 2). They must answer, count
and fail exactly as the general path does."""

from __future__ import annotations

import datetime as dt
import uuid
from typing import Any

import pytest

import senorita
from senorita import DuplicateKeyError, ReturnDocument, ValidationError

NOW = dt.datetime.now(dt.UTC)


@pytest.mark.parametrize(
    "value",
    [
        7,
        -(2**70),
        "seven",
        7.5,
        b"\x07\x00",
        uuid.UUID(int=7),
        dt.date(2007, 7, 7),
        dt.datetime(2007, 7, 7, 7, tzinfo=dt.UTC),
    ],
)
def test_find_one_by_id_is_a_find(cluster: senorita.Cluster, value: Any) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": value, "x": 1, "y": 2}, {"_id": "other", "x": 3}])
    (want,) = coll.find({"_id": value}).to_list()
    assert coll.find_one({"_id": value}) == want == {"_id": value, "x": 1, "y": 2}
    assert coll.find_one({"_id": value}, {"y": 0}) == {"_id": value, "x": 1}
    assert coll.find_one({"_id": value}, ["y"]) == {"_id": value, "y": 2}
    assert coll.find_one({"_id": "missing"}) is None
    assert cluster["db"]["nothing"].find_one({"_id": value}) is None


def test_equal_values_find_the_same_record(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    noon = dt.datetime(2020, 1, 1, 12, tzinfo=dt.UTC)
    coll.insert_many([{"_id": 1, "n": "one"}, {"_id": noon, "n": "noon"}])
    assert coll.find_one({"_id": 1.0}) == {"_id": 1, "n": "one"}
    elsewhere = dt.datetime(2020, 1, 1, 14, tzinfo=dt.timezone(dt.timedelta(hours=2)))
    assert coll.find_one({"_id": elsewhere}) == {"_id": noon, "n": "noon"}
    # What the fast path leaves to the planner answers as before.
    assert coll.find_one({"_id": True}) is None
    assert coll.find_one({"_id": 1, "n": "one"}) == {"_id": 1, "n": "one"}
    assert coll.find_one({"_id": float("nan")}) is None


def test_transactions_ttl_metrics_and_limits(cluster: senorita.Cluster) -> None:
    cluster._maintenance.stop()
    coll = cluster["db"]["c"]
    coll.create_index("seen", expire_after="1h")
    coll.insert_many([{"_id": 1, "seen": NOW - dt.timedelta(hours=2)}, {"_id": 2, "seen": NOW}])
    assert coll.find_one({"_id": 1}) is None  # expired: hidden at once
    assert coll.find_one({"_id": 2}) is not None
    with cluster.transaction() as txn:
        txn["db"]["c"].insert_one({"_id": 3})
        assert txn["db"]["c"].find_one({"_id": 3}) == {"_id": 3}  # its own write
        assert coll.find_one({"_id": 3}) is None  # not yet for others
    assert coll.find_one({"_id": 3}) == {"_id": 3}
    before = cluster.metrics()["operations"]["find"]["count"]
    coll.find_one({"_id": 2})
    assert cluster.metrics()["operations"]["find"]["count"] == before + 1
    with pytest.raises(ValidationError, match="timeout"):
        coll.find_one({"_id": 2}, timeout="never")
    with pytest.raises(ValidationError):
        coll.find_one({"_id": 2}, {"a": 1, "b": 0})  # a projection that mixes


def test_writes_by_id(cluster: senorita.Cluster) -> None:
    cluster._maintenance.stop()
    coll = cluster["db"]["c"]
    coll.create_index("email", unique=True)
    coll.create_index("seen", expire_after="1h")
    coll.insert_many([{"_id": i, "n": i, "email": f"{i}@x"} for i in range(5)])
    coll.insert_one({"_id": 9, "seen": NOW - dt.timedelta(hours=2)})
    assert coll.update_one({"_id": 1}, {"$inc": {"n": 10}}).modified_count == 1
    assert coll.find_one({"_id": 1}) == {"_id": 1, "n": 11, "email": "1@x"}
    assert coll.update_one({"_id": 9}, {"$set": {"n": 1}}).matched_count == 0  # expired
    assert coll.update_one({"_id": 1.0}, {"$set": {"m": 1}}).modified_count == 1
    assert coll.update_many({"_id": 2}, {"$set": {"m": 2}}).modified_count == 1
    assert coll.replace_one({"_id": 3}, {"email": "new@x"}).modified_count == 1
    with pytest.raises(DuplicateKeyError):
        coll.replace_one({"_id": 4}, {"email": "new@x"})
    after = ReturnDocument.AFTER
    got = coll.find_one_and_update({"_id": 4}, {"$set": {"k": 1}}, return_document=after)
    assert got == {"_id": 4, "n": 4, "email": "4@x", "k": 1}
    assert coll.find_one_and_delete({"_id": 0}) == {"_id": 0, "n": 0, "email": "0@x"}
    assert coll.delete_one({"_id": 0}).deleted_count == 0
    assert coll.delete_one({"_id": 9}).deleted_count == 0  # expired: already gone
    assert coll.update_one({"_id": 7}, {"$set": {"n": 7}}, upsert=True).upserted_id == 7
    assert coll.find_one({"_id": 7}) == {"_id": 7, "n": 7}
    with cluster.transaction() as txn:
        assert txn["db"]["c"].update_one({"_id": 7}, {"$inc": {"n": 1}}).modified_count == 1
        assert txn["db"]["c"].find_one({"_id": 7}) == {"_id": 7, "n": 8}
        assert coll.find_one({"_id": 7}) == {"_id": 7, "n": 7}
    assert coll.find_one({"_id": 7}) == {"_id": 7, "n": 8}
    assert coll.count() == 5
    assert cluster.check(deep=True)["ok"]  # the indexes agree with the records
