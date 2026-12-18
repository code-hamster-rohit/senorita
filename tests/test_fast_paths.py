"""Fast paths for simple operations (M6 design, step 2). They must answer, count
and fail exactly as the general path does."""

from __future__ import annotations

import datetime as dt
import uuid
from typing import Any

import pytest

import senorita
from senorita import ValidationError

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
