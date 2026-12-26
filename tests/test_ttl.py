"""Records that expire (M5 design, section 8)."""

from __future__ import annotations

import datetime as dt
import io
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import senorita
from senorita import (
    AlreadyExistsError,
    DuplicateKeyError,
    F,
    InvalidOperation,
    NotFound,
    ReturnDocument,
    ValidationError,
)
from senorita._client import _maintenance, transaction

from ._clusters import contents, create, wait_for

NOW = dt.datetime.now(dt.UTC)
HOUR = dt.timedelta(hours=1)
OLD, NEW = NOW - 2 * HOUR, NOW + 2 * HOUR


@pytest.fixture
def coll(cluster: senorita.Cluster) -> senorita.Collection:
    """Sessions that expire after an hour. Nobody deletes them meanwhile."""
    cluster._maintenance.stop()
    sessions = cluster["web"]["sessions"]
    sessions.create_index("seen", expire_after="1h")
    return sessions


def ids(records: Any) -> list[Any]:
    return sorted(record["_id"] for record in records)


# --- hidden at once ---------------------------------------------------------------------------


def test_what_expires(coll: senorita.Collection) -> None:
    now = dt.datetime.now(dt.UTC)  # not NOW: the tests before may have taken minutes
    coll.insert_many(
        [
            {"_id": "old", "seen": OLD},
            {"_id": "new", "seen": NEW},
            {"_id": "just before", "seen": now - HOUR + dt.timedelta(minutes=5)},
            {"_id": "no date"},
            {"_id": "not a date", "seen": "2001-01-01"},
            {"_id": "a day", "seen": dt.date(2001, 1, 1)},  # no time, so no moment
            {"_id": "null", "seen": None},
            {"_id": "one is old", "seen": [NEW, OLD, "x"]},
            {"_id": "none is old", "seen": [NEW, "x"]},
            {"_id": "nested", "seen": {"at": OLD}},
            {"_id": "empty", "seen": []},
        ]
    )
    gone = ["old", "one is old"]
    left = ids(coll.find())
    assert len(left) == 9 and not set(left) & set(gone)
    for key in gone:
        assert coll.find_one({"_id": key}) is None
    assert coll.count() == coll.count({"_id": senorita.trusted({"$exists": True})}) == 9
    assert ids(coll.find({"seen": OLD})) == []
    assert ids(coll.find({"seen": OLD}, hint="seen_1")) == []
    assert ids(coll.find(F.seen < now, hint="$natural")) == ["just before"]


def test_every_way_to_read(coll: senorita.Collection) -> None:
    coll.create_index("user")
    coll.insert_many([{"_id": i, "user": i % 4, "seen": OLD if i % 2 else NEW} for i in range(40)])
    left = list(range(0, 40, 2))
    assert ids(coll.find(sort=("user", -1))) == left
    assert ids(coll.find({"user": 1})) == []
    assert coll.count({"user": 1}) == 0 and coll.count({"user": 2}) == 10
    assert coll.count() == 20
    assert coll.distinct("user") == [0, 2]
    assert coll.aggregate([{"$group": {"_id": "$user", "n": {"$sum": 1}}}]).to_list() in (
        [{"_id": 0, "n": 10}, {"_id": 2, "n": 10}],
        [{"_id": 2, "n": 10}, {"_id": 0, "n": 10}],
    )
    users = coll.database["users"]
    users.insert_many([{"_id": i} for i in range(4)])
    joined = users.aggregate(
        [{"$lookup": {"from": "sessions", "localField": "_id", "foreignField": "user", "as": "s"}}]
    ).to_list()
    assert {doc["_id"]: len(doc["s"]) for doc in joined} == {0: 10, 1: 0, 2: 10, 3: 0}
    first = coll.find(sort="_id", limit=5)
    assert ids(first) == [0, 2, 4, 6, 8]
    assert ids(coll.find(sort="_id", limit=5, after=first.last_token)) == [10, 12, 14, 16, 18]
    out = io.StringIO()
    assert coll.export_ndjson(out) == 20
    assert [json.loads(line)["_id"] for line in out.getvalue().splitlines()] == left


def test_every_way_to_write(coll: senorita.Collection) -> None:
    coll.insert_many([{"_id": i, "seen": OLD if i % 2 else NEW} for i in range(20)])
    assert coll.update_many({}, {"$set": {"touched": True}}).matched_count == 10
    assert coll.update_one({"_id": 1}, {"$set": {"seen": NEW}}).matched_count == 0  # too late
    assert coll.replace_one({"_id": 3}, {"seen": NEW}).matched_count == 0
    assert coll.find_one_and_update({"_id": 5}, {"$set": {"x": 1}}) is None
    assert coll.find_one_and_delete({"_id": 7}) is None
    assert coll.delete_one({"_id": 9}).deleted_count == 0
    assert coll.delete_many(F._id < 10).deleted_count == 5
    assert coll.count() == 5
    # What is changed so that it is too old, goes, too.
    assert coll.update_one({"_id": 10}, {"$set": {"seen": OLD}}).modified_count == 1
    assert coll.find_one({"_id": 10}) is None
    # And the other way round: without a date it stays.
    assert coll.update_one({"_id": 12}, {"$unset": {"seen": ""}}).modified_count == 1
    assert coll.find_one({"_id": 12}) == {"_id": 12, "touched": True}


def test_expired_records_are_in_nobodys_way(coll: senorita.Collection) -> None:
    coll.create_index("token", unique=True)
    coll.insert_many([{"_id": i, "token": f"t{i}", "seen": OLD} for i in range(6)])
    coll.insert_one({"_id": 0, "token": "t0", "seen": NEW})  # the same _id and the same token
    coll.insert_one({"_id": 10, "token": "t1", "seen": NEW})  # another one's token
    assert coll.update_one({"_id": 0}, {"$set": {"token": "t2"}}).modified_count == 1
    upserted = coll.update_one({"_id": 3}, {"$set": {"seen": NEW}}, upsert=True)
    assert upserted.upserted_id == 3
    after = coll.find_one_and_update(
        {"token": "t4"},
        {"$set": {"seen": NEW}},
        upsert=True,
        return_document=ReturnDocument.AFTER,
    )
    assert after is not None and after["token"] == "t4" and after["_id"] != 4
    with pytest.raises(DuplicateKeyError):
        coll.insert_one({"_id": 3, "seen": NEW})
    with pytest.raises(DuplicateKeyError):
        coll.insert_one({"_id": 99, "token": "t1", "seen": NEW})
    assert {r["token"] for r in coll.find({"token": senorita.trusted({"$exists": True})})} == {
        "t1",
        "t2",
        "t4",
    }
    assert coll.count() == 4
    assert coll.database.cluster.check(deep=True)["ok"]


def test_expired_records_that_change_places_in_a_batch(coll: senorita.Collection) -> None:
    coll.create_index("token", unique=True)
    coll.insert_many([{"_id": i, "token": f"t{i}", "seen": OLD} for i in range(3)])
    with pytest.raises(DuplicateKeyError):  # the first one is no longer an expired one
        coll.insert_many([{"_id": 0, "token": "t0"}, {"_id": 5, "token": "t0"}])
    assert ids(coll.find()) == []
    # The first one makes way for the second, and comes back with another value.
    coll.insert_many([{"_id": 6, "token": "t1"}, {"_id": 1, "token": "t7"}])
    assert {d["_id"]: d["token"] for d in coll.find()} == {6: "t1", 1: "t7"}
    for token, key in (("t1", 6), ("t7", 1)):
        assert ids(coll.find({"token": token})) == [key]
    assert coll.database.cluster.check(deep=True)["ok"]


@pytest.mark.parametrize("keys", [(1, 2), (2, 1)])
def test_a_unique_index_on_records_that_have_expired(
    coll: senorita.Collection, keys: tuple[int, int]
) -> None:
    """Nobody sees them, so they are no reason to refuse it."""
    expired, seen = keys
    coll.create_index("other")
    coll.insert_many(
        [
            {"_id": expired, "token": ["a", "b"], "seen": OLD, "other": 1},
            {"_id": seen, "token": ["b", "c"], "seen": NEW, "other": 2},
            {"_id": 3, "token": "d", "seen": OLD},
        ]
    )
    coll.create_index("token", unique=True)
    assert coll.database.cluster.check(deep=True)["ok"]
    assert ids(coll.find(t"'b' in token")) == [seen]
    coll.insert_one({"_id": 4, "token": "a"})
    assert ids(coll.find()) == sorted([seen, 4])


def test_counting_with_expired_ones(coll: senorita.Collection) -> None:
    coll.insert_many([{"_id": i, "seen": OLD if i % 3 else NEW} for i in range(3000)])
    assert coll.count() == coll.count({}) == 1000
    coll.create_index([("used", senorita.DESC)], expire_after="2h")
    coll.insert_many([{"_id": -i, "seen": OLD, "used": OLD - HOUR} for i in range(1, 6)])
    assert coll.count() == 1000  # five of them twice
    coll.insert_one({"_id": -6, "seen": NEW, "used": OLD - HOUR})
    assert coll.count() == 1000
    other = coll.database["other"]
    other.create_index("seen", expire_after="1h")
    other.insert_many([{"_id": 1, "seen": [OLD, OLD - HOUR, NEW]}, {"_id": 2, "seen": NEW}])
    assert other.count() == 1  # with three entries


def test_transactions_see_the_time_of_their_start(
    coll: senorita.Collection, monkeypatch: pytest.MonkeyPatch
) -> None:
    coll.insert_one({"_id": 1, "seen": NOW + dt.timedelta(minutes=1)})
    later = NOW + HOUR + dt.timedelta(minutes=2)

    clock = SimpleNamespace(now=lambda tz: later)
    with coll.database.cluster.transaction() as txn:
        inside = txn["web"]["sessions"]
        assert inside.count() == 1
        monkeypatch.setattr(transaction, "_dt", SimpleNamespace(datetime=clock, UTC=dt.UTC))
        assert coll.count() == 0  # it expired...
        assert inside.count() == 1  # ...but not for this one
        assert inside.find_one({"_id": 1}) is not None


# --- the index and its settings ---------------------------------------------------------------


def test_creating_it(coll: senorita.Collection) -> None:
    assert coll.list_indexes()[1] == {
        "name": "seen_1",
        "key": [("seen", 1)],
        "unique": False,
        "multikey": False,
        "expire_after": 3600.0,
    }
    assert coll.create_index("seen", expire_after=3600) == "seen_1"  # the same again
    with pytest.raises(AlreadyExistsError, match="set_expire_after"):
        coll.create_index("seen", expire_after="2h")
    with pytest.raises(AlreadyExistsError):
        coll.create_index("seen")
    for keys in ([("a", 1), ("b", 1)], "_id"):
        with pytest.raises(ValidationError, match="one field, which is not _id"):
            coll.create_index(keys, expire_after=5)
    wrong: list[Any] = [0, -5, "soon", "inf", float("nan"), True, {"a": 1}]
    for value in wrong:
        with pytest.raises(ValidationError, match="expire_after must be"):
            coll.create_index("other", expire_after=value)
    assert len(coll.list_indexes()) == 2


def test_changing_it(coll: senorita.Collection) -> None:
    coll.insert_many([{"_id": 1, "seen": OLD}, {"_id": 2, "seen": NEW}])
    assert ids(coll.find()) == [2]
    coll.set_expire_after("seen_1", "3h")
    assert ids(coll.find()) == [1, 2]
    coll.set_expire_after("seen_1", 60)
    assert ids(coll.find()) == [2]
    coll.set_expire_after("seen_1", None)
    assert ids(coll.find()) == [1, 2]
    assert "expire_after" not in coll.list_indexes()[1]
    coll.set_expire_after("seen_1", 60)
    coll.drop_index("seen_1")  # without the index, nothing expires
    assert ids(coll.find()) == [1, 2]
    with pytest.raises(NotFound):
        coll.set_expire_after("seen_1", 5)
    coll.create_index([("a", 1), ("b", 1)])
    with pytest.raises(ValidationError, match="one field"):
        coll.set_expire_after("a_1_b_1", 5)
    with coll.database.cluster.transaction() as txn, pytest.raises(InvalidOperation):
        txn["web"]["sessions"].set_expire_after("a_1_b_1", 5)


@pytest.mark.parametrize("seconds", [1e300, 5000 * 365 * 86_400.0])
def test_a_time_longer_than_the_calendar(cluster: senorita.Cluster, seconds: float) -> None:
    """Such a record is older than any date can say, so none is."""
    coll = cluster["web"]["sessions"]
    coll.create_index("seen", expire_after=seconds)
    first = dt.datetime.min.replace(tzinfo=dt.UTC)
    coll.insert_many([{"_id": 1, "seen": first}, {"_id": 2, "seen": OLD}])
    assert coll.count() == 2 and ids(coll.find()) == [1, 2]
    assert coll._delete_expired(10) == 0


def test_an_index_on_old_records(cluster: senorita.Cluster) -> None:
    """Descending, and for records that were there before it."""
    cluster._maintenance.stop()
    coll = cluster["web"]["old"]
    coll.insert_many([{"_id": i, "at": OLD if i % 3 else NEW} for i in range(1500)])
    coll.create_index([("at", -1)], expire_after="90m")
    assert coll.count() == 500
    assert coll._delete_expired(10_000) == 1000
    assert coll.count() == 500 and coll.stats()["records"] == 500
    assert cluster.check(deep=True)["ok"]


# --- deleted soon -----------------------------------------------------------------------------


def test_deleting_in_batches(coll: senorita.Collection) -> None:
    coll.create_index("n")
    coll.insert_many([{"_id": i, "n": i, "seen": OLD} for i in range(25)])
    coll.insert_many([{"_id": 100 + i, "n": i, "seen": [OLD, OLD - HOUR]} for i in range(5)])
    coll.insert_one({"_id": "stays", "seen": NEW})
    assert [coll._delete_expired(12) for _ in range(4)] == [12, 12, 6, 0]
    assert coll.stats()["records"] == 1
    assert coll.database.cluster.check(deep=True)["ok"]
    assert coll.database["nothing"]._delete_expired(5) == 0


def test_how_long_a_round_deletes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Batch by batch, until its time is over. If there is more, the next round goes on
    at once."""
    now, batches = 1000.0, []
    real = senorita.Collection._delete_expired

    def delete(coll: senorita.Collection, most: int) -> int:
        nonlocal now
        now += _maintenance._SECONDS / 2.5
        batches.append(real(coll, most))
        return batches[-1]

    with senorita.open_cluster() as cluster:
        upkeep = cluster._maintenance
        upkeep.stop()
        sessions = cluster["web"]["sessions"]
        sessions.create_index("seen", expire_after="1h")
        sessions.insert_many([{"_id": i, "seen": OLD} for i in range(45)])
        monkeypatch.setattr(_maintenance, "time", SimpleNamespace(monotonic=lambda: now))
        monkeypatch.setattr(_maintenance, "_EXPIRY_BATCH", 10)
        monkeypatch.setattr(senorita.Collection, "_delete_expired", delete)
        upkeep._expire_records(cluster)
        assert batches == [10, 10, 10]
        upkeep._expire_records(cluster)
        assert batches == [10, 10, 10, 10, 5]
        upkeep._expire_records(cluster)  # it is too early
        assert len(batches) == 5
        now += _maintenance._EXPIRY_PAUSE
        upkeep._expire_records(cluster)
        assert batches[5:] == [0]


@pytest.fixture
def quick(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_maintenance, "INTERVAL", 0.05)
    monkeypatch.setattr(_maintenance, "_EXPIRY_PAUSE", 0.1)


@pytest.mark.parametrize("engine", ["memory", "btree"])
def test_the_background_deletes_them(tmp_path: Path, engine: str, quick: None) -> None:
    with senorita.open_cluster() if engine == "memory" else create(tmp_path / "c") as cluster:
        for name in ("a", "b"):
            coll = cluster["web"][name]
            coll.create_index("at", expire_after=1)
            coll.insert_many([{"_id": i, "at": OLD if i % 2 else NEW} for i in range(3000)])
        cluster["web"]["c"].insert_many([{"_id": i, "at": OLD} for i in range(10)])
        wait_for(lambda: cluster.metrics()["expired_deleted"] == 3000)
        for name in ("a", "b"):
            assert cluster["web"][name].stats()["records"] == 1500
        assert cluster["web"]["c"].count() == 10
        assert cluster._maintenance.failures == 0
        soon = cluster["web"]["a"]
        soon.insert_one({"_id": "soon", "at": dt.datetime.now(dt.UTC)})
        assert soon.find_one({"_id": "soon"}) is not None
        wait_for(lambda: soon.find_one({"_id": "soon"}) is None)
        wait_for(lambda: cluster.metrics()["expired_deleted"] == 3001)


def test_deleting_while_others_write(tmp_path: Path, quick: None) -> None:
    """Records that are written again in time must not go."""
    with create(tmp_path / "c") as cluster:
        coll = cluster["web"]["sessions"]
        coll.create_index("at", expire_after="1h")
        coll.create_index("key", unique=True)
        for round_no in range(30):
            coll.insert_many(
                [{"_id": i, "key": f"k{i}", "at": OLD, "round": round_no} for i in range(40)]
            )
            # Each takes the place of an expired one, which somebody else may
            # be deleting right now.
            for i in range(0, 40, 5):
                coll.insert_one({"_id": i, "key": f"k{i}", "at": NEW, "round": round_no})
            assert coll.count() == 8
            assert coll.delete_many({}).deleted_count == 8
        assert cluster._maintenance.failures == 0
        assert cluster.check(deep=True)["ok"]


# --- compared with a simple model -------------------------------------------------------------


moments = st.sampled_from([OLD, NEW, NOW - 3 * HOUR, None, "text", [NEW, OLD], [NEW], []])
actions = st.lists(
    st.one_of(
        st.tuples(st.just("insert"), st.integers(0, 8), moments, st.integers(0, 4)),
        st.tuples(st.just("touch"), st.integers(0, 8), moments, st.integers(0, 4)),
        st.tuples(st.just("count"), st.integers(0, 8), st.none(), st.just(0)),
        st.tuples(st.just("delete"), st.integers(0, 4), st.none(), st.just(0)),
        st.tuples(st.just("reap"), st.integers(1, 5), st.none(), st.just(0)),
    ),
    max_size=40,
)


def live(record: dict[str, Any]) -> bool:
    at = record.get("at")
    dates = [v for v in (at if isinstance(at, list) else [at]) if isinstance(v, dt.datetime)]
    return not any(date <= NOW - HOUR for date in dates)


@settings(max_examples=60, suppress_health_check=[HealthCheck.too_slow])
@given(actions=actions)
def test_like_a_collection_without_the_expired_ones(actions: list[Any]) -> None:
    with senorita.open_cluster() as cluster:
        cluster._maintenance.stop()
        coll = cluster["db"]["c"]
        coll.create_index("at", expire_after="1h")
        coll.create_index("u", unique=True)
        model: dict[int, dict[str, Any]] = {}  # only what can be seen

        def taken(u: int, by: int) -> bool:
            return any(r.get("u") == u and key != by for key, r in model.items())

        for action, n, at, u in actions:
            if action == "insert":
                record = {"_id": n, "at": at, "u": u}
                if n in model or taken(u, n):
                    with pytest.raises(DuplicateKeyError):
                        coll.insert_one(record)
                else:
                    coll.insert_one(record)
                    if live(record):
                        model[n] = record
            elif action == "touch":
                change = {"$set": {"at": at, "u": u}}
                if n in model and taken(u, n):
                    with pytest.raises(DuplicateKeyError):
                        coll.update_one({"_id": n}, change)
                    continue
                assert coll.update_one({"_id": n}, change).matched_count == (n in model)
                if n in model:
                    model[n] |= {"at": at, "u": u}
                    if not live(model[n]):
                        del model[n]
            elif action == "count":  # nothing that an index knows, unless it is a new record
                done = coll.update_one({"_id": n}, {"$inc": {"times": 1}}, upsert=True)
                assert done.matched_count == (n in model)
                model.setdefault(n, {"_id": n, "times": 0}).setdefault("times", 0)
                model[n]["times"] += 1
            elif action == "delete":
                gone = [key for key, r in model.items() if r.get("u") == n]
                assert coll.delete_many({"u": n}).deleted_count == len(gone)
                for key in gone:
                    del model[key]
            else:
                coll._delete_expired(n)
            assert contents(cluster) == {"db.c": model}
            assert coll.count() == len(model)
        assert cluster.check(deep=True)["ok"]
        while coll._delete_expired(3):
            pass
        assert coll.stats()["records"] == len(model)
        assert cluster.check(deep=True)["ok"]
