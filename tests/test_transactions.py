"""Multi-record transactions with snapshot isolation (both engines)."""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import (
    DuplicateKeyError,
    F,
    InvalidOperation,
    Transaction,
    TransactionTooLarge,
    WriteConflict,
)
from senorita.storage import Snapshot, WriteBatch

from .conftest import DISK_CONFIG


def balances(coll: senorita.Collection) -> dict[str, int]:
    return {d["_id"]: d["balance"] for d in coll.find()}


@pytest.fixture
def accounts(cluster: senorita.Cluster) -> senorita.Collection:
    coll = cluster["bank"]["accounts"]
    coll.insert_many([{"_id": n, "balance": 100} for n in ("alice", "bob", "carol")])
    return coll


# --- commit and rollback -------------------------------------------------------------


def test_commit_applies_every_write_at_once(cluster: senorita.Cluster) -> None:
    with cluster.transaction() as txn:
        txn["shop"]["orders"].insert_one({"_id": 1, "total": 5})
        txn["shop"]["items"].insert_many([{"_id": 1}, {"_id": 2}])
        txn["crm"]["leads"].insert_one({"_id": "x"})
        # Nothing is visible outside the transaction before it commits.
        assert cluster.list_databases() == []
        assert cluster["shop"]["orders"].count() == 0
    assert cluster.list_databases() == ["crm", "shop"]
    assert cluster["shop"]["items"].count() == 2
    assert cluster["crm"]["leads"].find_one({}) == {"_id": "x"}
    assert not txn.active


def test_an_exception_rolls_back(accounts: senorita.Collection) -> None:
    cluster = accounts.database.cluster

    def fails_midway() -> None:
        with cluster.transaction() as txn:
            txn["bank"]["accounts"].update_one({"_id": "alice"}, {"$inc": {"balance": -50}})
            txn["bank"]["other"].insert_one({})
            _ = 1 / 0

    with pytest.raises(ZeroDivisionError):
        fails_midway()
    assert balances(accounts)["alice"] == 100
    assert cluster["bank"].list_collections() == ["accounts"]


def test_rollback_and_finished_transactions(accounts: senorita.Collection) -> None:
    cluster = accounts.database.cluster
    txn = cluster.transaction()
    txn["bank"]["accounts"].delete_many({})
    txn.rollback()
    txn.rollback()  # idempotent
    assert accounts.count() == 3
    for use in (
        lambda: txn["bank"]["accounts"].insert_one({}),
        lambda: txn["bank"]["accounts"].find_one({}),
        txn.commit,
    ):
        with pytest.raises(InvalidOperation, match="over"):
            use()

    done = cluster.transaction()
    done.commit()  # an empty transaction commits nothing
    with pytest.raises(InvalidOperation):
        done.commit()


def test_a_block_whose_transaction_ends_in_it(accounts: senorita.Collection) -> None:
    cluster = accounts.database.cluster
    with cluster.transaction() as txn:
        txn["bank"]["accounts"].delete_many({})
        txn.rollback()
    assert not txn.active
    assert accounts.count() == 3
    with cluster.transaction() as txn:
        txn["bank"]["accounts"].delete_one({"_id": "alice"})
        txn.commit()
        assert accounts.count() == 2
    with cluster.transaction() as txn:
        txn.rollback()
        with pytest.raises(InvalidOperation, match="over"):
            txn["bank"]["accounts"].delete_many({})
    assert accounts.count() == 2


# --- reads inside a transaction --------------------------------------------------------


def test_reads_see_the_transactions_own_writes(accounts: senorita.Collection) -> None:
    cluster = accounts.database.cluster
    with cluster.transaction() as txn:
        mine = txn["bank"]["accounts"]
        mine.insert_one({"_id": "dave", "balance": 7})
        mine.update_one({"_id": "alice"}, {"$set": {"balance": 1}})
        mine.delete_one({"_id": "bob"})
        assert balances(mine) == {"alice": 1, "carol": 100, "dave": 7}
        assert mine.count() == 3
        assert mine.count(F.balance < 50) == 2
        assert mine.find_one({"_id": "bob"}) is None
        assert [d["_id"] for d in mine.find(sort="balance", limit=2)] == ["alice", "dave"]
        assert mine.distinct("balance") == [1, 7, 100]
        total = list(mine.aggregate([{"$group": {"_id": None, "sum": {"$sum": "$balance"}}}]))
        assert total == [{"_id": None, "sum": 108}]
        # The cluster still sees the committed state.
        assert balances(accounts) == {"alice": 100, "bob": 100, "carol": 100}
    assert balances(accounts) == {"alice": 1, "carol": 100, "dave": 7}


def test_a_transaction_reads_one_moment(accounts: senorita.Collection) -> None:
    cluster = accounts.database.cluster
    with cluster.transaction() as txn:
        mine = txn["bank"]["accounts"]
        assert mine.find_one({"_id": "alice"})["balance"] == 100  # type: ignore[index]
        accounts.update_one({"_id": "alice"}, {"$set": {"balance": 0}})
        accounts.insert_one({"_id": "eve", "balance": 1})
        # Repeatable reads, and no phantoms, until the transaction ends.
        assert mine.find_one({"_id": "alice"})["balance"] == 100  # type: ignore[index]
        assert mine.count() == 3
    assert balances(accounts)["alice"] == 0


def test_cursors_in_a_transaction_do_not_see_later_writes(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i} for i in range(5)])
    with cluster.transaction() as txn:
        mine = txn["db"]["c"]
        cursor = mine.find(sort="_id")
        assert next(cursor)["_id"] == 0
        mine.insert_many([{"_id": i} for i in range(5, 10)])
        mine.delete_one({"_id": 3})
        assert [d["_id"] for d in cursor] == [1, 2, 3, 4]  # frozen when it started
        assert [d["_id"] for d in mine.find(sort="_id")] == [0, 1, 2, 4, 5, 6, 7, 8, 9]


# --- conflicts -----------------------------------------------------------------------


def test_first_committer_wins(accounts: senorita.Collection) -> None:
    cluster = accounts.database.cluster
    first, second = cluster.transaction(), cluster.transaction()
    first["bank"]["accounts"].update_one({"_id": "alice"}, {"$inc": {"balance": 10}})
    second["bank"]["accounts"].update_one({"_id": "alice"}, {"$inc": {"balance": 20}})
    second["bank"]["accounts"].insert_one({"_id": "zed", "balance": 0})
    first.commit()
    with pytest.raises(WriteConflict) as conflict:
        second.commit()
    assert conflict.value.retryable
    assert not second.active
    assert balances(accounts) == {"alice": 110, "bob": 100, "carol": 100}  # no "zed"

    # A single operation committed meanwhile wins the same way.
    def overtaken() -> None:
        with cluster.transaction() as txn:
            txn["bank"]["accounts"].delete_one({"_id": "bob"})
            accounts.update_one({"_id": "bob"}, {"$set": {"balance": 5}})

    with pytest.raises(WriteConflict):
        overtaken()
    assert balances(accounts)["bob"] == 5


def test_disjoint_transactions_both_commit(accounts: senorita.Collection) -> None:
    cluster = accounts.database.cluster
    one, two = cluster.transaction(), cluster.transaction()
    one["bank"]["accounts"].update_one({"_id": "alice"}, {"$set": {"balance": 1}})
    two["bank"]["accounts"].update_one({"_id": "bob"}, {"$set": {"balance": 2}})
    two["bank"]["accounts"].insert_one({"_id": "dan", "balance": 3})
    one.commit()
    two.commit()
    assert balances(accounts) == {"alice": 1, "bob": 2, "carol": 100, "dan": 3}


def test_write_skew_is_possible_under_snapshot_isolation(cluster: senorita.Cluster) -> None:
    """The anomaly snapshot isolation allows (plan 8.6): two transactions
    each check that someone else stays on call, then both go off call."""
    doctors = cluster["hospital"]["doctors"]
    doctors.insert_many([{"_id": "a", "on_call": True}, {"_id": "b", "on_call": True}])
    one, two = cluster.transaction(), cluster.transaction()
    for txn, me in ((one, "a"), (two, "b")):
        mine = txn["hospital"]["doctors"]
        if mine.count({"on_call": True}) >= 2:
            mine.update_one({"_id": me}, {"$set": {"on_call": False}})
    one.commit()
    two.commit()  # no write-write conflict: each wrote a different record
    assert doctors.count({"on_call": True}) == 0


def test_unique_values_conflict_across_transactions(cluster: senorita.Cluster) -> None:
    users = cluster["app"]["users"]
    users.create_index("email", unique=True)
    one, two = cluster.transaction(), cluster.transaction()
    one["app"]["users"].insert_one({"email": "a@x"})
    two["app"]["users"].insert_one({"email": "a@x"})  # neither sees the other yet
    one.commit()
    with pytest.raises(WriteConflict):
        two.commit()
    # Run again, the second sees the first one's record.
    with pytest.raises(DuplicateKeyError), cluster.transaction() as txn:
        txn["app"]["users"].insert_one({"email": "a@x"})
    assert users.count() == 1
    # Those without a value are in nobody's way.
    one, two = cluster.transaction(), cluster.transaction()
    one["app"]["users"].insert_one({"name": "Ravi"})
    two["app"]["users"].insert_one({"name": "Meera"})
    one.commit()
    two.commit()
    assert users.count({"email": None}) == 2


def test_first_writes_into_a_new_collection_conflict_only_on_their_keys(
    cluster: senorita.Cluster,
) -> None:
    # A collection's tree and its indexes' trees are made with them (M7
    # design, step 4), so the first records of two transactions go in together.
    users = cluster["app"]["users"]
    users.create_index("name")
    one, two = cluster.transaction(), cluster.transaction()
    one["app"]["users"].insert_one({"_id": 1, "name": "a"})
    two["app"]["users"].insert_one({"_id": 2, "name": "b"})
    one.commit()
    two.commit()
    assert sorted(d["_id"] for d in users.find({"name": senorita.trusted({"$gt": ""})})) == [1, 2]
    cluster["app"].create_collection("plain")
    one, two = cluster.transaction(), cluster.transaction()
    one["app"]["plain"].insert_one({"_id": 1})
    two["app"]["plain"].insert_one({"_id": 2})
    one.commit()
    two.commit()
    assert cluster["app"]["plain"].count() == 2
    # The same key still conflicts.
    one, two = cluster.transaction(), cluster.transaction()
    one["app"]["plain"].insert_one({"_id": 3, "by": "one"})
    two["app"]["plain"].insert_one({"_id": 3, "by": "two"})
    one.commit()
    with pytest.raises(WriteConflict):
        two.commit()


def test_a_failed_operation_leaves_the_transaction_usable(cluster: senorita.Cluster) -> None:
    users = cluster["app"]["users"]
    users.insert_one({"_id": 1})
    with cluster.transaction() as txn:
        mine = txn["app"]["users"]
        mine.insert_one({"_id": 2})
        with pytest.raises(DuplicateKeyError):
            mine.insert_many([{"_id": 3}, {"_id": 1}])  # all or nothing
        mine.insert_one({"_id": 4})
    assert sorted(d["_id"] for d in users.find()) == [1, 2, 4]


# --- run_transaction ---------------------------------------------------------------------


def transfer(txn: Transaction, src: str, dst: str, amount: int) -> int:
    accounts = txn["bank"]["accounts"]
    balance = accounts.find_one({"_id": src})["balance"]  # type: ignore[index]
    if balance < amount:
        raise ValueError("insufficient funds")
    accounts.update_one({"_id": src}, {"$inc": {"balance": -amount}})
    accounts.update_one({"_id": dst}, {"$inc": {"balance": amount}})
    return int(balance - amount)


def test_run_transaction_retries_conflicts(accounts: senorita.Collection) -> None:
    cluster = accounts.database.cluster
    calls = 0

    def flaky(txn: Transaction) -> int:
        nonlocal calls
        calls += 1
        left = transfer(txn, "alice", "bob", 10)
        if calls == 1:  # someone else updates alice meanwhile
            accounts.update_one({"_id": "alice"}, {"$inc": {"balance": 1}})
        return left

    assert cluster.run_transaction(flaky) == 91
    assert calls == 2
    assert balances(accounts) == {"alice": 91, "bob": 110, "carol": 100}


def test_run_transaction_passes_arguments_and_does_not_retry_errors(
    accounts: senorita.Collection,
) -> None:
    cluster = accounts.database.cluster
    assert cluster.run_transaction(transfer, "alice", "bob", 30) == 70
    with pytest.raises(ValueError, match="insufficient"):
        cluster.run_transaction(transfer, "carol", "bob", 1000)
    assert balances(accounts) == {"alice": 70, "bob": 130, "carol": 100}
    with pytest.raises(senorita.ValidationError):
        cluster.run_transaction(transfer, "a", "b", 1, max_retries=-1)


def test_run_transaction_gives_up_after_max_retries(accounts: senorita.Collection) -> None:
    cluster = accounts.database.cluster
    calls = 0

    def always_conflicts(txn: Transaction) -> None:
        nonlocal calls
        calls += 1
        txn["bank"]["accounts"].update_one({"_id": "alice"}, {"$inc": {"balance": 1}})
        accounts.update_one({"_id": "alice"}, {"$inc": {"balance": 1}})

    with pytest.raises(WriteConflict):
        cluster.run_transaction(always_conflicts, max_retries=2)
    assert calls == 3


def test_backoff_stays_capped_after_many_attempts(monkeypatch: pytest.MonkeyPatch) -> None:
    from senorita._client import transaction

    slept: list[float] = []
    monkeypatch.setattr(transaction.time, "sleep", slept.append)
    for attempt in (0, 1, 10, 2_000, 1_000_000):  # 2**2000 overflowed a float
        transaction._backoff(attempt)
    assert all(0 <= s <= transaction._BACKOFF_CAP for s in slept)


# --- schema changes and limits -------------------------------------------------------


def test_collections_and_databases_change_inside_transactions(cluster: senorita.Cluster) -> None:
    cluster["db"]["old"].insert_one({"_id": 1})

    def changes_then_fails() -> None:
        with cluster.transaction() as txn:
            txn["db"].create_collection("made")
            txn["db"]["old"].rename("new")
            txn["other"]["c"].insert_one({})
            assert txn["db"].list_collections() == ["made", "new"]
            assert txn.list_databases() == ["db", "other"]
            raise RuntimeError("roll back")

    with pytest.raises(RuntimeError):
        changes_then_fails()
    assert cluster["db"].list_collections() == ["old"]
    assert cluster.list_databases() == ["db"]

    with cluster.transaction() as txn:
        txn["db"]["old"].rename("new")
        assert txn["db"]["new"].find_one({}) == {"_id": 1}
        txn["db"]["new"].truncate()
        txn["gone"].drop()
    assert cluster["db"]["new"].count() == 0
    assert cluster["db"].list_collections() == ["new"]


def test_index_changes_are_refused_inside_transactions(cluster: senorita.Cluster) -> None:
    cluster["db"]["c"].create_index("n")
    with cluster.transaction() as txn:
        coll = txn["db"]["c"]
        with pytest.raises(InvalidOperation, match="inside a transaction"):
            coll.create_index("m")
        with pytest.raises(InvalidOperation, match="inside a transaction"):
            coll.drop_index("n_1")
        coll.insert_one({"n": 5})  # writes still maintain the indexes
    assert cluster["db"]["c"].find_one({"n": 5}) is not None


def test_transaction_too_large(tmp_path: Path) -> None:
    with senorita.open_cluster(max_write_set="4KiB") as cluster:
        with cluster.transaction() as txn:
            coll = txn["db"]["c"]
            coll.insert_one({"_id": 1, "blob": b"x" * 1000})
            with pytest.raises(TransactionTooLarge, match="max_write_set"):
                coll.insert_one({"_id": 2, "blob": b"x" * 5000})
            assert coll.count() == 1  # the oversized write was not staged
        assert cluster["db"]["c"].count() == 1


def test_a_transaction_belongs_to_one_thread(cluster: senorita.Cluster) -> None:
    txn = cluster.transaction()
    inside, release = threading.Event(), threading.Event()

    def slow(view: Snapshot, batch: WriteBatch) -> None:
        inside.set()
        release.wait(10)

    worker = threading.Thread(target=txn._write, args=(slow,))
    worker.start()
    try:
        inside.wait(10)
        with pytest.raises(InvalidOperation, match="one thread"):
            txn["db"]["c"].insert_one({})
    finally:
        release.set()
        worker.join()
    txn["db"]["c"].insert_one({})  # fine once the other thread is done
    txn.commit()
    assert cluster["db"]["c"].count() == 1


def test_transactions_on_a_closed_cluster(tmp_path: Path) -> None:
    cluster = senorita.open_cluster(tmp_path / "c", create=True, config=DISK_CONFIG)
    txn = cluster.transaction()
    txn["db"]["c"].insert_one({})
    cluster.close()
    with pytest.raises(InvalidOperation):
        txn.commit()
    with pytest.raises(InvalidOperation):
        cluster.transaction()


def test_repr(cluster: senorita.Cluster) -> None:
    with cluster.transaction() as txn:
        assert "active" in repr(txn)
        db: Any = txn["db"]
        assert "transaction" in repr(db)
    assert "committed" in repr(txn)
