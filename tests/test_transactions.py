"""Multi-record transactions with snapshot isolation (both engines)."""

from __future__ import annotations

import contextlib
import os
import random
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import (
    DuplicateKeyError,
    F,
    InvalidOperation,
    Transaction,
    TransactionExpired,
    TransactionTooLarge,
    WriteConflict,
)
from senorita._client import transaction as transaction_module
from senorita.storage import Snapshot, WriteBatch
from senorita.storage._pmap import SortedMap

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


def test_the_last_attempt_of_run_transaction_runs_alone(accounts: senorita.Collection) -> None:
    """However few there are, so that it succeeds."""
    others: list[threading.Thread] = []

    def double(txn: Transaction) -> None:
        own = txn["bank"]["accounts"]
        balance = own.find_one({"_id": "alice"})["balance"]  # type: ignore[index]
        change = {"$inc": {"balance": 1}}
        other = threading.Thread(target=accounts.update_one, args=({"_id": "alice"}, change))
        other.start()
        other.join(0.3)  # the second one waits for us
        others.append(other)
        own.update_one({"_id": "alice"}, {"$set": {"balance": 2 * balance}})

    accounts.database.cluster.run_transaction(double, max_retries=1)
    for other in others:
        other.join()
    assert len(others) == 2
    assert balances(accounts)["alice"] == 2 * (100 + 1) + 1


def test_an_operation_that_runs_alone_can_conflict_too() -> None:
    """With a function that ran alone for too long, and commits now."""
    tries = 0

    def op(view: Any, batch: WriteBatch) -> None:
        nonlocal tries
        tries += 1
        if tries <= transaction_module.OPTIMISTIC_ATTEMPTS + 2:
            # By the same thread, which the gate lets through.
            cluster._auto._write(lambda view, batch: batch.put(TREE, b"key", b"theirs"))
        batch.put(TREE, b"key", b"ours")

    with senorita.open_cluster() as cluster:
        cluster._auto._write(op)
        assert tries == transaction_module.OPTIMISTIC_ATTEMPTS + 3
        with cluster._snapshot() as view:
            assert view.get(TREE, b"key") == b"ours"


def test_those_who_waited_go_before_the_next_that_runs_alone() -> None:
    """So one after another that runs alone does not keep the others out."""
    for _ in range(20):
        gate = transaction_module._Gate()
        order: list[str] = []
        first = gate.enter_exclusive()
        assert first is not None

        def alone(gate: Any = gate, order: list[str] = order) -> None:
            held = gate.enter_exclusive()
            order.append("alone")
            gate.exit_exclusive(held)

        def shared(gate: Any = gate, order: list[str] = order) -> None:
            gate.enter_shared()
            order.append("shared")
            gate.exit_shared()

        threads = [threading.Thread(target=work) for work in (alone, shared, shared, shared)]
        for number, thread in enumerate(threads):
            thread.start()
            while gate._waiting + gate._queue <= number:
                time.sleep(0.0002)
        gate.exit_exclusive(first)
        for thread in threads:
            thread.join(30)
        assert order == ["shared", "shared", "shared", "alone"]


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


def test_an_index_that_is_made_meanwhile(cluster: senorita.Cluster) -> None:
    """The transaction does not know it, so what it has written would be missing there."""
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 1, "n": 1})
    txn = cluster.transaction()
    txn["db"]["c"].insert_one({"_id": 2, "n": 2})
    coll.create_index("n")
    with pytest.raises(WriteConflict):
        txn.commit()
    assert coll.count({"n": 2}) == 0
    assert cluster.check(deep=True)["ok"]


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


def test_run_transaction_refuses_async_functions(cluster: senorita.Cluster) -> None:
    """What they do would come after the transaction."""
    if isinstance(cluster, senorita.Cluster):

        async def work(txn: Transaction) -> None:
            raise AssertionError("it must not run")

        with pytest.raises(InvalidOperation, match="'work' gave back a coroutine"):
            cluster.run_transaction(work)


def test_a_transaction_whose_time_ends_while_its_commit_waits(cluster: senorita.Cluster) -> None:
    """Somebody else runs alone just then."""
    txn = cluster.transaction()
    txn["db"]["c"].insert_one({"_id": 1})
    gate = cluster._gate
    alone = gate.enter_exclusive()
    assert alone is not None
    errors: list[BaseException] = []

    def commit() -> None:
        try:
            txn.commit()
        except BaseException as error:
            errors.append(error)

    worker = threading.Thread(target=commit)
    worker.start()
    try:
        while not gate._queue:
            pass
        txn._snapshot.expire("its time is over")  # as the maintenance thread does
    finally:
        gate.exit_exclusive(alone)
        worker.join()
    (error,) = errors
    assert isinstance(error, TransactionExpired) and "max_txn_duration" in str(error)
    assert cluster["db"]["c"].count() == 0
    assert "expired" in repr(txn)


def test_a_block_whose_transaction_has_expired(cluster: senorita.Cluster) -> None:
    """Its end says so, also if the block has caught the error: nothing was stored."""
    txn = cluster.transaction()
    txn["db"]["c"].insert_one({"_id": 1})
    txn._snapshot.expire("its time is over")  # as the maintenance thread does
    with pytest.raises(TransactionExpired), txn, contextlib.suppress(TransactionExpired):
        txn["db"]["c"].count()
    assert cluster["db"]["c"].count() == 0


def test_an_interruption_ends_the_transaction(
    cluster: senorita.Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Half of an operation must not be committed: a record without its entries in
    the indexes, for example."""
    coll = cluster["db"]["c"]
    coll.create_index("n")
    txn = cluster.transaction()
    txn["db"]["c"].insert_one({"_id": 1, "n": 1})
    real, calls = SortedMap.set, 0

    def interrupted(*args: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise MemoryError  # or KeyboardInterrupt
        return real(*args)

    monkeypatch.setattr(SortedMap, "set", interrupted)
    with pytest.raises(MemoryError):
        txn["db"]["c"].insert_one({"_id": 2, "n": 2})
    monkeypatch.undo()
    with pytest.raises(InvalidOperation, match="over"):
        txn.commit()
    assert coll.count() == 0
    assert cluster.check(deep=True)["ok"]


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


# --- what a transaction reads of what it has written -------------------------------------

TREE = 5000


def _walk(
    view: Any, lo: bytes | None, hi: bytes | None, reverse: bool, limit: int
) -> Iterator[tuple[bytes, bytes]]:
    """All of a range, part by part."""
    while True:
        entries, resume = view.chunk(TREE, lo, hi, reverse=reverse, limit=limit)
        assert len(entries) <= limit
        yield from entries
        if resume is None:
            return
        lo, hi = (lo, resume) if reverse else (resume, hi)


@pytest.mark.parametrize("seed", range(int(os.environ.get("SENORITA_TEST_SEEDS", "8"))))
@pytest.mark.parametrize("engine", ["memory", "btree"])
def test_reads_of_a_transaction_against_a_model(engine: str, seed: int, tmp_path: Path) -> None:
    rng = random.Random(seed)
    path = None if engine == "memory" else tmp_path / "c"
    many = rng.choice([5, 40, 400])  # different keys

    def some_key() -> bytes:
        return b"%04d" % rng.randrange(many)

    with senorita.open_cluster(path, create=path is not None, config=DISK_CONFIG) as cluster:
        model: dict[bytes, bytes] = {}
        batch = WriteBatch()
        for _ in range(rng.randrange(2 * many)):
            key, value = some_key(), bytes(rng.randrange(256) for _ in range(rng.randrange(9)))
            model[key] = value
            batch.put(TREE, key, value)
        if model:
            cluster._commit(batch, None)
        txn = cluster.transaction()
        frozen: list[tuple[Any, dict[bytes, bytes]]] = []

        def check(view: Any, model: dict[bytes, bytes]) -> None:
            inside = sorted(model)
            for _ in range(3):
                bounds = [rng.choice([None, some_key(), b"", b"\xff"]) for _ in range(2)]
                lo, hi = bounds
                wanted = [
                    (key, model[key])
                    for key in inside
                    if (lo is None or key >= lo) and (hi is None or key < hi)
                ]
                counted = len(wanted)
                reverse = rng.random() < 0.5
                if reverse:
                    wanted.reverse()
                limit = rng.choice([1, 2, 7, 5000])
                assert list(_walk(view, lo, hi, reverse, limit)) == wanted
                assert list(view.scan(TREE, lo, hi, reverse=reverse)) == wanted
                few = view.scan(TREE, lo, hi, reverse=reverse, limit=limit)
                assert list(few) == wanted[:limit]
                assert view.count(TREE, lo=lo, hi=hi) == counted
                assert view.count(TREE, lo=lo, hi=hi, most=limit) == min(counted, limit)
            keys = [some_key() for _ in range(rng.randrange(1, 9))]
            assert view.get_many(TREE, keys) == [model.get(key) for key in keys]
            assert view.get(TREE, keys[0]) == model.get(keys[0])

        for _ in range(12):
            changes = [(rng.random(), some_key()) for _ in range(rng.randrange(1, 60))]

            def op(view: Any, batch: WriteBatch, changes: Any = changes) -> None:
                for roll, key in changes:
                    if roll < 0.02:
                        batch.drop_tree(TREE)
                        model.clear()
                    elif roll < 0.45:
                        batch.delete(TREE, key)
                        model.pop(key, None)
                    else:
                        batch.put(TREE, key, key[::-1])
                        model[key] = key[::-1]

            txn._write(op)
            view = txn._read()
            check(view, model)
            if rng.random() < 0.3:
                frozen.append((view, dict(model)))
            for older, then in frozen[-2:]:
                check(older, then)  # what was written later is not in them
        txn.commit()
        with cluster._snapshot() as now:
            assert dict(now.scan(TREE)) == model


def test_big_records_that_a_transaction_looks_up(tmp_path: Path) -> None:
    """The values of one call can be too many for one part."""
    with senorita.open_cluster(
        tmp_path / "c", create=True, max_write_set="64MiB", encryption="none"
    ) as cluster:
        blob = b"x" * 1_500_000
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": n, "blob": blob} for n in range(8)])
        with cluster.transaction() as txn:
            own = txn["db"]["c"]
            own.update_one({"_id": 3}, {"$set": {"blob": b"new"}})
            own.delete_one({"_id": 5})
            own.insert_one({"_id": 9, "blob": b"mine"})
            found = own.find({"_id": senorita.trusted({"$in": list(range(12))})})
            sizes = {record["_id"]: len(record["blob"]) for record in found}
            assert own.count() == 8
            own.delete_many({})
            assert own.count() == 0
        assert sizes == {n: 1_500_000 for n in (0, 1, 2, 4, 6, 7)} | {3: 3, 9: 4}


def test_a_count_with_a_limit_where_much_was_deleted(cluster: senorita.Cluster) -> None:
    batch = WriteBatch()
    for n in range(3000):
        batch.put(TREE, b"%04d" % n, b"x" * 50)
    cluster._commit(batch, None)

    def op(view: Any, batch: WriteBatch) -> None:
        for n in range(1000):
            batch.delete(TREE, b"%04d" % n)

    with cluster.transaction() as txn:
        txn._write(op)
        with txn._read() as view:
            for most in (1, 500, 1500, 1999, 2000, 2001, 5000):
                assert view.count(TREE, most=most) == min(most, 2000)


@pytest.mark.parametrize("reverse", [False, True])
def test_few_of_many_writes_are_quickly_read(
    reverse: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One record of 20,000 that the transaction has written: it reads no more of
    them than it needs."""
    read = 0
    real = SortedMap.scan

    def counted(self: Any, *args: Any) -> Iterator[Any]:
        nonlocal read
        for entry in real(self, *args):
            read += 1
            yield entry

    with senorita.open_cluster() as cluster, cluster.transaction() as txn:
        coll = txn["db"]["c"]
        coll.insert_many([{"_id": n} for n in range(20_000)])
        with txn._read() as view:
            trees = [tree for tree, writes in view._writes.items() if len(writes.entries) == 20_000]
            monkeypatch.setattr(SortedMap, "scan", counted)
            for limit in (1, 100):
                read = 0
                assert len(list(view.scan(trees[0], reverse=reverse, limit=limit))) == limit
                assert read <= limit + 1
        read = 0
        order = [("_id", -1 if reverse else 1)]
        (record,) = coll.find(sort=order, limit=1)
        assert record["_id"] == (19_999 if reverse else 0)
        assert read < 3 * transaction_module._PART
