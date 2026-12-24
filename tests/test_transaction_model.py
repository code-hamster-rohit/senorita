"""Interleaved transactions against a reference model of snapshot isolation.

Up to three transactions are open at once, while single operations commit
around them. The model predicts every read (the transaction's snapshot plus
its own writes) and whether every commit succeeds (first committer wins).
"""

from __future__ import annotations

import random
import shutil
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from hypothesis import currently_in_test_context, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, RuleBasedStateMachine, invariant, rule

import senorita
from senorita import F, Transaction, WriteConflict

from .conftest import DISK_CONFIG, ENCRYPTED_CONFIG

KEYS = st.integers(0, 3)
VALUES = st.integers(0, 2)


def note(what: str) -> None:
    """Count ``what`` in Hypothesis's statistics (when Hypothesis runs the rules)."""
    if currently_in_test_context():
        event(what)


@dataclass
class Open:
    txn: Transaction
    start: int  # the model version the transaction began at
    writes: dict[int, int | None] = field(default_factory=dict)  # None: deleted
    done: bool = False


class SnapshotIsolation(RuleBasedStateMachine):
    txns = Bundle("txns")

    def __init__(self) -> None:
        super().__init__()
        self.cluster = self.make_cluster()
        self.coll = self.cluster["db"]["c"]
        # Create the collection up front, so transactions never race to create it.
        self.coll.insert_one({"_id": "seed", "v": -1})
        self.history: list[dict[int, int]] = [{}]  # committed states, by model version
        self.last_write: dict[int, int] = {}  # key -> version that last wrote it
        self.open: list[Open] = []
        self.conflicts = 0

    def make_cluster(self) -> senorita.Cluster:
        return senorita.open_cluster()

    def teardown(self) -> None:
        for o in self.open:
            o.txn.rollback()
        self.cluster.close()

    def commit_to_model(self, changes: dict[int, int | None]) -> None:
        state = dict(self.history[-1])
        version = len(self.history)
        for key, value in changes.items():
            if value is None:
                if key not in state:
                    continue  # deleting a missing record writes nothing
                del state[key]
            else:
                state[key] = value
            self.last_write[key] = version
        self.history.append(state)

    def visible(self, o: Open, key: int) -> int | None:
        if key in o.writes:
            return o.writes[key]
        return self.history[o.start].get(key)

    @rule(target=txns)
    def begin(self) -> Open:
        o = Open(self.cluster.transaction(), len(self.history) - 1)
        self.open.append(o)
        return o

    @rule(o=txns, key=KEYS)
    def read(self, o: Open, key: int) -> None:
        if o.done:
            return
        if key not in o.writes and self.history[o.start].get(key) != self.history[-1].get(key):
            note("read: an older value than the committed one")
        doc = o.txn["db"]["c"].find_one({"_id": key})
        assert (None if doc is None else doc["v"]) == self.visible(o, key)

    @rule(o=txns)
    def read_all(self, o: Open) -> None:
        if o.done:
            return
        docs = {d["_id"]: d["v"] for d in o.txn["db"]["c"].find(F.v >= 0)}
        assert docs == {k: v for k in range(4) if (v := self.visible(o, k)) is not None}

    @rule(o=txns, key=KEYS, value=VALUES)
    def write(self, o: Open, key: int, value: int) -> None:
        if o.done:
            return
        o.txn["db"]["c"].replace_one({"_id": key}, {"_id": key, "v": value}, upsert=True)
        if self.visible(o, key) != value:  # an identical record is not rewritten
            o.writes[key] = value

    @rule(o=txns, key=KEYS)
    def delete(self, o: Open, key: int) -> None:
        if o.done:
            return
        o.txn["db"]["c"].delete_one({"_id": key})
        if self.visible(o, key) is not None:
            o.writes[key] = None

    @rule(o=txns)
    def commit(self, o: Open) -> None:
        if o.done:
            return
        o.done = True
        self.open.remove(o)
        if any(self.last_write.get(key, 0) > o.start for key in o.writes):
            note("commit: conflict")
            self.conflicts += 1
            with pytest.raises(WriteConflict):
                o.txn.commit()
        else:
            note("commit: applied" if o.writes else "commit: nothing to write")
            o.txn.commit()
            if o.writes:
                self.commit_to_model(o.writes)

    @rule(o=txns)
    def rollback(self, o: Open) -> None:
        if not o.done:
            o.done = True
            self.open.remove(o)
            o.txn.rollback()

    @rule(key=KEYS, value=VALUES)
    def single_write(self, key: int, value: int) -> None:
        self.coll.replace_one({"_id": key}, {"_id": key, "v": value}, upsert=True)
        if self.history[-1].get(key) != value:
            self.commit_to_model({key: value})

    @rule(key=KEYS)
    def single_delete(self, key: int) -> None:
        self.coll.delete_one({"_id": key})
        if key in self.history[-1]:
            self.commit_to_model({key: None})

    @invariant()
    def committed_state_matches(self) -> None:
        docs = {d["_id"]: d["v"] for d in self.coll.find(F.v >= 0)}
        assert docs == self.history[-1]


class SnapshotIsolationOnDisk(SnapshotIsolation):
    config = DISK_CONFIG

    def make_cluster(self) -> senorita.Cluster:
        self.directory = Path(tempfile.mkdtemp(prefix="senorita-model-"))
        return senorita.open_cluster(self.directory / "c", create=True, config=self.config)

    def teardown(self) -> None:
        super().teardown()
        shutil.rmtree(self.directory, ignore_errors=True)


class SnapshotIsolationEncrypted(SnapshotIsolationOnDisk):
    """With changes of the data key in between, which no transaction may notice."""

    config = ENCRYPTED_CONFIG

    @rule()
    def rotate_data_key(self) -> None:
        self.cluster.encryption.rotate_data_key()


TestSnapshotIsolation = SnapshotIsolation.TestCase
TestSnapshotIsolation.settings = settings(settings.default, stateful_step_count=40, deadline=None)
TestSnapshotIsolationOnDisk = SnapshotIsolationOnDisk.TestCase
TestSnapshotIsolationEncrypted = SnapshotIsolationEncrypted.TestCase
TestSnapshotIsolationOnDisk.settings = TestSnapshotIsolationEncrypted.settings = settings(
    settings.default,
    max_examples=min(settings.default.max_examples, 30),
    stateful_step_count=40,
    deadline=None,
)


@pytest.mark.parametrize("seed", range(4))
@pytest.mark.parametrize(
    "machine_class", [SnapshotIsolation, SnapshotIsolationOnDisk, SnapshotIsolationEncrypted]
)
def test_long_random_interleavings(machine_class: type[SnapshotIsolation], seed: int) -> None:
    """The same rules, driven by a weighted random walk: long histories with
    up to four open transactions and many conflicts."""
    rng = random.Random(seed)
    machine = machine_class()
    try:
        for step in range(400):
            if step % 40 == 39 and isinstance(machine, SnapshotIsolationEncrypted):
                machine.rotate_data_key()
            open_now = machine.open
            roll = rng.random()
            key, value = rng.randrange(4), rng.randrange(3)
            if (roll < 0.12 and len(open_now) < 4) or not open_now:
                machine.begin()
            elif roll < 0.25:
                machine.single_write(key, value)
            elif roll < 0.3:
                machine.single_delete(key)
            else:
                o = rng.choice(open_now)
                if roll < 0.45:
                    machine.read(o, key)
                elif roll < 0.5:
                    machine.read_all(o)
                elif roll < 0.72:
                    machine.write(o, key, value)
                elif roll < 0.8:
                    machine.delete(o, key)
                elif roll < 0.97:
                    machine.commit(o)
                else:
                    machine.rollback(o)
            machine.committed_state_matches()
    finally:
        machine.teardown()
    assert machine.conflicts > 0
