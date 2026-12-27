"""Model-based test: random operation sequences against Senorita and a plain dict.

After every step the collection must hold exactly what the model holds, and
queries must return the same records in the same order (plan section 11).
"""

from __future__ import annotations

import copy
from typing import Any

from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

import senorita
from senorita import F

ids = st.integers(0, 15)
small = st.integers(-5, 5)
tags = st.sampled_from(["x", "y", "z"])


class CollectionMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.cluster = senorita.open_cluster(config=senorita.Config())
        self.coll = self.cluster["db"]["c"]
        self.model: dict[int, dict[str, Any]] = {}

    def teardown(self) -> None:
        self.cluster.close()

    def sorted_model(self) -> list[dict[str, Any]]:
        return [self.model[k] for k in sorted(self.model)]

    @rule(rid=ids, a=small, t=st.lists(tags, max_size=3))
    def insert(self, rid: int, a: int, t: list[str]) -> None:
        doc = {"_id": rid, "a": a, "tags": t}
        if rid in self.model:
            try:
                self.coll.insert_one(doc)
            except senorita.DuplicateKeyError:
                return
            raise AssertionError("duplicate _id was accepted")
        self.coll.insert_one(doc)
        self.model[rid] = copy.deepcopy(doc)

    @rule(rid=ids, n=small)
    def inc(self, rid: int, n: int) -> None:
        res = self.coll.update_one({"_id": rid}, {"$inc": {"a": n}})
        assert res.matched_count == (rid in self.model)
        if rid in self.model:
            self.model[rid]["a"] += n

    @rule(threshold=small, flag=st.booleans())
    def set_many(self, threshold: int, flag: bool) -> None:
        res = self.coll.update_many(F.a >= threshold, {"$set": {"flag": flag}})
        matched = [d for d in self.model.values() if d["a"] >= threshold]
        changed = [d for d in matched if d.get("flag") is not flag]
        assert (res.matched_count, res.modified_count) == (len(matched), len(changed))
        for d in matched:
            d["flag"] = flag

    @rule(rid=ids, t=tags)
    def add_tag(self, rid: int, t: str) -> None:
        self.coll.update_one({"_id": rid}, {"$addToSet": {"tags": t}})
        if rid in self.model:
            current = self.model[rid].setdefault("tags", [])  # $addToSet creates the list
            if t not in current:
                current.append(t)

    @rule(rid=ids, a=small)
    def upsert(self, rid: int, a: int) -> None:
        res = self.coll.update_one({"_id": rid}, {"$set": {"a": a}}, upsert=True)
        if rid in self.model:
            assert res.upserted_id is None
            self.model[rid]["a"] = a
        else:
            assert res.upserted_id == rid
            self.model[rid] = {"_id": rid, "a": a}

    @rule(threshold=small)
    def delete_many(self, threshold: int) -> None:
        res = self.coll.delete_many(F.a < threshold)
        doomed = [k for k, d in self.model.items() if d["a"] < threshold]
        assert res.deleted_count == len(doomed)
        for k in doomed:
            del self.model[k]

    @precondition(lambda self: bool(self.model))
    @rule(data=st.data())
    def replace(self, data: st.DataObject) -> None:
        rid = data.draw(st.sampled_from(sorted(self.model)))
        self.coll.replace_one({"_id": rid}, {"a": 0, "replaced": True})
        self.model[rid] = {"_id": rid, "a": 0, "replaced": True}

    @rule(t=tags, skip=st.integers(0, 3), limit=st.integers(0, 4))
    def query_sorted(self, t: str, skip: int, limit: int) -> None:
        got = self.coll.find({"tags": t}, sort=[("a", -1)], skip=skip, limit=limit).to_list()
        expected = [d for d in self.sorted_model() if t in d.get("tags", [])]
        expected.sort(key=lambda d: -d["a"])  # stable: ties stay in _id order
        expected = expected[skip:]
        if limit:
            expected = expected[:limit]
        assert got == expected

    @invariant()
    def contents_match(self) -> None:
        assert self.coll.find().to_list() == self.sorted_model()
        assert self.coll.count() == len(self.model)


TestCollectionMachine = CollectionMachine.TestCase
