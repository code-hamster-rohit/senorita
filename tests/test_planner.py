"""Query planner: plan choice, explain() and result equivalence (both engines)."""

from __future__ import annotations

import itertools
import os
import random
from decimal import Decimal
from typing import Any

import pytest

import senorita
from senorita import ASC, DESC, F, trusted
from senorita._client import _paging, _planner
from senorita._client._planner import _after, fixed_beginning
from senorita._keys import encode_key
from senorita._query import compile_filter
from senorita.storage import btree, memory

from ._operators import mark


@pytest.fixture
def people(coll: senorita.Collection) -> senorita.Collection:
    coll.insert_many(
        [
            {
                "_id": i,
                "email": f"u{i}@x",
                "age": i % 50,
                "city": ["Pune", "Goa", "Delhi"][i % 3],
                "tags": ["a", "b", "c"][: i % 4],
            }
            for i in range(300)
        ]
    )
    coll.create_index("email", unique=True)
    coll.create_index("age")
    coll.create_index([("city", ASC), ("age", DESC)])
    coll.create_index("tags")
    return coll


def test_id_lookups_use_the_primary_tree(people: senorita.Collection) -> None:
    plan = people.find({"_id": trusted({"$in": [5, 7, 999]})}).explain()
    assert (plan.plan, plan.winning_index) == ("IDHACK", "_id_")
    assert (plan.keys_examined, plan.records_examined, plan.returned) == (3, 2, 2)
    plan = people.find({"_id": trusted({"$in": [5, 7, 999]})}, sort=-F.age).explain()
    assert (plan.plan, plan.sort_in_memory) == ("IDHACK", True)
    assert (plan.keys_examined, plan.records_examined, plan.returned) == (3, 2, 2)


def test_id_ranges_scan_only_that_slice(people: senorita.Collection) -> None:
    plan = people.find(F._id >= 290).explain()
    assert plan.plan == "COLLSCAN"
    assert plan.records_examined == plan.returned == 10


def test_unique_point_wins(people: senorita.Collection) -> None:
    plan = people.find({"email": "u42@x", "age": 42}).explain()
    assert plan.winning_index == "email_1"
    assert (plan.records_examined, plan.returned) == (1, 1)


def test_longest_equality_prefix_wins(people: senorita.Collection) -> None:
    plan = people.find({"city": "Goa", "age": 10}).explain()
    assert plan.winning_index == "city_1_age_-1"
    assert plan.records_examined == plan.returned


def test_range_scan(people: senorita.Collection) -> None:
    plan = people.find({"age": trusted({"$gte": 45, "$lt": 48})}).explain()
    assert plan.winning_index == "age_1"
    assert plan.records_examined == plan.returned == 18
    assert plan.bounds == {"age": {"gte": 45, "lt": 48}}


def test_index_delivers_the_sort(people: senorita.Collection) -> None:
    plan = people.find({"city": "Pune"}).sort("age", DESC).explain()
    assert (plan.winning_index, plan.sort_in_memory, plan.reverse) == (
        "city_1_age_-1",
        False,
        False,
    )
    plan = people.find({"city": "Pune"}).sort("age", ASC).explain()
    assert (plan.sort_in_memory, plan.reverse) == (False, True)  # scanned backwards
    plan = people.find({}).sort("age").explain()
    assert (plan.winning_index, plan.sort_in_memory) == ("age_1", False)


def test_sorting_by_id_uses_the_primary_order(people: senorita.Collection) -> None:
    plan = people.find({}).sort("_id", DESC).limit(3).explain()
    assert (plan.plan, plan.sort_in_memory, plan.reverse) == ("COLLSCAN", False, True)
    assert [d["_id"] for d in people.find({}, sort=("_id", DESC), limit=3)] == [299, 298, 297]


def test_multikey_index_never_delivers_a_sort(people: senorita.Collection) -> None:
    assert next(i for i in people.list_indexes() if i["name"] == "tags_1")["multikey"]
    plan = people.find({"tags": "b"}).sort("tags").explain()
    assert plan.sort_in_memory


def test_no_usable_index_is_a_full_scan(people: senorita.Collection) -> None:
    plan = people.find({"name": "nobody", "$or": [{"age": 1}, {"age": 2}]}).explain()
    assert (plan.plan, plan.winning_index, plan.records_examined) == ("COLLSCAN", None, 300)


def test_contradictory_conditions_examine_nothing(people: senorita.Collection) -> None:
    plan = people.find((F.age > 10) & (F.age < 5)).explain()
    assert (plan.winning_index, plan.records_examined, plan.returned) == ("age_1", 0, 0)


def test_hints(people: senorita.Collection) -> None:
    assert people.find({"age": 3}).hint("$natural").explain().plan == "COLLSCAN"
    assert people.find({"age": 3}, hint="email_1").explain().winning_index == "email_1"
    with pytest.raises(senorita.ValidationError, match="hint"):
        people.find({}, hint="nope").explain()


def test_explain_on_a_missing_collection(cluster: senorita.Cluster) -> None:
    assert cluster["db"]["none"].find({"a": 1}).explain().plan == "EOF"


def test_writes_use_the_planner_too(people: senorita.Collection) -> None:
    assert people.update_many(F.age < 2, {"$set": {"young": True}}).matched_count == 12
    assert people.delete_one({"email": "u9@x"}).deleted_count == 1
    assert people.count({"young": True}) == 12


# --- the choice between indexes -------------------------------------------------------------------


@pytest.fixture
def orders(coll: senorita.Collection) -> senorita.Collection:
    """Nearly all of them are done, a customer has ten, and seven zones share them."""
    coll.insert_many(
        [
            {
                "_id": i,
                "status": "done" if i % 100 else "new",
                "customer": i % 200,
                "day": i * 7 % 2003,
                "zone": i % 7,
                "tags": [f"t{i % 9}", "all"],
                **({"code": i * 3} if i < 1500 else {}),
            }
            for i in range(2000)
        ]
    )
    for keys in ("customer", "status", "day", "zone", "tags", [("status", ASC), ("day", DESC)]):
        coll.create_index(keys)
    return coll


def test_the_index_with_fewer_entries_wins(orders: senorita.Collection) -> None:
    query = orders.find({"status": "done", "customer": 5})
    plan = query.explain()
    assert (plan.winning_index, plan.keys_examined, plan.returned) == ("customer_1", 10, 10)
    entries = {each["index"]: each.get("entries") for each in plan.candidates}
    assert entries["customer_1"] == 10
    assert entries["status_1"] > 200  # it did not count them all
    assert entries["status_1_day_-1"] is None  # nor in every index
    assert sorted(d["_id"] for d in query) == list(range(5, 2000, 200))


def test_an_index_that_has_enough_of_them_soon(orders: senorita.Collection) -> None:
    natural = {
        way: [
            d["_id"] for d in orders.find({"status": "done"}, sort=[("day", way)]).hint("$natural")
        ]
        for way in (ASC, DESC)
    }
    orders.drop_index("status_1_day_-1")
    for way in (ASC, DESC):
        query = orders.find({"status": "done"}, sort=[("day", way)], limit=5)
        plan = query.explain()  # nearly every record on the way is one
        assert (plan.winning_index, plan.sort_in_memory) == ("day_1", False)
        assert plan.keys_examined < 20
        assert [d["_id"] for d in query] == natural[way][:5]
        few = orders.find({"customer": 5}, sort=[("day", way)], limit=5).explain()
        assert (few.winning_index, few.keys_examined) == ("customer_1", 10)
        everything = orders.find({"status": "done"}, sort=[("day", way)]).explain()
        assert (everything.winning_index, everything.sort_in_memory) == ("status_1", True)


def test_a_choice_does_not_depend_on_the_time(
    orders: senorita.Collection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read that has taken long gives what it has found so far. On a busy computer,
    that can be after any record."""
    orders.insert_one({"_id": -1, "status": ["done"], "customer": 5, "day": 1})
    specs: list[Any] = [
        {"status": "done"},
        {"status": "new"},
        {"status": "done", "zone": 3},
        {"customer": trusted({"$gte": 20}), "zone": trusted({"$in": [1, 2, 9]})},
        {"tags": "t3", "status": "done"},
        {"zone": 5, "tags": trusted({"$elemMatch": trusted({"$eq": "t3"})})},  # Python decides
    ]
    sorts: list[Any] = [None, "day", ("day", DESC), "_id", ("_id", DESC)]
    asked = list(itertools.product(specs, sorts, (0, 1, 5, 100)))

    def choices() -> list[Any]:
        orders.database.cluster._plans.clear()
        plans = [orders.find(s, sort=sort, limit=n).explain() for s, sort, n in asked]
        return [(plan.winning_index, plan.sort_in_memory, plan.returned) for plan in plans]

    want = choices()
    assert len({index for index, _, _ in want}) > 4
    for snapshot in (btree._Snapshot, memory._Snapshot):

        def in_a_hurry(
            self: Any, *args: Any, looks: int, real: Any = snapshot.select, **options: Any
        ) -> Any:
            return real(self, *args, looks=min(looks, 3), **options)

        monkeypatch.setattr(snapshot, "select", in_a_hurry)
    assert choices() == want


def test_what_a_look_into_an_index_costs(coll: senorita.Collection) -> None:
    coll.insert_many({"_id": n, "l": [{"x": 1}] if n < 10 else {"x": 1}} for n in range(100))
    with coll._ctx._read() as view:
        layout = coll._layout(view)
        assert layout is not None

        def cost(stop: int, *bounds: int) -> float | None:
            """To look for {"l.x": 1} from each of these keys on, in entries of an index."""
            matcher = coll._compiled({"l.x": 1}).matcher
            keys = [None if n == 100 else encode_key(n) for n in (*bounds, 100)]
            ranges = [(lo, hi, False) for lo, hi in itertools.pairwise(keys)]
            trial = _planner.Trial(view, layout.tree, matcher, stop)
            looks = trial._looks(_planner.Plan(kind="COLLSCAN", ranges=ranges), 1000)
            return None if looks is None else looks * _planner._APART

        assert cost(5, 50) == 5
        assert cost(5, 50, 60) == 5  # it does not begin with the second part
        assert cost(15, 50, 60) == 15 + _planner._SEEK
        assert cost(60, 50) == 50 + _planner._SEEK  # there are no more
        # Python decides on a list, so it is not known when there are enough.
        assert cost(5, 5) is None
        assert cost(60, 5, 50) == 45 + _planner._SEEK + 20  # but it is known what is through


@pytest.mark.parametrize(("others", "index"), [(50, "a_1_day_1"), (100, "b_1")])
def test_an_index_that_saves_the_sort(coll: senorita.Collection, others: int, index: str) -> None:
    """To keep and sort three records costs about as much as to read one more."""
    coll.insert_many(
        [
            {"_id": i, "a": i < 200 + others, "b": others <= i < 200 + others, "day": i * 7 % 601}
            for i in range(600)
        ]
    )
    coll.create_index([("a", ASC), ("day", ASC)])
    coll.create_index("b")
    both = {"a": True, "b": True}
    assert coll.find(both).explain().winning_index == "b_1"
    assert coll.find(both, sort="day").explain().winning_index == index


def test_pages_through_several_values(orders: senorita.Collection) -> None:
    orders.create_index([("status", ASC), ("zone", ASC)])
    spec = {"status": trusted({"$in": ["done", "new"]})}
    for ways in ((1, 1), (-1, -1)):
        sort = list(zip(("status", "zone"), ways, strict=True))
        want = [d["_id"] for d in orders.find(spec, sort=sort).hint("$natural")]
        for size in (7, 97, 700):
            assert _pages(orders, spec, sort, size, "status_1_zone_1") == want, (ways, size)


def test_a_unique_index_does_not_hold_the_key(orders: senorita.Collection) -> None:
    orders.create_index("code", unique=True)
    for spec, want in ((t"code == 30 and _id > 5", [10]), (t"code == 30 and _id < 5", [])):
        for sort in (None, [("_id", ASC)], [("_id", DESC)]):
            query = orders.find(spec, sort=sort)
            assert query.explain().winning_index == "code_1"
            assert [d["_id"] for d in query] == want


def test_a_record_that_takes_the_place_of_the_last_one(orders: senorita.Collection) -> None:
    """The next page begins after the last record, not after its value."""
    orders.create_index("code", unique=True)
    for way in (ASC, DESC):
        page = orders.find({"code": trusted({"$gt": 0})}, sort=[("code", way)], limit=3)
        last = page.to_list()[-1]
        orders.delete_one({"_id": last["_id"]})
        orders.insert_one({"_id": 5000, "code": last["code"]})
        after = orders.find(
            {"code": trusted({"$gt": 0})}, sort=[("code", way)], limit=3, after=page.last_token
        )
        assert after.to_list()[0]["_id"] == 5000
        orders.delete_one({"_id": 5000})


@pytest.mark.parametrize("way", [ASC, DESC])
def test_the_records_with_one_value_come_in_the_order_of_their_keys(
    orders: senorita.Collection, way: int
) -> None:
    done = [i for i in range(2000) if i % 100][::way]
    for spec, index, want in (
        ({"status": "done"}, "status_1", done),
        (t"'t3' in tags", "tags_1", list(range(3, 2000, 9))[::way]),
        (t"status == 'done' and _id < 1000", "status_1", [i for i in done if i < 1000]),
        (t"'t3' in tags and _id >= 900", "tags_1", list(range(903, 2000, 9))[::way]),
        (t"'t3' in tags and _id > 903 and _id < 1100", "tags_1", list(range(912, 1100, 9))[::way]),
    ):
        query = orders.find(spec, sort=[("_id", way)], limit=6)
        plan = query.explain()
        assert (plan.winning_index, plan.sort_in_memory) == (index, False), spec
        assert plan.keys_examined == 6, spec
        assert [d["_id"] for d in query] == want[:6], spec
        assert _pages(orders, spec, [("_id", way)], 97, index) == want, spec


@pytest.mark.parametrize(
    "sort",
    [
        [("day", ASC)],
        [("day", DESC)],
        [("zone", ASC)],
        [("zone", DESC)],
        [("status", ASC), ("day", DESC)],
        [("status", DESC), ("day", ASC)],
        [("status", DESC), ("day", ASC), ("_id", DESC)],
        [("zone", DESC), ("_id", DESC)],
        [("code", ASC)],
        [("code", DESC)],
    ],
)
def test_a_late_page_costs_as_much_as_the_first(orders: senorita.Collection, sort: Any) -> None:
    """Also if hundreds of records have the same values."""
    orders.create_index("code", unique=True)
    want = [d["_id"] for d in orders.find(sort=sort).hint("$natural")]
    for skip in (0, 700, 1480, 1900):
        before = orders.find(sort=sort, skip=skip, limit=10)
        assert [d["_id"] for d in before] == want[skip : skip + 10]
        page = orders.find(sort=sort, limit=10, after=before.last_token)
        assert [d["_id"] for d in page] == want[skip + 10 : skip + 20]
        plan = page.explain()
        assert plan.plan == "IXSCAN"
        assert plan.keys_examined <= 40, (sort, skip)


def test_a_token_that_says_too_little(orders: senorita.Collection) -> None:
    """Nobody but a client that makes one up has such a token."""
    sort = [("status", ASC), ("day", DESC)]
    token = _paging.make_token([(("status",), 1), (("day",), -1)], ((b"x",), b"y"))
    with pytest.raises(senorita.ValidationError, match="token"):
        orders.find(sort=sort, limit=5, after=token).to_list()


def test_many_equal_records_backwards(orders: senorita.Collection) -> None:
    want = [d["_id"] for d in orders.find(sort=[("zone", DESC)]).hint("$natural")]
    for limit in (0, 1, 5, 300, 600):
        query = orders.find(sort=[("zone", DESC)], limit=limit)
        assert [d["_id"] for d in query] == want[: limit or None]
        plan = query.explain()
        assert (plan.winning_index, plan.sort_in_memory) == ("zone_1", False)
        assert plan.keys_examined <= (limit or 2000) + 7 * 257
    assert orders.find(sort=[("zone", DESC)], limit=5).explain().keys_examined <= 22


def test_big_equal_records_backwards(
    coll: senorita.Collection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No more than about a chunk of them is held at a time."""
    monkeypatch.setattr(_planner, "CHUNK_BYTES", 10_000)
    coll.create_index("a")
    coll.insert_many([{"_id": i, "a": i // 9, "pad": "x" * 3000} for i in range(27)])
    want = [*range(18, 27), *range(9, 18), *range(9)]
    query = coll.find(sort=[("a", DESC)])
    assert [d["_id"] for d in query] == want
    assert 27 < query.explain().keys_examined < 60


def test_a_plan_does_not_outlive_its_reasons(coll: senorita.Collection) -> None:
    coll.create_index("state")
    coll.insert_many([{"_id": i, "state": "open"} for i in range(6000)])
    spec = {"state": "open"}
    assert coll.find(spec).explain().plan == "IXSCAN"
    assert coll.find(spec).explain().plan == "COLLSCAN"  # it leads to every record
    coll.update_many(t"_id >= 3", t"state = 'closed'")
    for _ in range(12):
        plan = coll.find(spec).explain()
        assert plan.returned == 3
    assert (plan.plan, plan.keys_examined) == ("IXSCAN", 3)


def test_a_filter_that_seldom_matches(coll: senorita.Collection) -> None:
    """Going through all of an index just for its order costs more than a scan."""
    coll.create_index("day")
    coll.insert_many([{"_id": i, "day": i * 7 % 6007, "n": i} for i in range(6000)])
    query = coll.find(t"n >= 5998", sort="day", limit=5)
    assert query.explain().plan == "IXSCAN"
    plan = query.explain()
    assert (plan.plan, plan.sort_in_memory, plan.returned) == ("COLLSCAN", True, 2)
    assert [d["_id"] for d in query] == sorted((5998, 5999), key=lambda i: i * 7 % 6007)
    for _ in range(3):  # but not here, however often it runs
        often = coll.find(t"n >= 5", sort="day", limit=5)
        assert len(often.to_list()) == 5
        assert often.explain().keys_examined < 12
    for limit in (0, 3000) * 3:  # nor if each record that is found has to be sorted then
        assert coll.find(sort="day", limit=limit).explain().winning_index == "day_1"


@pytest.mark.parametrize(
    ("first", "limit", "index"),
    [
        (200, 20, "day_1"),  # 220 entries in the order of the days, or 1,200
        (330, 20, "kind_1"),  # the other one has to save three quarters
        (10, 250, "day_1"),  # 260, or 1,200 and 250 records to keep
        (900, 250, "kind_1"),
        (200, 0, "kind_1"),
    ],
)
def test_what_a_sort_costs(coll: senorita.Collection, first: int, limit: int, index: str) -> None:
    """The entries that it goes through, and something for each record that it keeps."""
    coll.create_index("kind")
    coll.create_index("day")
    kinds = range(first, first + 1200)
    coll.insert_many([{"_id": i, "kind": i in kinds, "day": i} for i in range(6000)])
    query = coll.find({"kind": True}, sort="day", limit=limit)
    for _ in range(30):  # after some of them, it looks again
        plan = query.explain()
        assert (plan.winning_index, plan.sort_in_memory) == (index, index == "kind_1")
        assert plan.returned == (limit or 1200)


@pytest.mark.parametrize(
    ("first", "limit", "plan"),
    [
        (2500, 20, "COLLSCAN"),
        (1300, 20, "IXSCAN"),  # a scan takes as long as 1,500 entries
        (1000, 600, "IXSCAN"),  # and it would have to keep 600 records
        (1300, 600, "COLLSCAN"),
        (2500, 0, "IXSCAN"),
    ],
)
def test_a_scan_with_a_sort(coll: senorita.Collection, first: int, limit: int, plan: str) -> None:
    """The records that match come late in the order of the index."""
    coll.create_index("day")
    coll.insert_many([{"_id": i, "day": -i, "n": i} for i in range(4500)])
    query = coll.find(F.n < 4500 - first, sort="day", limit=limit)
    for turn in range(30):
        found = query.explain()
        assert found.returned == (limit or 4500 - first)
        assert found.plan == plan or turn < 5  # it does not know better at first


@pytest.mark.parametrize("limit", [0, 20])
@pytest.mark.parametrize(("matches", "plan"), [(1400, "IXSCAN"), (1600, "COLLSCAN")])
def test_a_sort_with_an_index_or_without(
    coll: senorita.Collection, matches: int, limit: int, plan: str
) -> None:
    """If both plans have to keep the same records, only what they read makes a difference:
    a scan takes as long as 1,500 entries."""
    coll.create_index("kind")
    coll.insert_many([{"_id": i, "kind": i < matches, "day": -i} for i in range(4500)])
    query = coll.find({"kind": True}, sort="day", limit=limit)
    for turn in range(30):
        found = query.explain()
        assert (found.sort_in_memory, found.returned) == (True, limit or matches)
        assert found.plan == plan or turn < 5  # it does not know better at first


def test_a_sort_that_does_not_fit_uses_an_index_in_that_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sorts = []

    def sorting(*args: Any, real: Any = _planner._stored_in_order) -> Any:
        sorts.append(args)
        return real(*args)

    monkeypatch.setattr(_planner, "_stored_in_order", sorting)
    with senorita.open_cluster(sort_memory_limit="100KB") as cluster:
        coll = cluster["db"]["c"]
        coll.create_index("kind")
        coll.insert_many(
            [
                {"_id": i, "kind": "ab"[i % 2], "day": i * 7 % 503, "pad": "x" * 500}
                for i in range(500)
            ]
        )
        with pytest.raises(senorita.ResourceLimitExceeded, match="in the order of an index"):
            coll.find({"kind": "a"}, sort="day").to_list()
        coll.create_index("day")
        want = [d["_id"] for d in sorted(coll.find({"kind": "a"}), key=lambda d: d["day"])]
        for _ in range(3):
            sorts.clear()
            query = coll.find({"kind": "a"}, sort="day")
            assert [d["_id"] for d in query.to_list()] == want
            stats = query._budget.stats  # for the metrics, and the log of slow queries
            assert stats is not None
            assert (stats.winning_index, stats.sort_in_memory) == ("day_1", False)
            assert len(sorts) < 2  # it tries only once
        assert not sorts
        cluster._plans.clear()
        for _ in range(3):
            query = coll.find({"kind": "a"}, sort="day", skip=1)
            assert [d["_id"] for d in query] == want[1:]
            plan = query.explain()
            assert (plan.winning_index, plan.sort_in_memory) == ("day_1", False)
            assert plan.returned == len(want) - 1
            assert plan.keys_examined == 500  # it does not try the other one again
        page = coll.find({"kind": "a"}, sort="day", limit=240)
        assert [d["_id"] for d in page] == want[:240]


def test_a_sort_that_takes_too_long_keeps_its_plan(coll: senorita.Collection) -> None:
    """Another plan is for sorts that need too much memory."""
    coll.create_index("kind")
    coll.create_index("day")
    coll.insert_many([{"_id": i, "kind": i % 5, "day": i * 7 % 503} for i in range(500)])
    for sort in ("day", [("day", 1), ("kind", 1)]):
        for _ in range(2):
            plan = coll.find({"kind": 1}, sort=sort).explain()
            assert (plan.winning_index, plan.sort_in_memory) == ("kind_1", True)
            for read in (lambda query: query.to_list(), lambda query: next(iter(query))):
                with pytest.raises(senorita.ResourceLimitExceeded, match="time limit"):
                    read(coll.find({"kind": 1}, sort=sort, timeout=1e-9))


def test_long_lists_of_values(orders: senorita.Collection) -> None:
    spec = {"customer": trusted({"$in": list(range(5000))})}
    assert orders.count(spec) == 2000
    plan = orders.find(spec).explain()
    assert (plan.plan, plan.returned) == ("COLLSCAN", 2000)  # it has fewer records
    plan = orders.find(spec, hint="customer_1").explain()
    assert (plan.keys_examined, len(plan.bounds["customer"]["in"])) == (2000, 5000)
    plan = orders.find({"customer": trusted({"$in": list(range(190, 1190))})}).explain()
    assert (plan.plan, plan.returned) == ("COLLSCAN", 100)  # to look each up takes longer
    both = {"status": "new", **spec}
    assert orders.find(both).explain().winning_index == "status_1"
    assert sorted(d["_id"] for d in orders.find(both)) == list(range(0, 2000, 100))


@pytest.mark.sync_only
def test_a_number_comes_from_the_index_alone(orders: senorita.Collection) -> None:
    for spec, alone in (
        ({}, True),
        ({"status": "done"}, True),
        (t"day > 5 and day <= 900", True),
        (t"customer in {[1, 2, 3]}", True),
        (t"status == 'done' and day < 100", True),
        (t"status == 'done' and _id < 100", True),
        (t"_id >= 5 and _id < 300", True),
        ({"missing": None}, False),  # no index
        ({"status": "done", "zone": 1}, False),  # in two of them
        ({"status": "done", "tags": ["t3", "all"]}, False),
        ({"status": "done", "$or": [{"zone": 1}, {"zone": 2}]}, False),
        (t"day != 3", False),
        (t"'all' in tags", False),  # one with "all" twice would count once
        (t"status.startswith('d')", False),
    ):
        want = len(orders.find(spec, hint="$natural").to_list())
        cursor = orders.find(spec)
        cursor._budget.start()
        assert cursor._count() == orders.count(spec) == want, spec
        assert cursor._budget.stats is not None
        assert (cursor._budget.stats.records_examined == 0) is alone, spec


def test_limit_without_sort_returns_any_matching_records(people: senorita.Collection) -> None:
    docs = people.find(F.age < 10, limit=5).to_list()
    assert len(docs) == 5
    assert all(d["age"] < 10 for d in docs)


@pytest.mark.parametrize("direction", [ASC, DESC])
def test_other_elements_may_meet_the_other_conditions(
    coll: senorita.Collection, direction: int
) -> None:
    coll.insert_many(
        [
            {"_id": 1, "tags": ["a", "b"]},
            {"_id": 2, "tags": ["a"]},
            {"_id": 3, "tags": "a"},
            {"_id": 4, "tags": [3, "a"]},
        ]
    )
    coll.create_index([("tags", direction)])
    both = [
        ((F.tags == "a") & (F.tags == "b"), [1]),
        (F.tags.contains("a") & F.tags.contains("b"), [1]),
        (F.tags.in_(["b", "x"]) & F.tags.in_(["a", "y"]), [1]),
        ((F.tags < 5) & (F.tags < "x"), [4]),  # one element is a number, one a text
        ((F.tags > 2) & (F.tags >= "a"), [4]),
        ((F.tags > 5) & (F.tags < "x"), []),
    ]
    for spec, ids in both:
        cursor = coll.find(spec)
        assert (cursor.explain().winning_index, [d["_id"] for d in cursor]) == (
            f"tags_{direction}",
            ids,
        ), spec


def _plan(coll: senorita.Collection, condition: Any) -> tuple[str | None, list[Any], int]:
    """The index used, the records found, and how many were read for them."""
    found = coll.find(condition)
    stats = found.explain()
    return stats.winning_index, sorted(d["_id"] for d in found), stats.records_examined


def test_an_element_is_found_by_the_index(coll: senorita.Collection) -> None:
    coll.create_index("tags")
    coll.insert_many([{"_id": i, "tags": [f"t{i % 10}", "all"]} for i in range(50)])
    coll.insert_many([{"_id": 50, "tags": []}, {"_id": 51}, {"_id": 52, "tags": 7}])
    assert _plan(coll, t"'t3' in tags") == ("tags_1", [3, 13, 23, 33, 43], 5)
    assert _plan(coll, t"'t3' in tags and 'all' in tags")[:2] == ("tags_1", [3, 13, 23, 33, 43])
    assert _plan(coll, t"'t3' in tags and 't4' in tags")[:2] == ("tags_1", [])
    assert _plan(coll, t"7 in tags") == ("tags_1", [], 1)  # it is one, but holds none
    assert coll.find(t"'t3' in tags").explain().bounds == {"tags": {"contains": "t3"}}
    # A text can contain it as well, so the index no longer knows every answer.
    coll.insert_one({"_id": 53, "tags": "not3"})
    assert _plan(coll, t"'t3' in tags")[:2] == (None, [3, 13, 23, 33, 43, 53])
    assert _plan(coll, t"7 in tags")[0] == "tags_1"  # but no text contains a number
    coll.delete_one({"_id": 53})
    assert _plan(coll, t"'t3' in tags")[0] is None  # it noted that there was one
    coll.drop_index("tags_1")
    coll.create_index("tags")
    assert _plan(coll, t"'t3' in tags") == ("tags_1", [3, 13, 23, 33, 43], 5)


@pytest.mark.parametrize("value", ["a t3", {"t3": 1}, b"t3"], ids=repr)
def test_what_an_index_does_not_know(coll: senorita.Collection, value: Any) -> None:
    for before in (True, False):  # the index is made before the record, or after it
        coll.drop()
        if before:
            coll.create_index([("kind", ASC), ("tags", ASC)])
        coll.insert_many([{"_id": 1, "tags": ["t3"]}, {"_id": 2, "tags": ["x"]}])
        coll.update_one({"_id": 2}, {"$set": {"tags": value}})
        if not before:
            coll.create_index([("kind", ASC), ("tags", ASC)])
        ids = [1] if isinstance(value, bytes) else [1, 2]
        assert _plan(coll, t"kind is None and 't3' in tags")[:2] == ("kind_1_tags_1", ids)
        assert coll.count(t"kind is None and {b't3'} in tags") == (isinstance(value, bytes))


def test_a_beginning_is_found_by_the_index(coll: senorita.Collection) -> None:
    names = [
        "Desk",
        "Desk lamp",
        "Des",
        "Desl",
        "desk",
        "Dess",
        "Lamp",
        "Desk\x00",
        "Desk\U0010ffff",
    ]
    coll.insert_many([{"_id": i, "name": name} for i, name in enumerate([*names, ["Desk 2"], 5])])
    for direction in (ASC, DESC):
        name = coll.create_index([("other", ASC), ("name", direction)])
        only_texts = coll.create_index([("name", direction)])
        assert _plan(coll, t"name.startswith('Desk')")[:2] == (only_texts, [0, 1, 7, 8, 9])
        assert _plan(coll, t"name.startswith('Desk') and other is None")[:2] == (
            name,
            [0, 1, 7, 8, 9],
        )
        coll.drop_indexes()
    coll.delete_one({"_id": 9})  # the only list: now both ends of the range hold
    for direction in (ASC, DESC):
        index = coll.create_index([("name", direction)])
        assert _plan(coll, t"name.startswith('Desk')")[:2] == (index, [0, 1, 7, 8])
        assert _plan(coll, t"name.startswith('Desk')")[2] <= 5
        assert _plan(coll, t"name.startswith('Desk') and name > 'Desk'")[:2] == (index, [1, 7, 8])
        assert _plan(coll, {"name": trusted({"$regex": "^Des."})})[:2] == (
            index,
            [0, 1, 3, 5, 7, 8],
        )
        assert _plan(coll, t"name.lower().startswith('desk')")[0] is None
        assert coll.find(t"name.startswith('Desk')").explain().bounds == {
            "name": {"startswith": "Desk"}
        }
        coll.drop_indexes()


@pytest.mark.parametrize(
    ("pattern", "options", "text"),
    [
        ("^abc", "", "abc"),
        ("^abc.*x", "s", "abc"),
        ("^ab+c", "", "ab"),
        ("^abc*", "", "ab"),
        ("^abc?d", "", "ab"),
        ("^abc{0,2}", "", "ab"),
        (r"^a\.b\ c\-d", "", "a.b c-d"),
        (r"^a\d", "", "a"),
        (r"^a\\b", "", "a\\b"),
        (r"^a\<b", "", "a"),  # the beginning of a word
        ("^a(b|c)", "", ""),
        ("^a|b", "", ""),
        (r"^a\|b", "", "a|b"),
        ("^[a]b", "", ""),
        ("^(?i)abc", "", ""),
        ("abc", "", ""),
        ("^abc", "i", ""),
        ("^abc", "m", ""),
        ("^a b", "x", ""),
        ("^", "", ""),
        ("", "", ""),
    ],
)
def test_the_fixed_beginning_of_a_pattern(pattern: str, options: str, text: str) -> None:
    assert fixed_beginning(pattern, options) == text


def test_the_first_text_after_a_beginning() -> None:
    assert _after("ab") == "ac"
    assert _after("a\ud7ff") == "a\ue000"
    assert _after("a\U0010ffff\U0010ffff") == "b"
    assert _after("\U0010ffff") is None


def test_a_unique_index_is_read_backwards_at_once(coll: senorita.Collection) -> None:
    """Only records without a value can tie in a unique index, and those are read
    forwards. So nothing has to be put in order, and no more is read than asked for."""
    records = [{"_id": i, "n": i if i % 3 else None, "user": i % 2} for i in range(30)]
    coll.insert_many(random.Random(1).sample(records, 30))
    coll.create_index("n", unique=True)
    coll.create_index([("user", ASC), ("n", DESC)], unique=True)
    values = [i for i in range(29, -1, -1) if i % 3]
    nothing = [i for i in range(30) if i % 3 == 0]
    for limit in (1, 5, 20, 24, 30):
        newest = coll.find({}, sort=[("n", DESC)], limit=limit)
        assert [d["_id"] for d in newest] == (values + nothing)[:limit]
        stats = coll.find({}, sort=[("n", DESC)], limit=limit).explain()
        assert (stats.winning_index, stats.reverse, stats.records_examined) == ("n_1", True, limit)
    of_one = coll.find({"user": 1}, sort=[("n", ASC)], limit=7)  # nothing comes first
    assert [d["_id"] for d in of_one] == [3, 9, 15, 21, 27, 1, 5]
    stats = coll.find({"user": 1}, sort=[("n", ASC)], limit=7).explain()
    assert (stats.winning_index, stats.reverse, stats.records_examined) == ("user_1_n_-1", True, 7)


def test_many_values_in_descending_order(coll: senorita.Collection) -> None:
    """Records with the same value are together, and are read forwards."""
    coll.insert_many([{"_id": i, "city": ["Goa", "Pune", "Delhi"][i % 3]} for i in range(30)])
    coll.create_index("city")
    found = coll.find(F.city.in_(["Pune", "Goa"]), sort=[("city", DESC)], limit=12)
    assert [d["_id"] for d in found] == [*range(1, 30, 3), 0, 3]
    stats = coll.find(F.city.in_(["Pune", "Goa"]), sort=[("city", DESC)], limit=12).explain()
    assert (stats.reverse, stats.records_examined) == (True, 12)


def test_no_more_is_read_than_asked_for(coll: senorita.Collection) -> None:
    """The engine looks for the matches itself, and stops at the last one needed."""
    coll.insert_many(
        [{"_id": i, "k": i % 100, "n": i, "t": [i % 100, i % 7 + 200]} for i in range(3000)]
    )
    coll.create_index("k")
    coll.create_index("t")
    rare = {"n": trusted({"$in": [250, 1250, 2950]})}
    since = {"k": 7, "n": trusted({"$gte": 1000})}  # 107, 207 and so on in between
    for spec, skip, limit, plan, examined, returned in (
        (rare, 0, 1, "COLLSCAN", 251, 1),
        (rare, 0, 2, "COLLSCAN", 1251, 2),
        (rare, 1, 1, "COLLSCAN", 1251, 1),
        (rare, 0, 3, "COLLSCAN", 2951, 3),
        (rare, 0, 4, "COLLSCAN", 3000, 3),
        (rare, 0, 0, "COLLSCAN", 3000, 3),  # no limit
        ({}, 5, 2, "COLLSCAN", 7, 2),
        (since, 0, 1, "IXSCAN", 11, 1),
        (since, 2, 3, "IXSCAN", 15, 3),
        (since, 0, 0, "IXSCAN", 30, 20),
        ({"t": 7}, 0, 1, "IXSCAN", 1, 1),  # one entry for each record: no need to compare them
        ({"t": 7}, 0, 0, "IXSCAN", 30, 30),
        ({"_id": trusted({"$in": list(range(500))})}, 0, 3, "IDHACK", 3, 3),
    ):
        stats = coll.find(spec, skip=skip, limit=limit).explain()
        assert (stats.plan, stats.records_examined, stats.returned) == (plan, examined, returned)
        assert stats.keys_examined == (0 if plan == "COLLSCAN" else examined)
        found = coll.find(spec, skip=skip, limit=limit).to_list()
        assert len(found) == returned
    # A sort in memory needs them all.
    assert coll.find(rare, sort="t", limit=1).explain().records_examined == 3000


def test_a_record_with_several_entries_comes_once(coll: senorita.Collection) -> None:
    coll.insert_many([{"_id": i, "t": [i % 3, 5, i % 4 + 10], "n": i % 2} for i in range(600)])
    coll.create_index("t")
    coll.create_index([("t", ASC), ("n", ASC)])
    ids = list(range(600))
    for spec in (
        {"t": trusted({"$in": [0, 1, 2, 5]})},
        {"t": trusted({"$gte": 0})},
        {"t": trusted({"$gte": 0}), "n": 1},
        {"t": 5, "n": trusted({"$gte": 0})},
        {"t": 5, "n": 1},
    ):
        pred = compile_filter(spec)
        want = [i for i in ids if pred({"t": [i % 3, 5, i % 4 + 10], "n": i % 2})]
        for hint in ("t_1", "t_1_n_1"):
            cursor = coll.find(spec, hint=hint)
            assert cursor.explain().winning_index == hint
            assert sorted(d["_id"] for d in cursor) == want, (spec, hint)
            some = coll.find(spec, hint=hint, limit=100).to_list()
            assert len({d["_id"] for d in some}) == min(100, len(want))
        assert coll.count(spec) == len(want)


# --- differential: indexes must never change results ---------------------------------------

VALUES: list[Any] = [
    -3,
    "ab",
    0,
    0.5,
    1,
    2,
    Decimal("2"),
    3,
    "a",
    10,
    "b",
    "",
    None,
    True,
    {"x": 1},
]


def _record(rng: random.Random, i: int, with_texts: bool = False) -> dict[str, Any]:
    doc: dict[str, Any] = {"_id": i}
    for name in ("a", "b", "c"):
        if rng.random() < 0.85:
            doc[name] = rng.choice(VALUES)
    if rng.random() < 0.6:
        doc["arr"] = [rng.choice(VALUES[:9]) for _ in range(rng.randint(0, 3))]
        if with_texts and rng.random() < 0.3:
            doc["arr"] = rng.choice(["ab", "", {"a": 1}, 3])
    if rng.random() < 0.5:
        doc["n"] = {"x": rng.choice(VALUES)}
    return doc


def _condition(rng: random.Random) -> Any:
    value = rng.choice(VALUES)
    kind = rng.randint(0, 11)
    if kind == 9:
        return {"$contains": value}
    if kind == 10:
        return {"$length": rng.choice([1, {"$gt": 1}, {"$ne": 2}])}
    if kind == 11:
        return {"$truthy": rng.random() < 0.5}
    if kind == 8:
        pattern = rng.choice(["^a", "b", "^$", "a|b", "^ab", "^ab?", "^b"])
        return {"$regex": pattern, "$options": rng.choice(["", "", "i"])}
    if kind == 0:
        return value
    if kind == 1:
        return {"$in": rng.sample(VALUES, rng.randint(1, 4))}
    if kind in (2, 3):
        ops = rng.sample(["$gt", "$gte", "$lt", "$lte"], rng.randint(1, 2))
        return {op: rng.choice(VALUES[:12]) for op in ops}
    if kind == 4:
        return {"$ne": value}
    if kind == 5:
        return {"$exists": rng.random() < 0.5}
    if kind == 6:
        return {"$eq": value, "$gte": rng.choice(VALUES[:9])}
    return {"$nin": rng.sample(VALUES, 2)}


def _filter(rng: random.Random) -> dict[str, Any]:
    fields = ["a", "b", "c", "arr", "n.x", "_id"]
    spec: dict[str, Any] = {}
    for name in rng.sample(fields, rng.randint(0, 3)):
        spec[name] = (
            _condition(rng) if name != "_id" else rng.choice([rng.randint(0, 60), {"$gt": 30}])
        )
    if rng.random() < 0.35:  # often more than one condition on the same field
        spec["$and"] = [{rng.choice(fields[:4]): _condition(rng)} for _ in range(rng.randint(1, 3))]
    if rng.random() < 0.1:
        spec["$or"] = [{"a": 1}, {"b": "a"}]
    marked: dict[str, Any] = mark(spec)
    return marked


def _sort(rng: random.Random) -> list[tuple[str, int]] | None:
    if rng.random() < 0.3:
        return None
    return [(f, rng.choice([1, -1])) for f in rng.sample(["a", "b", "c", "_id"], rng.randint(1, 2))]


def _counted(coll: senorita.Collection, spec: Any, hint: str | None, limit: int = 0) -> int:
    cursor = coll.find(spec, hint=hint, limit=limit)
    cursor._budget.start()
    return cursor._count()


def _pages(
    coll: senorita.Collection, spec: Any, sort: Any, size: int, hint: str | None = None
) -> list[Any]:
    """The whole result, page by page."""
    found: list[Any] = []
    token = None
    while True:
        page = coll.find(spec, sort=sort, limit=size, after=token, hint=hint)
        ids = [d["_id"] for d in page]
        found += ids
        assert len(found) < 10_000, "the pages do not end"
        token = page.last_token
        if len(ids) < size:
            return found


# Through asyncio, it is the same planner, but takes twenty times as long.
@pytest.mark.sync_only
@pytest.mark.parametrize("seed", range(int(os.environ.get("SENORITA_TEST_SEEDS", "3"))))
def test_every_plan_of_unique_indexes_returns_the_same_results(
    cluster: senorita.Cluster, seed: int
) -> None:
    """Many records have no value for a unique field, so they tie."""
    rng = random.Random(seed)
    coll = cluster["db"]["diff"]
    numbers, texts = iter(rng.sample(range(100), 50)), iter(rng.sample(range(100, 200), 50))
    records: list[dict[str, Any]] = []
    for i in rng.sample(range(50), 50):
        record: dict[str, Any] = {"_id": i, "a": rng.choice([1, 2, "x", None])}
        for name, value in (("u", next(numbers)), ("v", str(next(texts)))):
            if rng.random() < 0.7:
                nothing = [] if name == "v" and seed % 2 and rng.random() < 0.3 else None
                record[name] = value if rng.random() < 0.6 else nothing
        records.append(record)
    coll.insert_many(records[:25])
    names = [
        coll.create_index("u", unique=True),
        coll.create_index([("v", DESC)], unique=True),
        coll.create_index([("a", ASC), ("u", DESC)], unique=True),
        coll.create_index([("a", DESC), ("v", DESC), ("u", ASC)], unique=True),
        coll.create_index([("u", ASC), ("v", ASC)], unique=True),
    ]
    coll.insert_many(records[25:])
    for _ in range(60):
        spec: dict[str, Any] = {}
        for name, some in (
            ("a", [1, 2, "x", None]),
            ("u", [None, 20, 50, 80]),
            ("v", [None, "150"]),
            ("_id", [10, 25, 40]),
        ):
            if rng.random() < 0.4:
                value = rng.choice(some)
                spec[name] = rng.choice(
                    [
                        value,
                        {"$in": rng.sample(some, 2)},
                        {rng.choice(["$gt", "$gte", "$lt", "$lte"]): value},
                    ]
                )
        spec = mark(spec)
        by = rng.sample(["a", "u", "v", "_id"], rng.randint(1, 3))
        sort = [(f, rng.choice([1, -1])) for f in by]
        skip, limit = rng.choice([0, 0, 2]), rng.choice([0, 1, 3, 9])
        size = rng.choice([1, 4, 10])
        expected = [d["_id"] for d in coll.find(spec, sort=sort, hint="$natural")]
        for hint in [None, *names]:
            where = f"filter={spec} sort={sort} skip={skip} limit={limit} hint={hint}"
            got = coll.find(spec, sort=sort, skip=skip, limit=limit, hint=hint)
            assert [d["_id"] for d in got] == expected[skip:][: limit or None], where
            assert _counted(coll, spec, hint) == len(expected), where
        hint = rng.choice([None, *names])
        assert _pages(coll, spec, sort, size, hint) == expected, f"{spec} {sort} {size} {hint}"
    assert cluster.check(deep=True)["ok"]


@pytest.mark.sync_only
@pytest.mark.parametrize("seed", range(int(os.environ.get("SENORITA_TEST_SEEDS", "3"))))
def test_every_plan_gives_the_order_the_pages_and_the_number(
    cluster: senorita.Cluster, seed: int
) -> None:
    """Few values, so that many records tie, and no arrays but in one field: every
    index delivers orders. Also with records that the transaction itself wrote."""
    rng = random.Random(seed)
    coll = cluster["db"]["ties"]
    values = [None, 1, 2, 2.5, "x", "xy", {"n": 1}, True]

    def record(i: int) -> dict[str, Any]:
        doc: dict[str, Any] = {"_id": i, "t": rng.sample(["p", "q", "r"], rng.randint(0, 3))}
        for name in ("a", "b", "c"):
            if rng.random() < 0.9:
                doc[name] = rng.choice(values[: rng.choice([2, 8])])
        return doc

    for keys in (
        "a",
        [("a", DESC)],
        [("a", ASC), ("b", DESC)],
        [("b", DESC), ("a", DESC)],
        [("a", ASC), ("b", ASC), ("c", DESC)],
        "t",
        [("t", ASC), ("a", ASC)],
        [("a", ASC), ("_id", ASC)],
    ):
        coll.create_index(keys)
    names = [index["name"] for index in coll.list_indexes()][1:]
    coll.insert_many([record(i) for i in rng.sample(range(0, 400, 2), 150)])

    def condition(name: str) -> Any:
        if name == "_id":
            return {rng.choice(["$gt", "$gte", "$lt", "$lte"]): rng.randint(0, 400)}
        some = ["p", "q"] if name == "t" else values[:6]
        return rng.choice(
            [
                rng.choice(some),
                {"$in": rng.sample(some, 2)},
                {rng.choice(["$gt", "$gte", "$lt", "$lte"]): rng.choice(some)},
                {"$gte": 1, "$lt": 2.5},
                {"$ne": 1},
            ]
        )

    def compare(own: senorita.Collection) -> None:
        fields = ["a", "b", "c", "t", "_id"]
        spec = mark({name: condition(name) for name in rng.sample(fields, rng.randint(0, 3))})
        by = rng.sample(["a", "b", "c", "_id"], rng.randint(1, 3))
        sort = [(name, rng.choice([1, -1])) for name in by]
        skip, limit = rng.choice([0, 0, 3]), rng.choice([0, 1, 5, 20])
        size = rng.choice([3, 17, 60])
        expected = [d["_id"] for d in own.find(spec, sort=sort, hint="$natural")]
        for hint in [None, *names]:
            where = f"filter={spec} sort={sort} skip={skip} limit={limit} size={size} hint={hint}"
            got = [d["_id"] for d in own.find(spec, sort=sort, skip=skip, limit=limit, hint=hint)]
            assert got == expected[skip:][: limit or None], where
            assert _counted(own, spec, hint) == len(expected), where
            assert _counted(own, spec, hint, limit) == len(expected[: limit or None]), where
        for hint in (None, rng.choice(names)):
            assert _pages(own, spec, sort, size, hint) == expected, f"{spec} {sort} {size} {hint}"

    for _ in range(25):
        compare(coll)
    with cluster.transaction() as txn:
        own = txn["db"]["ties"]
        own.insert_many([record(i) for i in rng.sample(range(1, 400, 2), 40)])
        own.delete_many({"b": 2})
        own.update_many({"a": 1}, {"$set": {"b": rng.choice(values[:6])}})
        for _ in range(15):
            compare(own)


# SENORITA_TEST_SEEDS=40 searches much longer.
@pytest.mark.parametrize("seed", range(int(os.environ.get("SENORITA_TEST_SEEDS", "3"))))
def test_every_plan_returns_the_same_results(cluster: senorita.Cluster, seed: int) -> None:
    rng = random.Random(seed)
    coll = cluster["db"]["diff"]
    coll.insert_many([_record(rng, i, with_texts=seed % 2 == 1) for i in range(60)])
    names = [
        coll.create_index("a"),
        coll.create_index([("b", DESC)]),
        coll.create_index([("a", ASC), ("c", DESC)]),
        coll.create_index([("c", ASC), ("b", ASC), ("a", DESC)]),
        coll.create_index("arr"),
        coll.create_index("n.x"),
    ]
    # Through asyncio, each question takes twenty times as long.
    for _ in range(120 if isinstance(cluster, senorita.Cluster) else 25):
        spec, sort = _filter(rng), _sort(rng)
        skip, limit = rng.choice([0, 0, 2]), rng.choice([0, 0, 3, 7])

        def run(
            hint: str | None,
            *,
            spec: Any = spec,
            sort: Any = sort,
            skip: int = skip,
            limit: int = limit,
        ) -> list[Any]:
            return [d["_id"] for d in coll.find(spec, sort=sort, skip=skip, limit=limit, hint=hint)]

        expected = run("$natural")
        for hint in [None, *names]:
            got = run(hint)
            where = f"filter={spec} sort={sort} skip={skip} limit={limit} hint={hint}"
            if sort is not None:
                assert got == expected, where  # sorted results: identical sequence
            elif not limit and not skip:
                assert sorted(got) == sorted(expected), where
            else:  # unsorted with skip/limit: any matching records of the right count
                assert len(got) == len(expected), where
                full = {d["_id"] for d in coll.find(spec, hint="$natural")}
                assert set(got) <= full, where
