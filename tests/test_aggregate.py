"""Aggregation pipeline and expressions (both engines)."""

from __future__ import annotations

import random
from decimal import Decimal
from typing import Any

import pytest

import senorita
from senorita import F, literal, trusted
from senorita._query import aggregate as agg_module
from senorita._query.expr import MISSING, compile_expr


@pytest.fixture
def orders(cluster: senorita.Cluster) -> senorita.Collection:
    users = cluster["shop"]["users"]
    users.insert_many(
        [
            {"_id": "a", "name": "Ann", "city": "Pune"},
            {"_id": "b", "name": "Bob", "city": "Goa"},
            {"_id": "c", "name": "Cy", "city": "Pune"},
        ]
    )
    orders = cluster["shop"]["orders"]
    orders.insert_many(
        [
            {"_id": 1, "user": "a", "total": 10, "items": ["x", "y"], "status": "paid"},
            {"_id": 2, "user": "a", "total": 5.5, "items": ["x"], "status": "paid"},
            {"_id": 3, "user": "b", "total": Decimal("7.25"), "items": [], "status": "new"},
            {"_id": 4, "user": "c", "total": None, "status": "new"},
            {"_id": 5, "user": "z", "total": 1, "items": ["y", "y"], "status": "paid"},
        ]
    )
    return orders


def run(coll: senorita.Collection, pipeline: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return coll.aggregate(pipeline).to_list()


# --- expressions ------------------------------------------------------------------

#: More of them than Python computes with.
DIGITS = "1.234567890123456789012345678901234"
DOC = {"a": 6, "b": 4, "s": "Hi", "n": None, "arr": [1, 2, 3], "o": {"x": [{"y": 1}, {"z": 2}]}}


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ("$a", 6),
        ("$missing", MISSING),
        ("$o.x.y", [1]),  # a path crossing an array yields an array
        ("text", "text"),
        ({"$literal": "$a"}, "$a"),
        ({"$add": ["$a", "$b", 1]}, 11),
        ({"$add": ["$a", "$n"]}, None),
        ({"$subtract": ["$a", "$b"]}, 2),
        ({"$multiply": ["$a", Decimal("0.5")]}, Decimal("3.0")),
        ({"$divide": ["$a", "$b"]}, 1.5),
        ({"$mod": ["$a", "$b"]}, 2),
        ({"$abs": -3}, 3),
        ({"$concat": ["$s", "!", "$s"]}, "Hi!Hi"),
        ({"$concat": ["$s", "$missing"]}, None),
        ({"$toUpper": "$s"}, "HI"),
        ({"$toLower": "$missing"}, ""),
        ({"$cond": [{"$gt": ["$a", 5]}, "big", "small"]}, "big"),
        ({"$cond": {"if": "$n", "then": 1, "else": 2}}, 2),
        ({"$ifNull": ["$n", "default"]}, "default"),
        ({"$ifNull": ["$a", "default"]}, 6),
        ({"$eq": ["$a", 6.0]}, True),
        ({"$lt": ["$a", "text"]}, True),  # numbers sort before strings
        ({"$and": ["$a", {"$not": "$n"}]}, True),
        ({"$or": [0, "$missing"]}, False),
        ({"$size": "$arr"}, 3),
        ({"$arrayElemAt": ["$arr", -1]}, 3),
        ({"$arrayElemAt": ["$arr", 9]}, MISSING),
        ({"$in": [2, "$arr"]}, True),
        ({"sum": {"$add": ["$a", 1]}, "gone": "$missing"}, {"sum": 7}),
        (["$a", "$missing"], [6, None]),
        # A tuple is a list, as in filters and records.
        (("$a", ("$b",)), [6, [4]]),
        ({"$add": ("$a", 1)}, 7),
        ({"$in": (6, ("$a", "$b"))}, True),
        # The rest of a division has the sign of the first number.
        *(({"$mod": [a, 3]}, r) for a, r in ((-7, -1), (-6, 0), (-7.5, -1.5), (7.5, 1.5))),
        ({"$mod": [Decimal(-7), 3]}, Decimal(-1)),
        ({"$mod": [-7, -3]}, -1),
        ({"$mod": [7, -3]}, 1),
        ({"$mod": [-(10**30) - 1, 10]}, -1),
        ({"$mod": [Decimal("7.5"), -2]}, Decimal("1.5")),
        # A float among decimals counts as Python shows it.
        ({"$multiply": [Decimal(35), 0.9]}, Decimal("31.5")),
        ({"$add": [Decimal(1), 0.1, 0.2]}, Decimal("1.3")),
        ({"$subtract": [1.1, Decimal(1)]}, Decimal("0.1")),
        ({"$divide": [Decimal("0.7"), 0.7]}, Decimal(1)),
        ({"$abs": Decimal("-1.234567890123456789012345678901234")}, Decimal(DIGITS)),
        ({"$cond": [Decimal("sNaN"), 1, 2]}, 1),
        ("$$ROOT.o.x.y", [1]),
        ("$$CURRENT.a", 6),
    ],
)
def test_expressions(expr: Any, expected: Any) -> None:
    assert compile_expr(expr)(DOC) == expected


@pytest.mark.parametrize(
    ("expr", "message"),
    [
        ({"$bogus": 1}, "unknown expression operator"),
        ({"$add": 1, "x": 2}, "only key"),
        ({"$subtract": [1]}, "takes 2"),
        ({"$cond": {"if": 1}}, "if, then and else"),
        ("$$NOW", "unknown variable"),
        ("$$NOW.x", "unknown variable"),
        (t"a * 2", "t-strings and trusted"),
        ({"x": {"a.b": 1}}, "invalid field name 'a.b'"),
        ({"x": {1: 1}}, "field names must be str"),
    ],
)
def test_invalid_expressions(expr: Any, message: str) -> None:
    with pytest.raises(senorita.ValidationError, match=message):
        compile_expr(expr)


@pytest.mark.parametrize(
    "expr",
    [
        *({"$add": ["$s", 1]}, {"$divide": ["$a", 0]}, {"$size": "$a"}, {"$concat": ["$a"]}),
        *({"$mod": ["$a", 0]}, {"$toUpper": "$o"}, {"$toLower": "$arr"}, {"$toUpper": b"a"}),
        *({"$divide": [1, Decimal("sNaN")]}, {"$mod": [Decimal("sNaN"), 1]}),
    ],
)
def test_expression_runtime_errors(expr: Any) -> None:
    with pytest.raises(senorita.ValidationError):
        compile_expr(expr)(DOC)


# --- stages -----------------------------------------------------------------------


def test_division_by_zero() -> None:
    for op in ("$divide", "$mod"):
        for zero in (0, 0.0, Decimal(0)):
            for number in (0, 1.5, Decimal(1)):
                with pytest.raises(senorita.ValidationError, match=rf"\{op} by zero"):
                    compile_expr({op: [number, zero]})({})


def test_group_accumulators(orders: senorita.Collection) -> None:
    out = run(
        orders,
        [
            {"$sort": {"_id": 1}},
            {
                "$group": {
                    "_id": "$status",
                    "n": {"$count": {}},
                    "sum": {"$sum": "$total"},
                    "avg": {"$avg": "$total"},
                    "min": {"$min": "$total"},
                    "max": {"$max": "$total"},
                    "users": {"$addToSet": "$user"},
                    "all_items": {"$push": "$items"},
                    "first": {"$first": "$_id"},
                    "last": {"$last": "$_id"},
                    "ones": {"$sum": 1},
                }
            },
            {"$sort": {"_id": 1}},
        ],
    )
    assert out == [
        {
            "_id": "new",
            "n": 2,
            "sum": Decimal("7.25"),  # None is ignored by $sum/$avg/$min/$max
            "avg": Decimal("7.25"),
            "min": Decimal("7.25"),
            "max": Decimal("7.25"),
            "users": ["b", "c"],
            "all_items": [[]],  # $push skips missing values
            "first": 3,
            "last": 4,
            "ones": 2,
        },
        {
            "_id": "paid",
            "n": 3,
            "sum": 16.5,
            "avg": 5.5,
            "min": 1,
            "max": 10,
            "users": ["a", "z"],
            "all_items": [["x", "y"], ["x"], ["y", "y"]],
            "first": 1,
            "last": 5,
            "ones": 3,
        },
    ]


def test_group_by_computed_and_null_keys(orders: senorita.Collection) -> None:
    out = run(
        orders,
        [
            {"$group": {"_id": {"big": {"$gt": ["$total", 6]}}, "ids": {"$push": "$_id"}}},
            {"$sort": {"_id": 1}},
        ],
    )
    assert [(g["_id"], sorted(g["ids"])) for g in out] == [
        ({"big": False}, [2, 4, 5]),
        ({"big": True}, [1, 3]),
    ]
    whole = run(orders, [{"$group": {"_id": None, "n": {"$count": {}}}}])
    assert whole == [{"_id": None, "n": 5}]


def test_unwind(orders: senorita.Collection) -> None:
    out = run(orders, [{"$sort": {"_id": 1}}, {"$unwind": "$items"}, {"$project": {"items": 1}}])
    assert [(d["_id"], d["items"]) for d in out] == [
        (1, "x"),
        (1, "y"),
        (2, "x"),
        (5, "y"),
        (5, "y"),
    ]
    kept = run(
        orders,
        [
            {"$sort": {"_id": 1}},
            {
                "$unwind": {
                    "path": "$items",
                    "preserveNullAndEmptyArrays": True,
                    "includeArrayIndex": "i",
                }
            },
        ],
    )
    assert [(d["_id"], d.get("items"), d["i"]) for d in kept][:5] == [
        (1, "x", 0),
        (1, "y", 1),
        (2, "x", 0),
        (3, [], None),
        (4, None, None),
    ]


def test_project_add_fields_unset(orders: senorita.Collection) -> None:
    first = [{"$sort": {"_id": 1}}, {"$limit": 1}]
    assert run(
        orders, [*first, {"$project": {"user": 1, "double": {"$multiply": ["$total", 2]}}}]
    ) == [{"_id": 1, "user": "a", "double": 20}]
    assert run(orders, [*first, {"$project": {"_id": 0, "total": 1}}]) == [{"total": 10}]
    assert run(orders, [*first, {"$project": {"items": 0, "status": 0}}]) == [
        {"_id": 1, "user": "a", "total": 10}
    ]
    whole = run(orders, first)[0]
    assert run(orders, [*first, {"$project": {"_id": 1}}]) == [{"_id": 1}]
    assert run(orders, [*first, {"$project": {"_id": 0}}]) == [
        {k: v for k, v in whole.items() if k != "_id"}
    ]
    assert run(orders, [*first, {"$project": {"_id": 0, "x": {"$add": [1, 2]}}}]) == [{"x": 3}]
    added = run(orders, [*first, {"$set": {"meta.n": {"$size": "$items"}, "total": "$missing"}}])
    assert added[0]["meta"] == {"n": 2} and "total" not in added[0]
    assert "status" not in run(orders, [*first, {"$unset": ["status", "items"]}])[0]
    with pytest.raises(senorita.ValidationError, match="mix"):
        run(orders, [{"$project": {"a": 0, "b": 1}}])


def stages(record: dict[str, Any], *pipeline: dict[str, Any]) -> list[dict[str, Any]]:
    """What the pipeline makes of one record. Each dict and list in it has one place."""
    with senorita.open_cluster() as cluster:
        coll = cluster["db"]["items"]
        coll.insert_one({"_id": 1, **record})
        found = coll.aggregate(list(pipeline)).to_list()
    places: set[int] = set()
    waiting: list[Any] = [found]
    while waiting:
        value = waiting.pop()
        assert id(value) not in places, value
        places.add(id(value))
        inside = value.values() if isinstance(value, dict) else value
        waiting += [inner for inner in inside if isinstance(inner, (dict, list))]
    return found


def test_a_stage_changes_the_field_that_it_names_and_no_other() -> None:
    record = {"x": {"c": 1, "d": [1]}}
    # The same dict in several fields, and then one of them changes.
    assert stages(record, {"$addFields": {"a": "$x", "b": "$x"}}, {"$addFields": {"a.c": 5}}) == [
        {"_id": 1, **record, "a": {"c": 5, "d": [1]}, "b": {"c": 1, "d": [1]}}
    ]
    assert stages(record, {"$project": {"a": "$x", "x": 1}}, {"$unset": "a.c"}) == [
        {"_id": 1, **record, "a": {"d": [1]}}
    ]
    assert stages(record, {"$project": {"x": 1, "x.c": literal(7), "a": "$x"}}) == [
        {"_id": 1, "x": {"c": 7, "d": [1]}, "a": {"c": 1, "d": [1]}}
    ]
    assert stages(record, {"$project": {"x": 1, "x.c.e": literal(7), "_id": 0}}) == [
        {"x": {"c": {"e": 7}, "d": [1]}}
    ]
    group = {"$group": {"_id": "$x", "all": {"$push": "$x"}, "one": {"$first": "$x"}}}
    assert stages(record, group, {"$set": {"one.c": 9, "_id.c": 8}}) == [
        {"_id": {"c": 8, "d": [1]}, "all": [record["x"]], "one": {"c": 9, "d": [1]}}
    ]
    group = {"$group": {"_id": 1, "all": {"$push": {"a": "$x", "b": "$x"}}}}
    assert stages(record, group, {"$unset": "all.b.c"}) == [
        {"_id": 1, "all": [{"a": record["x"], "b": {"d": [1]}}]}
    ]
    group = {"$group": {"_id": "$x", "a": {"$push": "$$ROOT"}, "b": {"$max": "$x"}}}
    assert stages(record, group, {"$unset": ["b.c", "_id.d"]}) == [
        {"_id": {"c": 1}, "a": [{"_id": 1, **record}], "b": {"d": [1]}}
    ]
    # Each field is computed from the record as it came.
    assert stages({"a": 1, "b": 2}, {"$set": {"a": "$b", "b": "$a"}}) == [
        {"_id": 1, "a": 2, "b": 1}
    ]
    # A record that holds itself would never end.
    assert stages({"a": 5}, {"$addFields": {"me": "$$ROOT"}}) == [
        {"_id": 1, "a": 5, "me": {"_id": 1, "a": 5}}
    ]
    # Neither do the records from one array share the rest.
    first, second = stages({"n": [1, 2], "x": {"c": [1]}}, {"$unwind": "$n"})
    first["x"]["c"].append(2)
    assert second == {"_id": 1, "n": 2, "x": {"c": [1]}}


def test_fields_inside_fields_as_in_mongodb() -> None:
    a = {"a": {"b": 3, "c": 2}}
    nested = [{"q": 1, "p": 2}, {"q": 3}, 7, [{"q": 4}]]

    def one(record: dict[str, Any], stage: dict[str, Any]) -> dict[str, Any]:
        [found] = stages(record, stage)
        assert found.pop("_id") == 1
        return found

    # A dict that is no expression names fields inside the field.
    assert one(a, {"$project": {"a": {"b": 1}}}) == {"a": {"b": 3}}
    assert one(a, {"$project": {"a": {"b": True}}}) == {"a": {"b": 3}}
    assert one(a, {"$project": {"a.b": 1.0}}) == {"a": {"b": 3}}
    assert one(a, {"$project": {"a": {"b": 0}}}) == {"a": {"c": 2}}
    assert one(a, {"$project": {"a": {"c": 1, "sum": {"$add": ["$a.b", 5]}}}}) == {
        "a": {"c": 2, "sum": 8}
    }
    assert one(a, {"$set": {"a": {"b": 5}}}) == {"a": {"b": 5, "c": 2}}
    assert one(a, {"$set": {"a": literal({"b": 5})}}) == {"a": {"b": 5}}
    assert one(a, {"$set": {"a": {}, "x": {"y": "$missing"}}}) == {"a": {}, "x": {}}
    # A list on the way stands for each of its elements, and a value becomes a dict.
    assert one({"l": nested}, {"$unset": ["l.q"]}) == {"l": [{"p": 2}, {}, 7, [{"q": 4}]]}
    assert one({"l": nested}, {"$set": {"l.q": 0}}) == {
        "l": [{"q": 0, "p": 2}, {"q": 0}, {"q": 0}, [{"q": 0}]]
    }
    assert one({"l": nested}, {"$set": {"l.q": "$missing"}}) == {"l": [{"p": 2}, {}, {}, [{}]]}
    assert one({"l": nested}, {"$project": {"l.p": 1, "l.n": {"$size": "$l"}}}) == {
        "l": [{"p": 2, "n": 4}, {"n": 4}]
    }
    assert one({"l": nested}, {"$project": {"l.n": literal([1])}}) == {
        "l": [{"n": [1]}, {"n": [1]}]
    }
    assert one({"v": 5}, {"$set": {"v.w.x": 1}}) == {"v": {"w": {"x": 1}}}
    # A number is a position in a list, as in updates.
    assert one({"l": [5, {"q": 1}]}, {"$set": {"l.0": 6, "l.1.q": 2, "l.3": 7}}) == {
        "l": [6, {"q": 2}, None, 7]
    }
    assert one({"l": [5, 6]}, {"$set": {"l.0": "$missing", "l.9": "$missing"}}) == {"l": [None, 6]}
    assert one({"l": nested, "v": [0]}, {"$set": {"l.q": "$v"}})["l"][1] == {"q": [0]}
    # The _id can go, and stands first if it stays.
    assert stages(a, {"$project": {"_id": "$missing", "a": 1}}) == [a]
    assert stages(a, {"$project": {"_id": 0, "a": 1}}, {"$project": {"a": 1, "b": "$a.b"}}) == [
        {**a, "b": 3}
    ]
    [found] = stages(a, {"$set": {"_id": 5}}, {"$project": {"a": 1, "_id": 1}})
    assert list(found) == ["_id", "a"]


@pytest.mark.parametrize(
    ("stage", "message"),
    [
        ({"$project": {"a": 5}}, "takes 1 or 0 or an expression for 'a'"),
        ({"$project": {"a": {"b": 2.5}}}, "takes 1 or 0 or an expression for 'a.b'"),
        ({"$project": {"a": Decimal(1)}}, "takes 1 or 0"),
        ({"$project": {"a": {"b.c": 1}}}, "invalid field name 'b.c'"),
        ({"$project": {"a": {"b": 0}, "c": 1}}, "cannot mix"),
        ({"$project": {5: 1}}, "field path must be"),
        ({"$set": {".".join("a" * 501): 1}}, "more than 500 levels"),
        ({"$set": {"a": {"b": 1, "$add": [1, 2]}}}, "only key"),
        ({"$unset": 5}, "field name or a list"),
        ({"$unset": ["a", "a.b"]}, "collide"),
    ],
)
def test_invalid_stages(stage: dict[str, Any], message: str) -> None:
    with pytest.raises(senorita.SenoritaError, match=message):
        stages({}, stage)
    deep: dict[str, Any] = {}
    for _ in range(600):
        deep = {"a": deep}
    with pytest.raises(senorita.SenoritaError, match="more than 500 levels"):
        stages({}, {"$project": deep})


def test_what_is_put_in_a_record_is_as_if_it_came_from_the_database() -> None:
    value = {"b": bytearray(b"ab"), "t": (1, [memoryview(b"c")])}
    [found] = stages({}, {"$set": {"x": literal(value), "y": literal((1,))}})
    assert repr(found) == repr({"_id": 1, "x": {"b": b"ab", "t": [1, [b"c"]]}, "y": [1]})


def test_the_first_of_equal_numbers_stays() -> None:
    values = [2, 1.0, 1, Decimal(1), Decimal("2.0"), 2.0]
    ops = {op: {f"${op}": "$n"} for op in ("min", "max")}
    [found] = stages({"n": values}, {"$unwind": "$n"}, {"$group": {"_id": None, **ops}})
    assert repr(found) == repr({"_id": None, "min": 1.0, "max": 2})


def test_min_and_max_keep_one_value_for_each_group() -> None:
    with senorita.open_cluster(sort_memory_limit="64KiB") as cluster:
        coll = cluster["db"]["items"]
        coll.insert_many([{"_id": n, "text": f"{n:04}" * 1000} for n in range(100)])
        for op, n in (("$max", 99), ("$min", 0), ("$first", 0), ("$last", 99)):
            [found] = coll.aggregate([{"$group": {"_id": 1, "x": {op: "$text"}}}])
            assert found["x"] == f"{n:04}" * 1000
        with pytest.raises(senorita.ResourceLimitExceeded):
            coll.aggregate([{"$group": {"_id": 1, "x": {"$push": "$text"}}}]).to_list()


def test_unwind_says_when_a_list_is_in_the_way() -> None:
    record = {"a": [{"b": [1, 2]}], "c": {"d": [3, 4]}}
    with pytest.raises(senorita.ValidationError, match=r"'\$a.b' goes through a list"):
        stages(record, {"$unwind": "$a.b"})
    found = stages(record, {"$unwind": "$a"}, {"$unwind": "$a.b"}, {"$unwind": "$c.d"})
    assert [(d["a"]["b"], d["c"]["d"]) for d in found] == [(1, 3), (1, 4), (2, 3), (2, 4)]
    assert stages(record, {"$unwind": "$c.x"}) == stages(record, {"$unwind": "$x.y"}) == []


def test_closing_a_pipeline(cluster: senorita.Cluster) -> None:
    """It holds nothing any more, though the cursor itself is still there."""
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": n} for n in range(300)])
    cursor = coll.aggregate([{"$match": {}}, {"$addFields": {"a": 1}}, {"$match": {"a": 1}}])
    assert next(iter(cursor))["_id"] == 0
    assert cluster.stats()["open_snapshots"] == 1
    cursor.close()
    assert cluster.stats()["open_snapshots"] == 0
    assert list(cursor) == []


def test_lookup_joins_by_equality(orders: senorita.Collection) -> None:
    orders.database["users"].create_index("city")
    out = run(
        orders,
        [
            {"$sort": {"_id": 1}},
            {"$lookup": {"from": "users", "localField": "user", "foreignField": "_id", "as": "u"}},
            {
                "$project": {
                    "_id": 1,
                    "name": {"$arrayElemAt": ["$u.name", 0]},
                    "found": {"$size": "$u"},
                }
            },
        ],
    )
    assert [(d["_id"], d.get("name"), d["found"]) for d in out] == [
        (1, "Ann", 1),
        (2, "Ann", 1),
        (3, "Bob", 1),
        (4, "Cy", 1),
        (5, None, 0),
    ]
    # Array local fields match any element; the other side may use an index.
    cities = (
        orders.database["users"]
        .aggregate(
            [
                {"$group": {"_id": "$city", "names": {"$push": "$name"}}},
                {
                    "$lookup": {
                        "from": "users",
                        "localField": "_id",
                        "foreignField": "city",
                        "as": "people",
                    }
                },
                {"$project": {"n": {"$size": "$people"}}},
                {"$sort": {"_id": 1}},
            ]
        )
        .to_list()
    )
    assert cities == [{"_id": "Goa", "n": 1}, {"_id": "Pune", "n": 2}]


def test_count_skip_limit_after_blocking_stages(orders: senorita.Collection) -> None:
    assert run(orders, [{"$match": {"status": "paid"}}, {"$count": "paid"}]) == [{"paid": 3}]
    assert run(orders, [{"$match": {"status": "nope"}}, {"$count": "n"}]) == []
    out = run(
        orders, [{"$group": {"_id": "$user"}}, {"$sort": {"_id": -1}}, {"$skip": 1}, {"$limit": 2}]
    )
    assert out == [{"_id": "c"}, {"_id": "b"}]


def test_leading_stages_are_pushed_down_to_an_index(orders: senorita.Collection) -> None:
    orders.create_index("status")
    cursor = orders.aggregate(
        [
            {"$match": {"status": "paid"}},
            {"$match": F.total > 2},
            {"$sort": {"_id": -1}},
            {"$limit": 5},
            {"$project": {"total": 1}},
        ]
    )
    plan = cursor.explain()
    assert plan["find"]["winning_index"] == "status_1"
    assert plan["stages"] == ["$project"]
    assert cursor.to_list() == [{"_id": 2, "total": 5.5}, {"_id": 1, "total": 10}]


def test_group_limit(orders: senorita.Collection, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(agg_module, "MAX_GROUPS", 2)
    with pytest.raises(senorita.ResourceLimitExceeded, match="groups"):
        run(orders, [{"$group": {"_id": "$_id"}}])


@pytest.mark.parametrize(
    ("pipeline", "message"),
    [
        ("not a list", "list of stages"),
        ([{"$match": {}, "$limit": 1}], "one key"),
        ([{"match": {}}], "start with"),
        ([{"$bogus": {}}], "unknown stage"),
        ([{"$facet": {}}], "not supported yet"),
        ([{"$limit": 0}], "positive"),
        ([{"$skip": -1}], "non-negative"),
        ([{"$sort": {}}], "non-empty"),
        ([{"$group": {"n": {"$sum": 1}}}], "_id"),
        ([{"$group": {"_id": 1, "n": {"$median": 1}}}], "unknown accumulator"),
        ([{"$group": {"_id": 1, "n": {"$count": 1}}}], "empty dict"),
        ([{"$lookup": {"from": "u", "pipeline": [], "as": "x"}}], "pipeline"),
        ([{"$lookup": {"from": "u", "as": "x"}}], "exactly"),
        ([{"$unwind": "items"}], "'\\$tags'"),
        ([{"$count": ""}], "field name"),
        ([{"$match": {"a": trusted({"$bogus": 1})}}], "unknown operator"),
        ([{"$match": {"a": {"$gt": 1}}}], "refused in a plain dict"),
        ([{"$match": None}], "must be a dict"),
        ([{"$skip": 1}, {"$match": None}], "must be a dict"),
    ],
)
def test_invalid_pipelines_fail_before_running(
    orders: senorita.Collection, pipeline: Any, message: str
) -> None:
    with pytest.raises(senorita.ValidationError, match=message):
        orders.aggregate(pipeline)


def test_group_matches_a_reference_computation(cluster: senorita.Cluster) -> None:
    rng = random.Random(7)
    coll = cluster["db"]["g"]
    docs = [
        {"_id": i, "k": rng.choice(["a", "b", "c", None]), "v": rng.choice([1, 2.5, -3, None])}
        for i in range(300)
    ]
    coll.insert_many(docs)
    out = run(
        coll,
        [
            {"$sort": {"_id": 1}},
            {
                "$group": {
                    "_id": "$k",
                    "sum": {"$sum": "$v"},
                    "max": {"$max": "$v"},
                    "n": {"$count": {}},
                }
            },
        ],
    )
    expected: dict[Any, dict[str, Any]] = {}
    for d in docs:
        g = expected.setdefault(d["k"], {"sum": 0, "max": None, "n": 0})
        g["n"] += 1
        if d["v"] is not None:
            g["sum"] += d["v"]
            g["max"] = d["v"] if g["max"] is None else max(g["max"], d["v"])
    assert {g["_id"]: {"sum": g["sum"], "max": g["max"], "n": g["n"]} for g in out} == expected
