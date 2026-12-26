"""``F``: filters and sort keys written as Python expressions."""

from __future__ import annotations

import copy
import functools
import operator
import pickle
import re
from typing import Any

import pytest

import senorita
from senorita import ASC, DESC, F, literal, trusted
from senorita._query import Condition, compile_filter, normalize_sort
from senorita._query.builder import Field

DOCS: list[dict[str, Any]] = [
    {"_id": 1, "name": "ann", "price": 30, "tags": ["a", "b"], "addr": {"city": "Pune"}},
    {"_id": 2, "name": "bob", "price": 99.5, "tags": ["b"], "addr": {"city": "Goa"}, "vip": True},
    {"_id": 3, "name": "Cy", "price": "unknown", "tags": "b", "items": [{"sku": "x", "qty": 2}]},
    {"_id": 4, "name": "di", "price": None, "items": [{"sku": "y", "qty": 5}, {"sku": "x"}]},
    {"_id": 5, "name": "a.b", "scores": [82, 85, 88], "m": [[1, 2], 3], "in": {"exists": 1}},
]


def ids(filter: Any) -> list[int]:
    pred = compile_filter(filter)
    return [d["_id"] for d in DOCS if pred(d)]


@pytest.mark.parametrize(
    ("condition", "expected"),
    [
        (F.name == "ann", [1]),
        (F.name != "ann", [2, 3, 4, 5]),
        (F.price < 99.5, [1]),  # type bracketing: text and None are not numbers
        (F.price <= 99.5, [1, 2]),
        (F.price > 30, [2]),
        (F.price >= 30, [1, 2]),
        (40 > F.price, [1]),  # noqa: SIM300 (reversed operands)
        (F.price == None, [4, 5]),  # noqa: E711 (null, or missing)
        (F.addr.city == "Goa", [2]),
        (F["addr.city"] == "Goa", [2]),
        (F.addr["city"] == "Goa", [2]),
        (F.addr == {"city": "Pune"}, [1]),
        (F.items[0].sku == "x", [3]),
        (F.name.in_(["ann", "di"]), [1, 4]),
        (F.name.in_(n for n in ("ann", "di")), [1, 4]),
        (F.name.in_([]), []),
        (F.name.not_in({"ann", "di"}), [2, 3, 5]),
        (F.tags == "b", [1, 2, 3]),  # equal, or an array with an equal element
        (F.tags.contains("b"), [1, 2]),  # an array only
        (F.m.contains([1, 2]), [5]),
        (F.m.contains(2), []),  # one level deep
        (F.vip.exists(), [2]),
        (F.vip.exists(False), [1, 3, 4, 5]),
        (F["in.exists"] == 1, [5]),  # names a Field method has
        (F["in"]["exists"] == 1, [5]),
        (F.name.matches("^[abc]"), [1, 2, 5]),
        (F.name.matches("^[abc]", "i"), [1, 2, 3, 5]),
        (F.name.matches(re.compile("CY", re.I)), [3]),
        (F.name.matches(re.escape("a.b")), [5]),
        (F.items.elem_match((F.sku == "x") & (F.qty > 1)), [3]),
        (F.items.elem_match({"sku": "y"}), [4]),
        (F.items.elem_match((F.qty == 5) | (F.sku == "nope")), [4]),
        (F.scores.elem_match(trusted({"$gt": 82, "$lt": 88})), [5]),
        ((F.name == "ann") | (F.vip == True), [1, 2]),  # noqa: E712
        ((F.price > 10) & (F.price < 50), [1]),
        (~(F.tags == "b"), [4, 5]),
        (~~(F.name == "ann"), [1]),
        (~((F.name == "ann") | (F.name == "bob")), [3, 4, 5]),
        (F.price == literal(30), [1]),
    ],
)
def test_conditions(condition: Any, expected: list[int]) -> None:
    assert ids(condition) == expected


def test_conditions_mix_with_dict_filters() -> None:
    assert ids({"$or": [F.name == "ann", {"name": "bob"}]}) == [1, 2]
    assert ids({"$and": [(F.price > 10) & (F.price < 50), {"tags": "a"}]}) == [1]
    assert ids({"price": trusted({"$gt": 10}), "$nor": [F.vip.exists()]}) == [1]


def test_long_chains_do_not_nest() -> None:
    # 500 conditions are far more than the nesting limit of a filter.
    any_of = functools.reduce(operator.or_, [F.name == f"n{i}" for i in range(500)])
    assert ids(any_of | (F.name == "ann")) == [1]
    all_of = functools.reduce(operator.and_, [F.name != f"n{i}" for i in range(500)])
    assert ids(all_of) == [1, 2, 3, 4, 5]
    assert len(any_of.spec["$or"]) == 500


def test_combining_keeps_every_part_of_a_condition() -> None:
    # A condition made by hand may have several keys: none may get lost.
    both = Condition({"name": "ann", "$and": [{"price": 30}]})
    assert ids(both & (F.tags == "a")) == [1]
    assert ids(Condition({"name": "bob", "$and": [{"tags": "b"}]}) & (F.price > 0)) == [2]
    assert ids(Condition({"name": "ann", "$or": [{"tags": "b"}]}) | (F.name == "di")) == [1, 4]


def test_combining_changes_neither_side() -> None:
    cheap, tagged = F.price < 50, F.tags == "b"
    first = cheap & tagged
    _ = first & (F.name == "zoe")
    assert ids(first) == [1]
    assert ids(cheap) == [1]


# --- what Python cannot express -------------------------------------------------------


@pytest.mark.parametrize(
    "write",
    [
        lambda: (F.a == 1) and (F.b == 2),
        lambda: (F.a == 1) or (F.b == 2),
        lambda: not (F.a == 1),  # noqa: SIM201
        lambda: 1 < F.n < 5,
        lambda: F.status in ["a", "b"],
        lambda: "x" in F.tags,
        lambda: not F.vip,
        lambda: F.vip and F.active,
        lambda: F.a == 1 & F.b == 2,  # & binds tighter than ==
        lambda: (F.a == 1) & F.b,
        lambda: (F.a == 1) & {"b": 2},
        lambda: (F.a == 1) | True,
        lambda: list(F.tags),
        lambda: list(F),  # type: ignore[call-overload]
        lambda: {F.a: 1},
        lambda: F.tags.contain("typo"),  # a field, not a method
    ],
)
def test_mistakes_raise_instead_of_dropping_a_condition(write: Any) -> None:
    with pytest.raises(TypeError):
        write()


def test_mistakes_say_what_to_write_instead() -> None:
    with pytest.raises(TypeError, match=r"&, \| and ~"):
        bool(F.a == 1)
    with pytest.raises(TypeError, match=r"F\.vip == 1"):
        bool(F.vip)
    with pytest.raises(TypeError, match=r"F\.tags\.contains"):
        _ = "x" in F.tags


@pytest.mark.parametrize(
    ("write", "message"),
    [
        (lambda: F.a == F.b, "not with another field"),
        (lambda: F.a < (F.b == 1), "not with another field"),
        (lambda: F.a == trusted({"$gt": 1}), "plain value"),
        (lambda: F.a == re.compile("x"), r"\.matches"),
        (lambda: F.a.in_("abc"), "list of values, got str"),
        (lambda: F.a.in_({"$ne": ""}), "list of values, got dict"),
        (lambda: F.a.in_(5), "list of values, got int"),
        (lambda: F.a.not_in(b"abc"), "list of values, got bytes"),
        (lambda: F.a.exists("yes"), "True or False"),
        (lambda: F["$where"], "invalid field path"),
        (lambda: F[""], "non-empty"),
        (lambda: F.a[""], "field name"),
        (lambda: F.a["$ne"], "invalid field path"),
        (lambda: F.a[-1], "negative"),
        (lambda: F.a[True], "field name"),
        (lambda: F.a[1.5], "field name"),
        (lambda: compile_filter(F.a), "is a field, not a filter"),  # type: ignore[arg-type]
        (lambda: compile_filter({"a": F.a == 1}), "whole filter"),
        (lambda: compile_filter(F.a.matches(5)), "string pattern"),  # type: ignore[arg-type]
        (lambda: compile_filter(F.a.elem_match(5)), r"\$elemMatch needs"),  # type: ignore[arg-type]
        (lambda: compile_filter(F.a.elem_match({})), r"\$elemMatch needs"),
        (lambda: compile_filter({"a": F.b}), "unsupported type Field"),
    ],
)
def test_wrong_operands(write: Any, message: str) -> None:
    with pytest.raises(senorita.ValidationError, match=message):
        write()


# --- fields as objects ----------------------------------------------------------------


def test_every_name_is_a_field() -> None:
    assert str(F._id) == "_id"
    assert str(F.path) == "path" and str(F.a.path) == "a.path" and str(F.a._path) == "a._path"
    assert str(F.a.spec.field) == "a.spec.field"
    assert str(F.items[3].sku) == "items.3.sku"
    assert str(F["naïve name"]) == "naïve name"
    with pytest.raises(AttributeError):
        _ = F.__wrapped__  # special names belong to Python
    with pytest.raises(AttributeError):
        _ = F.a.__wrapped__


def test_fields_can_be_copied_and_pickled() -> None:
    for make in (copy.copy, copy.deepcopy, lambda x: pickle.loads(pickle.dumps(x))):
        assert str(make(F.addr.city)) == "addr.city"
        assert ids(make(F.name == "ann")) == [1]


def test_reprs_show_the_shape_but_not_the_values() -> None:
    assert repr(F) == "F"
    assert repr(F.addr.city) == "F.addr.city"
    assert repr(F["a-b"]) == "F['a-b']"
    assert repr(-F.price) == "-F.price"
    marker = "do-not-show"
    conditions = [
        F.code == marker,
        F.code.in_([marker, marker]),
        (F.code == marker) & (F.n > 3) | ~F.tags.contains(marker),
        F.items.elem_match((F.sku == marker) & (F.qty > 1)),
        F.code.matches(marker),
        F.code.matches(re.compile(marker)),
    ]
    for condition in conditions:
        assert marker not in repr(condition)
    assert repr(F.price < 100) == "<Condition {'price': {'$lt': ...}}>"
    assert (
        repr((F.a == 1) & (F.b != 2)) == "<Condition {'$and': [{'a': ...}, {'b': {'$ne': ...}}]}>"
    )
    assert repr(trusted({"$gt": marker, "$lt": 5})) == "trusted({'$gt': ..., '$lt': ...})"


# --- sorting --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        (F.price, [(("price",), ASC)]),
        (-F.price, [(("price",), DESC)]),
        ([F.city, -F.price], [(("city",), ASC), (("price",), DESC)]),
        ((F.city, -F.price), [(("city",), ASC), (("price",), DESC)]),
        ((F.city, F.price), [(("city",), ASC), (("price",), ASC)]),
        ([F.city, "name", ("price", -1)], [(("city",), 1), (("name",), 1), (("price",), -1)]),
        ([(F.addr.city, DESC)], [(("addr", "city"), DESC)]),
        ((F.price, DESC), [(("price",), DESC)]),
        ("price", [(("price",), ASC)]),
        ("-price", [(("price",), DESC)]),
        (["city", "-addr.zip"], [(("city",), ASC), (("addr", "zip"), DESC)]),
        (("-city", "price"), [(("city",), DESC), (("price",), ASC)]),
        (["-price", F.city, ("name", DESC)], [(("price",), -1), (("city",), 1), (("name",), -1)]),
        # A name that begins with a minus sign.
        (("-price", DESC), [(("-price",), DESC)]),
        ([("-price", ASC)], [(("-price",), ASC)]),
        ({"-price": DESC}, [(("-price",), DESC)]),
        (F["-price"], [(("-price",), ASC)]),
        ([-F["-price"], (F["-n"], ASC)], [(("-price",), DESC), (("-n",), ASC)]),
        ("--price", [(("-price",), DESC)]),
    ],
)
def test_sort_keys(spec: Any, expected: Any) -> None:
    assert normalize_sort(spec) == expected


def test_sort_key_errors() -> None:
    assert normalize_sort(F.price, DESC) == [(("price",), DESC)]
    assert normalize_sort("-price", DESC) == [(("-price",), DESC)]
    for spec in (-F.price, ["price"], {"price": 1}, ("price", 1)):
        with pytest.raises(senorita.ValidationError, match="direction is only allowed"):
            normalize_sort(spec, ASC)
    for spec in ([(F.price, 5)], ("price", 0), (F.price, True), {"price": "-1"}, ("-price", 2)):
        with pytest.raises(senorita.ValidationError, match="must be 1 or -1"):
            normalize_sort(spec)
    for spec in (["price", 5.5], [None], ["price", None], [("a", 1, 2)]):
        with pytest.raises(senorita.ValidationError, match="invalid sort item"):
            normalize_sort(spec)
    for spec in ("-", "", ["price", "-"]):
        with pytest.raises(senorita.ValidationError, match="non-empty"):
            normalize_sort(spec)
    for spec in (5, None, [], {}, ()):
        with pytest.raises(senorita.ValidationError, match="sort specification"):
            normalize_sort(spec)


# --- through collections, on every engine and API -------------------------------------


@pytest.fixture
def stock(coll: senorita.Collection) -> senorita.Collection:
    coll.insert_many(
        [
            {"_id": i, "sku": f"s{i:03}", "price": i % 40, "tags": ["a", "b", "c"][: i % 4]}
            for i in range(200)
        ]
    )
    coll.create_index("sku", unique=True)
    coll.create_index([F.price, -F.sku])
    coll.create_index("tags")
    return coll


def test_the_readme_example(stock: senorita.Collection) -> None:
    found = stock.find((F.price < 10) & F.tags.contains("c")).sort(-F.price).to_list()
    plain = [
        d for d in stock.find({}, sort=[("price", -1)]) if d["price"] < 10 and "c" in d["tags"]
    ]
    assert found == plain and len(found) > 5


@pytest.mark.parametrize(
    ("condition", "index", "examined"),
    [
        (F._id == 7, "_id_", 1),
        (F._id.in_([7, 8]), "_id_", 2),
        (F.sku == "s042", "sku_1", 1),
        ((F.price >= 5) & (F.price < 7), "price_1_sku_-1", 10),  # one range, not two
        (F.tags.contains("c"), "tags_1", 50),
    ],
)
def test_conditions_use_indexes(
    stock: senorita.Collection, condition: Any, index: str, examined: int
) -> None:
    plan = stock.find(condition).explain()
    assert (plan.winning_index, plan.records_examined) == (index, examined)
    assert plan.returned == examined


def test_every_method_takes_a_condition(stock: senorita.Collection, tmp_path: Any) -> None:
    one = F.sku == "s001"
    assert stock.count(one) == 1
    assert stock.count((F.price == 1) & (F.tags == "a")) == 5
    first = stock.find_one(one)
    assert first is not None and first["_id"] == 1
    assert stock.distinct("price", F._id < 3) == [0, 1, 2]
    assert stock.export_ndjson(tmp_path / "out.ndjson", F._id < 3) == 3
    assert stock.update_one(one, {"$set": {"seen": True}}).matched_count == 1
    assert stock.update_many(F._id < 3, {"$inc": {"price": 100}}).modified_count == 3
    assert stock.replace_one(F._id == 2, {"sku": "new"}).modified_count == 1
    assert stock.find_one_and_update(one, {"$unset": {"seen": ""}}) is not None
    assert stock.find_one_and_delete(F._id == 2) == {"_id": 2, "sku": "new"}
    assert stock.delete_one(F._id == 0).deleted_count == 1
    assert stock.delete_many(F._id >= 100).deleted_count == 100
    out = stock.aggregate(
        [{"$match": F._id < 10}, {"$group": {"_id": None, "n": {"$sum": 1}}}, {"$match": F.n > 1}]
    )
    assert out.to_list() == [{"_id": None, "n": 8}]


def test_counting_on_a_collection_that_does_not_exist(coll: senorita.Collection) -> None:
    assert coll.count(F.a == 1) == 0
    with pytest.raises(senorita.ValidationError):
        coll.count(F.a)  # type: ignore[arg-type]


def test_an_upsert_starts_from_the_equal_fields(coll: senorita.Collection) -> None:
    condition = (F.sku == "A1") & (F.size.name == "L") & (F.qty > 5) & F.tags.contains("x")
    result = coll.update_one(condition, {"$set": {"new": True}}, upsert=True)
    assert coll.find_one(F._id == result.upserted_id) == {
        "_id": result.upserted_id,
        "sku": "A1",
        "size": {"name": "L"},
        "new": True,
    }


def test_conditions_remove_array_elements(coll: senorita.Collection) -> None:
    items = [{"sku": "x", "qty": 0}, {"sku": "y", "qty": 0}, {"sku": "x", "qty": 3}]
    coll.insert_one({"_id": 1, "items": items})
    coll.update_one(F._id == 1, {"$pull": {"items": (F.sku == "x") & (F.qty == 0)}})
    assert coll.find_one(F._id == 1) == {"_id": 1, "items": items[1:]}


def test_a_shared_condition_is_safe_to_reuse(stock: senorita.Collection) -> None:
    cheap = F.price < 2
    before = stock.count(cheap)
    stock.update_many(cheap, {"$set": {"flag": [1]}}, upsert=True)
    assert stock.count(cheap & F.flag.contains(1)) == before == stock.count(cheap)


def test_field_is_not_exported_by_accident() -> None:
    assert isinstance(F.a, Field)
    assert "Field" not in senorita.__all__  # easily confused with Pydantic's
