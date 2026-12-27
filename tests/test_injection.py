"""Operator injection: outside input must never become an operator (plan 8.12).

The attack: an application puts a client's JSON value into a filter or an
update, and the client sends ``{"$ne": ""}`` where a string was expected. Here
such values go through every public method that takes a filter or an update, on
both engines and through both APIs.
"""

from __future__ import annotations

import inspect
import io
import json
from collections.abc import Callable, Iterator, Mapping
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

import senorita
from senorita import F, ValidationError, literal, trusted
from senorita._codec import encode_record
from senorita._keys import encode_key
from senorita._query import compile_filter, compile_update
from senorita._query.expr import compile_expr

CODE = "example-code"  # what the attacker does not know
MODES = {strict: senorita.Config(strict_values=strict) for strict in (True, False)}

#: JSON a client could send instead of a string. Each one matches the stored
#: code when it is read as operators (``test_the_attacks_work_...``).
ATTACKS: list[dict[str, Any]] = [
    {"$ne": ""},
    {"$ne": None},
    {"$gt": ""},
    {"$gte": ""},
    {"$lt": "~"},
    {"$lte": "~"},
    {"$in": ["", CODE]},
    {"$nin": []},
    {"$exists": True},
    {"$type": "string"},
    {"$regex": ""},
    {"$regex": ".*", "$options": "s"},
    {"$regex": "^e"},
    {"$not": {"$eq": ""}},
    {"$not": {"$not": {"$exists": True}}},
]

#: More of them: wrong in every mode, or matching only other values.
MALFORMED: list[dict[str, Any]] = [
    {"$eq": CODE[:-1]},
    {"$all": [""]},
    {"$size": 0},
    {"$elemMatch": {"$ne": ""}},
    {"$or": [{"code": {"$ne": ""}}]},
    {"$nor": [{}]},
    {"$where": "return true"},
    {"$expr": True},
    {"$unknown": 1},
    {"$": 1},
    {"$ne": "", "x": 1},
    {"x": 1, "$ne": ""},
]

Call = Callable[[senorita.Collection, Any], Any]

#: Every method of a collection that takes a filter.
BY_FILTER: dict[str, Call] = {
    "find": lambda c, f: c.find(f).to_list(),
    "find_one": lambda c, f: c.find_one(f),
    "count": lambda c, f: c.count(f),
    "distinct": lambda c, f: c.distinct("_id", f),
    "export_ndjson": lambda c, f: c.export_ndjson(io.StringIO(), f),
    "update_one": lambda c, f: c.update_one(f, {"$set": {"hit": 1}}).matched_count,
    "update_many": lambda c, f: c.update_many(f, {"$set": {"hit": 1}}).matched_count,
    "replace_one": lambda c, f: c.replace_one(f, {"hit": 1}).matched_count,
    "find_one_and_update": lambda c, f: c.find_one_and_update(f, {"$set": {"hit": 1}}),
    "find_one_and_replace": lambda c, f: c.find_one_and_replace(f, {"hit": 1}),
    "find_one_and_delete": lambda c, f: c.find_one_and_delete(f),
    "delete_one": lambda c, f: c.delete_one(f).deleted_count,
    "delete_many": lambda c, f: c.delete_many(f).deleted_count,
}
#: Every method that takes a pipeline, with the filter first and after another stage.
BY_PIPELINE: dict[str, Call] = {
    "aggregate": lambda c, f: c.aggregate([{"$match": f}]).to_list(),
    "aggregate, later stage": lambda c, f: c.aggregate(
        [{"$skip": 0}, {"$unset": "x"}, {"$match": f}]
    ).to_list(),
}
#: Every method that takes an update.
BY_UPDATE: dict[str, Call] = {
    "update_one": lambda c, u: c.update_one({"_id": 1}, u),
    "update_many": lambda c, u: c.update_many({"_id": 1}, u),
    "find_one_and_update": lambda c, u: c.find_one_and_update({"_id": 1}, u),
}
#: Where an application can put a client's value in a filter.
POSITIONS: dict[str, Callable[[Any], Any]] = {
    "field": lambda v: {"user": "ann", "code": v},
    "path": lambda v: {"nested.code": v},
    "$and": lambda v: {"$and": [{"user": "ann"}, {"code": v}]},
    "$or": lambda v: {"$or": [{"user": "nobody"}, {"code": v}]},
    "$nor": lambda v: {"$nor": [{"user": "bob"}, {"code": v}]},
    "$elemMatch": lambda v: {"items": trusted({"$elemMatch": {"code": v}})},
    "F.elem_match": lambda v: F.items.elem_match({"code": v}),
}


def accepted(call: Callable[..., Any], *args: Any) -> bool:
    """Whether ``call`` went through, instead of being refused."""
    try:
        call(*args)
    except ValidationError:
        return False
    return True


@pytest.fixture
def users(coll: senorita.Collection) -> senorita.Collection:
    return fill(coll)


def fill(coll: senorita.Collection) -> senorita.Collection:
    coll.insert_many(
        [
            {
                "_id": 1,
                "user": "ann",
                "code": CODE,
                "nested": {"code": CODE},
                "items": [{"code": CODE}],
                "tags": ["a", "b", {"k": 1}],
            },
            {"_id": 2, "user": "bob", "code": "another-code", "tags": []},
        ]
    )
    return coll


@pytest.fixture
def unchanged(users: senorita.Collection) -> Iterator[None]:
    before = users.find({}, sort="_id").to_list()
    yield
    assert users.find({}, sort="_id").to_list() == before


# --- the suite covers the API ---------------------------------------------------------


@pytest.mark.parametrize("cls", [senorita.Collection, senorita.AsyncCollection])
def test_every_method_that_takes_a_filter_or_an_update_is_covered(cls: type) -> None:
    """A method added later must be added to this suite."""
    taking: dict[str, set[str]] = {"filter": set(), "update": set(), "pipeline": set()}
    for name, method in inspect.getmembers(cls, inspect.isfunction):
        if not name.startswith("_"):
            for parameter in taking.keys() & inspect.signature(method).parameters.keys():
                taking[parameter].add(name)
    assert taking == {
        "filter": set(BY_FILTER),
        "update": set(BY_UPDATE),
        "pipeline": {"aggregate"},
    }


# --- filters --------------------------------------------------------------------------


@pytest.mark.parametrize("attack", ATTACKS, ids=str)
def test_the_attacks_work_when_strict_values_is_off(attack: dict[str, Any]) -> None:
    """The control: without strict mode each attack matches the unknown code, so
    the tests below would notice if strict mode let one through."""
    with senorita.open_cluster(strict_values=False) as cluster:
        users = fill(cluster["shop"]["users"])
        for position, build in POSITIONS.items():
            if position != "$nor":  # there a match hides the record
                found = users.find_one(build(attack))
                assert found is not None and found["_id"] == 1, position


@pytest.mark.parametrize("method", [*BY_FILTER, *BY_PIPELINE])
@pytest.mark.usefixtures("unchanged")
def test_operators_in_a_plain_dict_are_refused(users: senorita.Collection, method: str) -> None:
    call = (BY_FILTER | BY_PIPELINE)[method]
    let_through = [
        (position, attack)
        for position, build in POSITIONS.items()
        for attack in ATTACKS + MALFORMED
        if accepted(call, users, build(attack))
    ]
    assert let_through == []


@pytest.mark.parametrize("method", [*BY_FILTER, *BY_PIPELINE])
@pytest.mark.usefixtures("unchanged")
def test_a_literal_is_only_ever_compared(users: senorita.Collection, method: str) -> None:
    call = (BY_FILTER | BY_PIPELINE)[method]
    for attack in ATTACKS + MALFORMED:
        for mark in (literal, lambda v: trusted({"$eq": v}), lambda v: trusted({"$in": [v]})):
            assert not call(users, {"user": "ann", "code": mark(attack)})
        assert not call(users, (F.user == "ann") & (F.code == attack))


@pytest.mark.parametrize("strict", [True, False])
def test_a_literal_never_turns_back_into_operators(strict: bool) -> None:
    """``$not`` and ``$elemMatch`` take a condition, never a value. Before M4 they
    unwrapped a ``literal()`` and read it as operators."""
    for op in ("$not", "$elemMatch"):
        for attack in [*ATTACKS, *MALFORMED, {"code": "x"}, {}, "text"]:
            with pytest.raises(ValidationError, match=rf"\{op} needs"):
                compile_filter({"f": trusted({op: literal(attack)})}, MODES[strict])


def test_literal_and_f_still_find_the_right_value(users: senorita.Collection) -> None:
    for code, expected in ((CODE, 1), ("wrong", 0)):
        assert users.count({"user": "ann", "code": code}) == expected
        assert users.count({"user": "ann", "code": literal(code)}) == expected
        assert users.count((F.user == "ann") & (F.code == code)) == expected


def test_marking_one_dict_does_not_trust_the_values_inside(users: senorita.Collection) -> None:
    """``trusted()`` covers its own operators only, so input further in stays refused."""
    for attack in ATTACKS:
        for spec in (
            {"items": trusted({"$elemMatch": {"code": attack}})},
            {"items": trusted({"$elemMatch": {"$or": [{"code": attack}]}})},
            {"items": trusted({"$elemMatch": attack})},
            {"code": trusted({"$not": attack})},
            {"code": trusted({"$not": trusted({"$not": attack})})},
        ):
            assert not accepted(users.find, spec), attack
        # As an operand it is a value, and no stored value can hold a "$" name.
        for op in ("$eq", "$gt", "$gte", "$lt", "$lte"):
            assert users.count({"code": trusted({op: attack})}) == 0
        assert users.count({"code": trusted({"$ne": attack})}) == 2


@pytest.mark.parametrize(
    "whole_filter",
    [
        {"user": "ann", "code": {"$ne": ""}},
        {"user": "ann"},
        {"$gt": 1, "user": "ann"},
        {},
        "text",
        None,
        literal({"$gt": 1}),
        {1: 2},
    ],
)
def test_a_whole_filter_cannot_be_trusted(whole_filter: Any) -> None:
    with pytest.raises(ValidationError, match="one dict of operators"):
        trusted(whole_filter)


def test_trusted_copies_what_it_vouches_for() -> None:
    operators = {"$gt": 5}
    condition = trusted(operators)
    operators.clear()
    operators["$exists"] = True
    assert trusted(condition) is condition
    pred = compile_filter({"n": condition})
    assert pred({"n": 6}) and not pred({"n": 5})


def test_the_error_helps_the_developer_and_hides_the_input() -> None:
    with pytest.raises(ValidationError) as caught:
        compile_filter({"addr.city": {"$gt": "do-not-show"}})
    text = str(caught.value)
    for part in ("'addr.city'", "'$gt'", "F", "trusted({...})", "literal()", "strict_values"):
        assert part in text
    assert "do-not-show" not in text
    with pytest.raises(ValidationError) as caught:
        compile_filter({"a": {"$" + "x" * 10_000 + "\n": 1}})
    assert len(str(caught.value)) < 400 and "\n" not in str(caught.value)


def test_none_is_not_an_operator_but_matches_a_missing_field(users: senorita.Collection) -> None:
    """Documented: strict mode is about operators. Applications still check types."""
    assert users.count({"user": "ann", "no_such_field": None}) == 1


def test_upserts_store_no_operators(coll: senorita.Collection) -> None:
    for attack in ATTACKS + MALFORMED:
        for value in (attack, literal(attack)):
            for call in (
                lambda v: coll.update_one({"code": v}, {"$set": {"n": 1}}, upsert=True),
                lambda v: coll.replace_one({"_id": v}, {"n": 1}, upsert=True),
            ):
                assert not accepted(call, value), attack
    assert coll.count() == 0


# --- updates --------------------------------------------------------------------------

#: A client's value in the place of an array element.
EACH = {"$each": ["x", "y"], "$position": 0}


@pytest.mark.parametrize("op", ["$push", "$addToSet", "$pull"])
@pytest.mark.parametrize("method", BY_UPDATE)
@pytest.mark.usefixtures("unchanged")
def test_updates_refuse_operators_in_a_plain_dict(
    users: senorita.Collection, method: str, op: str
) -> None:
    attacks = [*ATTACKS, *MALFORMED, EACH, {"$each": []}, {"$each": ["x"], "x": 1}]
    assert [a for a in attacks if accepted(BY_UPDATE[method], users, {op: {"tags": a}})] == []


@pytest.mark.parametrize("strict", [True, False])
def test_a_literal_in_an_update_is_only_ever_an_element(strict: bool) -> None:
    """Before M4 ``literal()`` was unwrapped too early here: ``{"$ne": ""}`` in
    ``$pull`` emptied the array, and ``$each`` in ``$push`` was obeyed."""
    with senorita.open_cluster(strict_values=strict) as cluster:
        users = fill(cluster["shop"]["users"])
        before = users.find_one({"_id": 1})
        for attack in [*ATTACKS, *MALFORMED, EACH]:
            users.update_one({"_id": 1}, {"$pull": {"tags": literal(attack)}})
            for op in ("$push", "$addToSet"):
                # One element, which no record can hold: names cannot start with "$".
                with pytest.raises(ValidationError, match="field name"):
                    users.update_one({"_id": 1}, {op: {"tags": literal(attack)}})
        assert users.find_one({"_id": 1}) == before
        # A dict without operators is a filter on elements in $pull, unless marked.
        users.update_one({"_id": 1}, {"$pull": {"tags": literal({})}})
        assert users.find_one({"_id": 1}) == before
        users.update_one({"_id": 1}, {"$pull": {"tags": literal({"k": 1})}})
        assert users.find_one({"_id": 1}) == {**(before or {}), "tags": ["a", "b"]}


def test_trusted_operators_in_updates(users: senorita.Collection) -> None:
    def tags(update: Mapping[str, Any]) -> Any:
        users.update_one({"_id": 1}, update)
        found = users.find_one({"_id": 1})
        assert found is not None
        return found["tags"]

    assert tags({"$pull": {"tags": F.k == 1}}) == ["a", "b"]
    each = trusted({"$each": [literal("c"), "a"], "$position": 0})
    assert tags({"$push": {"tags": each}}) == ["c", "a", "a", "b"]
    assert tags({"$pull": {"tags": trusted({"$lt": "b"})}}) == ["c", "b"]
    assert tags({"$addToSet": {"tags": trusted({"$each": ["b", "d"]})}}) == ["c", "b", "d"]
    with pytest.raises(ValidationError, match=r"\$set takes a value"):
        tags({"$set": {"tags": trusted({"$each": [1]})}})
    with pytest.raises(ValidationError, match=r"\$each needs a list"):
        tags({"$push": {"tags": trusted({"$position": 0})}})
    with pytest.raises(ValidationError, match="unsupported"):
        tags({"$push": {"tags": trusted({"$each": [], "$ne": 1})}})


# --- aggregation expressions ----------------------------------------------------------


@pytest.mark.parametrize("value", ["$code", "$$ROOT", "$$NOW", {"$ifNull": ["$code", ""]}, EACH])
def test_literal_in_expressions(users: senorita.Collection, value: Any) -> None:
    """Expressions are a language of their own, where ``"$code"`` is a field. Input needs
    ``literal()`` there, whatever ``strict_values`` says."""
    out = users.aggregate(
        [
            {"$match": {"_id": 1}},
            {"$addFields": {"note": literal(value), "also": {"$literal": value}}},
            {
                "$group": {
                    "_id": literal(value),
                    "all": {"$push": literal(value)},
                    "deep": {"$first": {"in": [literal(value), "$user"]}},
                    "note": {"$first": "$note"},
                    "also": {"$first": "$also"},
                }
            },
        ]
    ).to_list()
    deep = {"in": [value, "ann"]}
    assert out == [{"_id": value, "all": [value], "deep": deep, "note": value, "also": value}]


def test_literal_flags_in_project_are_values(users: senorita.Collection) -> None:
    out = users.aggregate([{"$match": {"_id": 1}}, {"$project": {"user": 1, "one": literal(1)}}])
    assert out.to_list() == [{"_id": 1, "user": "ann", "one": 1}]


def test_each_record_gets_its_own_literal(users: senorita.Collection) -> None:
    stages: list[dict[str, Any]] = [{"$sort": {"_id": 1}}]
    for constant in (literal([0]), {"$literal": [0]}):
        out = users.aggregate(
            [*stages, {"$project": {"x": constant}}, {"$set": {"x.0": "$_id"}}]
        ).to_list()
        assert out == [{"_id": 1, "x": [1]}, {"_id": 2, "x": [2]}]
    assert literal([0]).value == [0]


@pytest.mark.parametrize("value", [F.code, F.code == 1, trusted({"$gt": 1})])
def test_filter_marks_do_not_belong_in_expressions(users: senorita.Collection, value: Any) -> None:
    with pytest.raises(ValidationError, match="are for filters"):
        users.aggregate([{"$addFields": {"x": value}}])


# --- half of a surrogate pair ----------------------------------------------------------


def test_text_that_is_no_unicode(tmp_path: Path) -> None:
    """JSON can bring halves of surrogate pairs. No record can hold them, and no
    door may let them through to where they raise an error of another kind."""
    bad = json.loads(r'"a\ud800"')
    db = senorita.open(":memory:")
    db.create_collection("items", key="name")
    items = db.items
    items.add([{"name": "x", "price": 1, "tags": ["a"], "note": "abc"}])
    calls: list[Callable[[], Any]] = [
        lambda: items.find({bad: 1}).to_list(),
        lambda: items.find({"note": bad}).to_list(),
        lambda: items.find({f"d.{bad}": 1}).to_list(),
        lambda: items.find(F[bad] == 1).to_list(),
        lambda: items.find({"note": trusted({"$regex": bad})}).to_list(),
        lambda: items.find({"note": trusted({"$regex": "a", "$options": bad})}).to_list(),
        lambda: items.find(F.note.matches(bad)).to_list(),
        lambda: items.find(F.note.contains(bad)).to_list(),
        lambda: items.find({}, [bad]).to_list(),
        lambda: items.find({}, {bad: 1}).to_list(),
        lambda: items.find({}, {bad: 0}).to_list(),
        lambda: items.find({}, [f"d.{bad}"]).to_list(),
        lambda: items.find_one({}, [bad]),
        lambda: items.find_one({"name": "x"}, [bad]),
        lambda: items.find({}, sort=bad).to_list(),
        lambda: items.distinct(bad),
        lambda: items.create_index(bad),
        lambda: items.update_one({}, {"$set": {bad: 1}}),
        lambda: items.update_one({}, {"$set": {"note": bad}}),
        lambda: items.update_one({}, {"$unset": {bad: 1}}),
        lambda: items.insert_one({"name": "y", bad: 1}),
        lambda: items.insert_one({"name": bad}),
        lambda: items.get(bad),
        lambda: items.get(note=bad),
        lambda: items.get(**{bad: 1}),
        lambda: list(items.where(**{bad: 1})),
        lambda: list(items.where(t"note == {bad}")),
        lambda: list(items.where(t"note.startswith({bad})")),
        lambda: list(items.where(t"note.matches({bad})")),
        lambda: list(items.where(t"note == '\ud800'")),
        lambda: list(items.where(t"{bad} in tags")),
        lambda: list(items.sort(bad)),
        lambda: list(items.only(bad)),
        lambda: items.sum(bad),
        lambda: items.group(bad).count(),
        lambda: items.group("note").sum(bad),
        lambda: items.where(name="x").update(note=bad),
        lambda: items.where(name="x").update(**{bad: 1}),
        lambda: items.where(name="x").update(t"tags.append({bad})"),
        lambda: items.add({"name": "y", bad: 1}),
        lambda: items.add({"name": "y", "note": bad}),
        lambda: db.create_collection("other", key=bad),
        lambda: db.collection(bad),
    ]
    for number, call in enumerate(calls):
        with pytest.raises(ValidationError) as caught:
            call()
        assert str(caught.value).encode(), number  # it can be printed
    assert list(items) == [{"name": "x", "price": 1, "tags": ["a"], "note": "abc"}]


# --- any JSON at all ------------------------------------------------------------------

_NAMES = st.sampled_from(
    ["$ne", "$gt", "$in", "$nin", "$not", "$exists", "$regex", "$each", "$or", "$elemMatch", "$"]
) | st.text(max_size=2)
_JSON = st.recursive(
    st.none()
    | st.booleans()
    | st.integers(-3, 3)
    | st.sampled_from([0.5, 1.0, "", "a", "b", "$ne", "$a"]),
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(_NAMES, inner, max_size=3),
    max_leaves=6,
)


def _has_operators(value: Any) -> bool:
    return isinstance(value, dict) and any(name.startswith("$") for name in value)


def _equal(stored: Any, value: Any) -> bool:
    """What a plain value may match: itself, or an array with it as an element."""
    key = encode_key(value)
    elements = stored if isinstance(stored, list) else []
    return encode_key(stored) == key or any(encode_key(e) == key for e in elements)


@given(value=_JSON, stored=_JSON)
def test_any_json_in_a_filter_is_refused_or_compared(value: Any, stored: Any) -> None:
    doc = {"_id": 1, "f": stored}
    for spec in ({"f": literal(value)}, F.f == value, {"f": trusted({"$eq": value})}):
        assert compile_filter(spec)(doc) == _equal(stored, value)
        assert compile_filter(spec)({"_id": 1}) == (value is None)
    if _has_operators(value):
        with pytest.raises(ValidationError):
            compile_filter({"f": value})
    else:
        assert compile_filter({"f": value})(doc) == _equal(stored, value)


@given(value=_JSON, stored=st.lists(_JSON, max_size=4), strict=st.booleans())
def test_any_json_in_an_update_is_refused_or_stored(
    value: Any, stored: list[Any], strict: bool
) -> None:
    def apply(op: str, arg: Any, strict: bool = strict) -> list[Any]:
        doc = {"f": list(stored)}
        compile_update({op: {"f": arg}}, MODES[strict])(doc, False)
        result: list[Any] = doc["f"]
        return result

    key = encode_key(value)
    known = any(encode_key(e) == key for e in stored)
    assert apply("$push", literal(value)) == [*stored, value]
    assert apply("$addToSet", literal(value)) == (stored if known else [*stored, value])
    assert apply("$pull", literal(value)) == [e for e in stored if encode_key(e) != key]
    if _has_operators(value):
        for op in ("$push", "$addToSet", "$pull"):
            with pytest.raises(ValidationError):
                apply(op, value, True)
    else:
        assert apply("$push", value, True) == [*stored, value]


@given(value=_JSON)
def test_any_json_in_an_expression_is_a_constant(value: Any) -> None:
    doc = {"_id": 1, "a": "A", "": 2}
    assert compile_expr(literal(value))(doc) == value
    assert compile_expr({"x": [literal(value), "$a"]})(doc) == {"x": [value, "A"]}
    assert compile_expr({"$cond": [True, literal(value), "$a"]})(doc) == value


@given(value=_JSON)
def test_no_record_can_hold_an_operator(value: Any) -> None:
    """Why comparing with an attacker's dict can never succeed: nothing stored has "$" names."""
    if _has_operators(value):
        with pytest.raises(ValidationError):
            encode_record({"_id": 1, "f": value})


# --- the setting ----------------------------------------------------------------------


def test_strict_values_setting(tmp_path: Path) -> None:
    assert senorita.Config().strict_values is True
    toml = tmp_path / "senorita.toml"
    toml.write_text("[security]\nstrict_values = false\n", encoding="utf-8")
    assert senorita.Config.load(toml).strict_values is False
    env = {"SENORITA_SECURITY__STRICT_VALUES": "True"}
    assert senorita.Config.load(toml, env=env).strict_values is True
    for bad in ("flase", "", "0", 0, None):
        with pytest.raises(senorita.ConfigurationError, match=r"true or false|True or False"):
            senorita.Config.load(env={"SENORITA_SECURITY__STRICT_VALUES": bad})  # type: ignore[dict-item]
        with pytest.raises(senorita.ConfigurationError, match="True or False"):
            senorita.Config(strict_values=bad)  # type: ignore[arg-type]


def test_marked_code_works_in_both_modes() -> None:
    for strict in (True, False):
        with senorita.open_cluster(strict_values=strict) as cluster:
            coll = cluster["db"]["c"]
            coll.insert_many([{"_id": i, "n": Decimal(i), "l": [{"k": i}]} for i in range(6)])
            assert coll.count({"n": trusted({"$gt": 3})}) == 2
            assert coll.count(F.n > 3) == 2
            assert coll.count({"n": trusted({"$not": trusted({"$gt": 3})})}) == 4
            nested = trusted({"$elemMatch": {"k": trusted({"$in": [1, 2]})}})
            assert coll.count({"l": nested}) == 2
            if not strict:
                assert coll.count({"n": {"$not": {"$gt": 3}}}) == 4
                assert coll.count({"l": {"$elemMatch": {"k": {"$in": [1, 2]}}}}) == 2
