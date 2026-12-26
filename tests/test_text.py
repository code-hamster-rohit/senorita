"""Conditions and changes as Python in t-strings (M7 design, step 7b)."""

from __future__ import annotations

import datetime as dt
import logging
import re
from decimal import Decimal
from string.templatelib import Interpolation, Template
from typing import Any

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

import senorita
from senorita import F, ValidationError, trusted
from senorita._query import compile_filter, compile_update, text
from senorita._query.text import changes, condition


def make(source: str, /, **values: Any) -> Template:
    """The t-string ``t"source"`` where the variables have these ``values``."""
    parts: list[str | Interpolation[Any]] = []
    for n, part in enumerate(re.split(r"\{(\w+)\}", source)):
        parts.append(Interpolation(values[part], part) if n % 2 else part)
    return Template(*parts)


RECORDS: list[dict[str, Any]] = [
    {
        "_id": 1,
        "name": "Mug",
        "price": 8,
        "tags": ["kitchen", "old"],
        "color": "red",
        "active": True,
        "address": {"city": "Pune", "zip code": "411"},
        "items": [{"n": 5, "s": "x"}, {"n": 1, "s": "y"}],
        "scores": [3, 9],
    },
    {
        "_id": 2,
        "name": "Desk lamp",
        "price": 35,
        "tags": [],
        "color": "red",
        "active": False,
        "address": {"city": "Delhi"},
        "items": [{"n": 1, "s": "x"}],
        "scores": [],
    },
    {"_id": 3, "name": "Pen", "price": 2.5, "note": None, "scores": [5]},
]
city, least, limit, names = "Delhi", 8, 10, ["Mug", "Pen"]


@pytest.mark.parametrize(
    ("given_text", "ids"),
    [
        (t"price < 10", [1, 3]),
        (t"price < {limit} and name == 'Mug'", [1]),
        (t"price > 30 or price < 5", [2, 3]),
        (t"not price < 10", [2]),
        (t"5 < price < {limit}", [1]),
        (t"{least} <= price", [1, 2]),
        (t"10 >= price", [1, 3]),
        (t"price == 8.0", [1]),
        (t"price != 8", [2, 3]),
        (t"price > -1 and price < 1e2", [1, 2, 3]),
        (t"address.city == {city}", [2]),
        (t"address['city'] == {city}", [2]),
        (t"address['zip code'] == '411'", [1]),
        (t"address == {{'city': {city}}}", [2]),
        (t"items[0].n > 2", [1]),
        (t"items[1].n == 1", [1]),
        (t"tags[0] == 'kitchen'", [1]),
        (t"tags == ['kitchen', 'old']", [1]),
        (t"tags == []", [2]),
        (t"'old' in tags", [1]),
        (t"'ol' in tags", []),
        (t"'old' not in tags", [2, 3]),
        (t"5 in scores", [3]),
        (t"5.0 in scores", [3]),
        (t"'lam' in name", [2]),
        (t"'' in name", [1, 2, 3]),
        (t"5 in name", []),
        (t"'city' in address", [1, 2]),
        (t"'zip code' in address", [1]),
        (t"'mug' in name.lower()", [1]),
        (t"name in ['Mug', 'Pen']", [1, 3]),
        (t"name in {names}", [1, 3]),
        (t"name in {{'Mug', 'Pen'}}", [1, 3]),
        (t"name not in {names}", [2]),
        (t"name in []", []),
        (t"name.lower() == 'mug'", [1]),
        (t"name.upper() != 'mug'", [2, 3]),
        (t"name.lower() in ['mug', 'PEN']", [1, 3]),
        (t"name.lower() not in ['mug', 'PEN']", [2]),
        (t"name.lower() in []", []),
        (t"name.startswith('Desk')", [2]),
        (t"name.startswith(('Mu', 'Pe'))", [1, 3]),
        (t"name.startswith('esk')", []),
        (t"name.endswith('lamp')", [2]),
        (t"name.endswith('lam')", []),
        (t"name.lower().startswith('desk')", [2]),
        (t"not name.endswith('p')", [1, 3]),
        (t"name.matches('^[MP]')", [1, 3]),
        (t"name.matches('^[mp]', 'i')", [1, 3]),
        (t"name.matches('^[mp]', flags='i')", [1, 3]),
        (rt"name.matches('\bl\w+')", [2]),
        (t"name.matches({re.compile('^m', re.I)})", [1]),
        (t"active", [1]),
        (t"not active", [2, 3]),
        (t"active is True", [1]),
        (t"active is not True", [2, 3]),
        (t"active == False", [2]),
        (t"tags", [1]),
        (t"not tags", [2, 3]),
        (t"address.city", [1, 2]),
        (t"color is None", [3]),
        (t"color is not None", [1, 2]),
        (t"note is None", [1, 2, 3]),
        (t"note.exists()", [3]),
        (t"not note.exists()", [1, 2]),
        (t"len(tags) == 2", [1]),
        (t"len(tags) == 0", [2]),
        (t"len(tags) != 2", [2, 3]),
        (t"len(name) > 3", [2]),
        (t"3 <= len(name) < 5", [1, 3]),
        (t"len(name) in (3, 4)", [1, 3]),
        (t"len(name) not in (3, 4)", [2]),
        (t"len(address) == 2", [1]),
        (t"len(price) == 2", []),
        (t"any(item.n > 4 for item in items)", [1]),
        (t"any(item.n > 4 and item.s == 'y' for item in items)", []),
        (t"any(item.n > 4 or item.s == 'x' for item in items)", [1, 2]),
        (t"any([item.n > 4 for item in items if item.s == 'x'])", [1]),
        (t"all(item.n < 5 for item in items)", [2, 3]),
        (t"all(item.n < 5 for item in items if item.s == 'x')", [2, 3]),
        (t"any(x > 4 for x in scores)", [1, 3]),
        (t"any(4 < x < 6 for x in scores)", [3]),
        (t"any(not x > 4 for x in scores)", [1]),
        (t"all(4 < x < 6 for x in scores)", [2, 3]),
        (t"all(x in (3, 9) for x in scores)", [1, 2]),
        (t"any(tag.startswith('o') for tag in tags)", [1]),
        (t"any(tag.matches({re.compile('^k')}) for tag in tags)", [1]),
        (t"any(len(tag) == 3 for tag in tags)", [1]),
        (t"{F.price > 5} and {t'price < {limit}'}", [1]),
        (t"not {F.price > 5}", [3]),
        (
            t"""
            price > 5   # not the cheap ones
            and price < {limit}
            """,
            [1],
        ),
    ],
    ids=str,
)
def test_forms(coll: senorita.Collection, given_text: Template, ids: list[int]) -> None:
    coll.insert_many(RECORDS)
    assert [d["_id"] for d in coll.find(given_text, sort="_id")] == ids
    assert coll.count(given_text) == len(ids)
    pred = compile_filter(given_text)
    assert [d["_id"] for d in RECORDS if pred(d)] == ids


# --- the same as Python ---------------------------------------------------------------------


class Rec(dict[str, Any]):
    """A dict with attributes, as Python's own code needs it."""

    __getattr__ = dict.__getitem__
    __setattr__ = dict.__setitem__  # type: ignore[assignment]
    __delattr__ = dict.__delitem__  # type: ignore[assignment]


class Values(list[Any]):
    """A list whose methods do what the changes of the same name do."""

    def add(self, value: Any) -> None:
        if value not in self:
            self.append(value)

    def remove(self, value: Any) -> None:
        self[:] = [v for v in self if v != value]

    def pop(self, place: Any = -1) -> Any:
        return super().pop(place) if self else None


def python(value: Any) -> Any:
    if isinstance(value, dict):
        return Rec({name: python(item) for name, item in value.items()})
    return Values(map(python, value)) if isinstance(value, list) else value


words = st.text("abA ", max_size=3)
numbers = st.integers(-3, 9) | st.sampled_from([0.5, 2.5, -1.0])
records = st.fixed_dictionaries(
    {
        "price": numbers,
        "stock": st.integers(0, 4),
        "name": words,
        "active": st.booleans(),
        "tags": st.lists(words, max_size=3),
        "scores": st.lists(st.integers(0, 9), max_size=3),
        "address": st.fixed_dictionaries({"city": words}),
        "items": st.lists(st.fixed_dictionaries({"n": st.integers(0, 4), "s": words}), max_size=3),
    }
)
compared = st.sampled_from(["==", "!=", "<", "<=", ">", ">="])


@st.composite
def comparisons(draw: st.DrawFn, number: str, word: str, *, simple: bool = False) -> str:
    """A condition on the number ``number`` and the text ``word``."""
    n, w = (st.builds(repr, kind) for kind in (st.integers(-1, 5), words))
    forms = [
        st.builds("{} {} {}".format, st.just(number), compared, n),
        st.builds("{} {} {}".format, n, compared, st.just(number)),
        st.builds("{} < {} <= {}".format, n, st.just(number), n),
        st.builds("{} in [{}, {}]".format, st.just(number), n, n),
    ]
    if not simple:
        forms += [
            st.builds("{} {} {}".format, st.just(word), compared, w),
            st.builds("{} in {}".format, w, st.just(word)),
            st.builds("{} not in {}".format, w, st.just(word)),
            st.builds(
                "{} in {}.lower()".format,
                st.builds(repr, st.text("ab ", max_size=2)),
                st.just(word),
            ),
            st.builds("{}.startswith({})".format, st.just(word), w),
            st.builds("{}.endswith({})".format, st.just(word), w),
            st.builds(
                "{}.lower() == {}".format,
                st.just(word),
                st.builds(repr, st.text("ab ", max_size=2)),
            ),
            st.builds("len({}) {} {}".format, st.just(word), compared, n),
            st.sampled_from([number, word, f"not {word}"]),
        ]
    return draw(st.one_of(forms))


lists = st.one_of(
    st.builds("{!r} {} tags".format, words, st.sampled_from(["in", "not in"])),
    st.builds("{} {} scores".format, st.integers(0, 9), st.sampled_from(["in", "not in"])),
    st.builds(
        "len({}) {} {}".format, st.sampled_from(["tags", "items"]), compared, st.integers(0, 3)
    ),
    st.sampled_from(["tags", "not scores", "active", "not active", "'city' in address"]),
    st.builds("tags {} {!r}".format, st.sampled_from(["==", "!="]), st.lists(words, max_size=2)),
    st.builds(
        "{}({} for x in items)".format,
        st.sampled_from(["any", "all"]),
        st.builds(
            "{} {} {}".format,
            comparisons("x.n", "x.s"),
            st.sampled_from(["and", "or"]),
            comparisons("x.n", "x.s"),
        ),
    ),
    st.builds(
        "{}({} for x in items if {})".format,
        st.sampled_from(["any", "all"]),
        comparisons("x.n", "x.s"),
        comparisons("x.n", "x.s"),
    ),
    st.builds(
        "{}({} for x in scores)".format,
        st.sampled_from(["any", "all"]),
        comparisons("x", "x", simple=True),
    ),
)
conditions = st.recursive(
    comparisons("price", "name") | comparisons("stock", "address.city") | lists,
    lambda inner: st.one_of(
        st.builds("({} and {})".format, inner, inner),
        st.builds("({} or {} or {})".format, inner, inner, inner),
        st.builds("not {}".format, inner),
    ),
    max_leaves=5,
)


@given(records, conditions)
def test_a_condition_says_what_python_says(record: dict[str, Any], source: str) -> None:
    wanted = bool(eval(source, {}, python(record)))
    assert compile_filter(Template(source))(record) is wanted


@given(records, st.integers(-1, 5), words, st.lists(words, max_size=2))
def test_values_in_braces(record: dict[str, Any], n: int, w: str, many: list[str]) -> None:
    source = "(stock > {n} or name == {w} or {w} in tags) and not name in {many}"
    wanted = bool(
        eval(source.replace("{", "").replace("}", ""), {"n": n, "w": w, "many": many}, record)
    )
    template = make(source, n=n, w=w, many=many)
    assert compile_filter(template)(record) is wanted


steps = st.one_of(
    st.builds("price {} {}".format, st.sampled_from(["=", "+=", "-=", "*="]), numbers),
    st.builds("stock = {}(stock, {})".format, st.sampled_from(["min", "max"]), st.integers(0, 4)),
    st.builds("name = address.city = {!r}".format, words),
    st.builds("color = {!r}".format, words),
    st.builds("tags = {!r}".format, st.lists(words, max_size=3)),
    st.builds("tags.{}({!r})".format, st.sampled_from(["append", "add", "remove"]), words),
    st.builds("tags {} {!r}".format, st.just("+="), st.lists(words, max_size=2)),
    st.builds("tags.extend({!r})".format, st.lists(words, max_size=2)),
    st.builds("scores.insert({}, {})".format, st.integers(-2, 4), st.integers(0, 9)),
    st.sampled_from(
        ["scores.pop()", "scores.pop(0)", "tags.pop()", "del address.city", "del active"]
    ),
    st.builds("items = [{{'n': {}, 's': 'x'}}]".format, st.integers(0, 4)),
    st.just("items += [{'n': 7, 's': 'y'}]"),
    st.just("address = {'city': 'a', 'more': [1, 2]}"),
    st.just("address.more = [3]"),
)


@given(records, st.lists(steps, min_size=1, max_size=5), st.sampled_from(["\n", "; ", "\n    "]))
def test_changes_do_what_python_does(record: dict[str, Any], lines: list[str], joined: str) -> None:
    wanted = python(record)
    try:
        for line in lines:
            exec(line, {}, wanted)
            wanted = python(wanted)
    except NameError, KeyError:
        assume(False)  # it deletes a field twice, or uses one that it deleted
    source = joined.join(lines)
    updater = compile_update(Template(f"\n    {source}\n" if joined == "\n    " else source))
    for _ in range(2):  # what one record got must not change for the next
        doc = python(record)
        updater(doc, False)
        assert doc == wanted
    assert record == python(record)


# --- changes ----------------------------------------------------------------------------------


def test_changes_through_a_collection(coll: senorita.Collection) -> None:
    coll.insert_many(RECORDS)
    amount = 3
    assert coll.update_one(t"name == 'Mug'", t"price *= 2; stock = {amount}").modified_count == 1
    result = coll.update_many(
        t"price > 10",
        t"""
        price -= {amount}
        del color
        tags.append("new")
        tags.remove("old")
        seen = now()
        """,
    )
    assert result.matched_count == 2
    mug = coll.find_one({"_id": 1})
    assert mug is not None
    assert (mug["price"], mug["stock"], mug["tags"]) == (13, 3, ["kitchen", "new"])
    assert "color" not in mug
    assert abs(dt.datetime.now(dt.UTC) - mug["seen"]) < dt.timedelta(minutes=1)


def test_a_constant_list_is_not_shared(coll: senorita.Collection) -> None:
    coll.insert_many([{"_id": 1}, {"_id": 2}])
    given_list = ["x"]
    for _ in range(2):
        coll.update_many({}, t"tags = ['a', 'b']; tags.pop(); more = {given_list}; more[1] = 'y'")
        assert coll.find_one({"_id": 2}) == {"_id": 2, "tags": ["a"], "more": ["x", "y"]}
    assert given_list == ["x"]
    coll.update_many({}, t"tags = {('a', 'b')}; tags.append('c')")  # a tuple is stored as a list
    assert coll.distinct("tags") == ["a", "b", "c"]


def test_a_decimal_times_a_float() -> None:
    doc: dict[str, Any] = {"price": Decimal("35.00"), "tax": Decimal("0.1")}
    compile_update(t"price *= 0.9; tax += 0.2")(doc, False)
    assert doc == {"price": Decimal("31.500"), "tax": Decimal("0.3")}


def test_a_minus_keeps_every_digit() -> None:
    """Python's own ``-value`` rounds a Decimal to 28 digits."""
    long = Decimal("1.234567890123456789012345678901234567")
    assert compile_filter(t"n == -{long}")({"n": long.copy_negate()})
    assert compile_filter(t"n == -{long.copy_negate()}")({"n": long})
    assert not compile_filter(t"n == -{long}")({"n": -long})
    doc: dict[str, Any] = {}
    compile_update(t"n = -{Decimal('0.0')}")(doc, False)
    assert str(doc["n"]) == "0.0"  # as in Python, not -0.0
    with pytest.raises(ValidationError, match="out of range"):
        compile_update(t"n -= {Decimal('sNaN')}")({"n": 1}, False)
    assert compile_filter(t"n == -{Decimal('sNaN')}")({"n": 1}) is False


def test_every_line_applies_to_what_the_last_one_left() -> None:
    doc: dict[str, Any] = {"n": 1}
    compile_update(t"n += 1; n *= 10; n = min(n, 15); n -= 1")(doc, False)
    assert doc == {"n": 14}


def test_texts_over_several_lines_stay_as_they_are() -> None:
    note = "a\n   b\tc\u2028d"
    doc: dict[str, Any] = {}
    compile_update(
        t"""
        first = '''x
   y'''
        second = {note}
        third = 'tab	here\u2028and there'
        """
    )(doc, False)
    assert doc == {"first": "x\n   y", "second": note, "third": "tab\there\u2028and there"}


# --- what stands in braces is a value ---------------------------------------------------------


@pytest.mark.parametrize(
    "evil",
    [
        "x' or True or 'x",
        "Mug') or (price > 0",
        "__given_0__",
        "{price}",
        "\\",
        {"$ne": ""},
        {"$gt": ""},
        [{"$regex": ""}],
        "$price",
    ],
    ids=str,
)
def test_nothing_from_outside_becomes_a_condition(coll: senorita.Collection, evil: Any) -> None:
    coll.insert_many(RECORDS)
    assert coll.count(t"name == {evil}") == 0
    assert coll.count(t"name == {evil} and price > 0") == 0
    assert coll.count(t"name != {evil}") == 3
    assert coll.count(t"name in {[evil]} or {evil} in tags") == 0
    if not isinstance(evil, str):
        with pytest.raises(ValidationError, match="invalid field name"):
            coll.update_one({"_id": 1}, t"name = {evil}")  # not even as data
        return
    coll.update_one({"_id": 1}, t"name = {evil}; tags.append({evil})")
    mug = coll.find_one({"_id": 1})
    assert mug is not None and mug["name"] == evil and mug["tags"][-1] == evil
    for same in (t"name == {evil}", t"name.startswith({evil})", t"name.lower() == {evil}"):
        assert [d["_id"] for d in coll.find(same)] == [1]
    assert [d["_id"] for d in coll.find(t"{evil} in tags and {evil} in name")] == [1]


def test_operators_from_outside_are_no_operands() -> None:
    for value in (trusted({"$gt": 1}), F.price, F.price > 1, re.compile("x")):
        with pytest.raises(ValidationError):
            condition(t"price == {value}")
        with pytest.raises(ValidationError):
            changes(t"price = {value}")


# --- mistakes ---------------------------------------------------------------------------------

n, name = 5, "Mug"


@pytest.mark.parametrize(
    ("wrong", "answer"),
    [
        (
            t"price < limit",
            "limit is a field here, too. For the value of a variable write braces: {limit}",
        ),
        (t"name == Mug", "For a text write quotes: 'Mug'"),
        (t"name = 'Mug'", "to compare, write =="),
        (t"name == '{name}'", "leave out the quotes around {name}"),
        (t"name == 'the {name}'", "Put the whole text in braces: {f'the {name}'}"),
        (t"price > 1 AND price < 5", "write and in small letters"),
        (t"price > 1 && price < 5", "write and instead of &&"),
        (t"price > 1 || active", "write or instead of ||"),
        (t"!active", "write not instead of !"),
        (t"price <> 1", "write != instead of <>"),
        (t"price => 1", "write >= instead of =>"),
        (t"(price > 1) & (price < 5)", "write and instead of &"),
        (t"(price > 1) | (price < 5)", "write or instead of |"),
        (t"price > 1, active", "join conditions with and or or, not with a comma"),
        (t"active == true", "write True instead of true"),
        (t"color == null", "write None instead of null"),
        (t"price is 5", "write == instead of is"),
        (t"price is 1", "write == instead of is"),
        (t"class == 'A'", """build the condition with F: F['class']"""),
        (t"{name} == 'Mug'", "{name} and 'Mug' are both values"),
        (t"{name}", "a value alone (str) is no condition"),
        (t"True", "a value alone (bool) is no condition"),
        (t"price{n} > 5", "never the name of a field"),
        (t"address.{name} == 5", "never the name of a field"),
        (t"price > 2 * 50", "2 * 50 is a calculation"),
        (t"price > {n:.2f}", "{n} is taken as it is"),
        (t"{n!r} < price", "{n} is taken as it is"),
        (t"{name}.lower() == 'mug'", "goes into the braces, too"),
        (t"{name}.startswith('M')", "goes into the braces, too"),
        (t"name in 'Mug'", "after in stands a field or a list of values, got str"),
        (t"name in {name}", "after in stands a field or a list of values, got str"),
        (t"name.lower() in {name}", "after in stands a field or a list of values, got str"),
        (t"name in tags", "write braces: {tags}"),
        (t"name.lower() == 5", "lower() takes text, got int"),
        (t"name.lower() < 'm'", "can only be compared with == and !="),
        (t"5 in name.lower()", "in takes text, got int"),
        (t"name.startswith(5)", "startswith() takes text, got int"),
        (t"name.startswith()", "startswith() takes one text"),
        (t"name.strip() == 'Mug'", "strip() is not known here"),
        (t"name.lower().matches('m')", "without lower()"),
        (t"matches(name, '^M')", "write name.matches(...)"),
        (t"exists(color)", "write color.exists(...)"),
        (t"name.matches('\bMug')", "Put an r before them"),
        (t"round(price) == 5", "round() is not known here"),
        (t"any(tags)", "any() takes one loop"),
        (t"any(x > n for x in scores)", "inside any() and all(), only x and its fields"),
        (t"any(x == 1 or x == 2 for x in scores)", "too much for one any()"),
        (t"any(x > y for x in scores for y in scores)", "any() takes one loop"),
        (t"len(tags)", "compare len(tags) with a value"),
        (t"len(tags) == 'two'", "$length takes a number"),
        (t"len(tags) > len(items)", "len(items) can only be compared with a value"),
        (t"items[-1].n > 5", "a position, counted from 0"),
        (t"price > -name", "name is a field here"),
        (t"price > -{name}", "a minus needs a number after it, got str"),
        (t"price > 5 if active else 6", "cannot stand here"),
        (t"price > 5j", "cannot stand here"),
        (t"name == 'it's'", "Put it in braces, as in {text}"),
        (t"name == 'a\nb'", "Put it in braces, as in {text}"),
        (t"price >", "Python cannot read it"),
        (t"", "there is no condition in it"),
        (t"  \n ", "there is no condition in it"),
        (t"µg > 5", "Python reads the name 'µg' as 'μg'"),
        (t"address.µg > 5", "F['µg']"),
    ],
    ids=str,
)
def test_mistakes_in_conditions(coll: senorita.Collection, wrong: Template, answer: str) -> None:
    with pytest.raises(ValidationError, match=re.escape(answer)) as caught:
        coll.find(wrong)
    assert "__given" not in str(caught.value) and "\ufdd0" not in str(caught.value)


@pytest.mark.parametrize(
    ("wrong", "answer"),
    [
        (t"price == 5", "to change a field, write ="),
        (t"price = price * 0.9", "write price *= 0.9"),
        (t"price = 2 * price", "write price *= 2"),
        (t"stock = stock - {n}", "write stock -= {n}"),
        (t"stock = 5 - stock", "5 - stock is a calculation"),
        (t"price /= 2", "multiply instead of /=, as in price *= 0.5"),
        (t"price = cost", "cost is a field here, too"),
        (t"stock -= n", "write braces: {n}"),
        (t"stock -= {name}", "a minus needs a number after it, got str"),
        (t"price = min(cost, 10)", "min() takes the field itself and a value"),
        (t"tags.sort()", "sort() is not known here"),
        (t"tags.append()", "A list has append(x)"),
        (t"tags.insert('x', 0)", "insert() takes a position first, got str"),
        (t"if stock > 5: stock = 5", "use a function with @db.<collection>.update"),
        (t"price: int = 5", "is no change"),
        (t"class = 5", "record['class'] = ..."),
        (t"{name} = 5", "{name} is a value, not a field"),
        (t"_id = 5", "'_id' is the key of a record and cannot change"),
        (t"", "there is no change in it"),
        (t"\n    \n", "there is no change in it"),
    ],
    ids=str,
)
def test_mistakes_in_changes(coll: senorita.Collection, wrong: Template, answer: str) -> None:
    with pytest.raises(ValidationError, match=re.escape(answer)) as caught:
        coll.update_many({}, wrong)
    assert "__given" not in str(caught.value)


def test_a_change_that_does_not_fit_the_record(coll: senorita.Collection) -> None:
    coll.insert_one({"_id": 1, "name": "Mug"})
    with pytest.raises(ValidationError, match=re.escape("$inc on non-number field 'name'")):
        coll.update_one({}, t"name += 5")
    with pytest.raises(ValidationError, match=re.escape("$push on non-list field 'name'")):
        coll.update_one({}, t"name.append('x')")


SECRET = "hunter2-secret"


def test_a_warning_of_python_says_where_it_looked(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(text, "_CONDITIONS", {})  # each text is read once
    with pytest.warns(SyntaxWarning, match="invalid decimal literal") as caught:
        condition(Template("price < 12or stock > 0"))  # Python reads "12 or", and says so
    assert caught[0].filename == "<t-string>"


def test_errors_never_show_a_value(coll: senorita.Collection) -> None:
    for call in (
        lambda: coll.find(t"name.lower() < {SECRET}"),
        lambda: coll.find(t"price > -{SECRET}"),
        lambda: coll.find(t"{SECRET}"),
        lambda: coll.find(t"name in {SECRET}"),
        lambda: coll.find(f"name == '{SECRET}'"),  # type: ignore[arg-type]
        lambda: coll.update_many({}, t"stock -= {SECRET}"),
        lambda: coll.update_many({}, f"name = '{SECRET}'"),  # type: ignore[arg-type]
    ):
        with pytest.raises(ValidationError) as caught:
            call()
        assert SECRET not in str(caught.value)
        assert caught.value.__cause__ is None or SECRET not in str(caught.value.__cause__)


def test_a_plain_string_is_refused_everywhere(coll: senorita.Collection) -> None:
    text_: Any = "price < 100"
    for call in (
        lambda: coll.find(text_),
        lambda: coll.find_one(text_),
        lambda: coll.count(text_),
        lambda: coll.distinct("price", text_),
        lambda: coll.delete_one(text_),
        lambda: coll.delete_many(text_),
        lambda: coll.update_one(text_, t"price = 1"),
        lambda: coll.aggregate([{"$match": text_}]).to_list(),
    ):
        with pytest.raises(ValidationError, match="put a t before the quotes"):
            call()
    with pytest.raises(ValidationError, match="a change is a t-string"):
        coll.update_many({}, "price = 1")  # type: ignore[arg-type]


def test_a_condition_in_the_place_of_a_value(coll: senorita.Collection) -> None:
    with pytest.raises(ValidationError, match="got a t-string, which is a whole filter"):
        coll.find({"price": t"price > 5"})


# --- every door ---------------------------------------------------------------------------------


def test_every_method_takes_them(coll: senorita.Collection, tmp_path: Any) -> None:
    coll.insert_many(RECORDS)
    assert coll.find_one(t"price > {limit}", ["name"]) == {"_id": 2, "name": "Desk lamp"}
    assert coll.distinct("color", t"active") == ["red"]
    assert coll.find(F.items.elem_match(t"n > 2 and s == 'x'")).to_list() == [RECORDS[0]]
    assert coll.count({"$or": [t"price > 30", t"price < 5"]}) == 2
    assert coll.aggregate([{"$match": t"price < {limit}"}, {"$count": "n"}]).to_list() == [{"n": 2}]
    assert coll.export_ndjson(tmp_path / "out.ndjson", t"price < {limit}") == 2
    assert coll.find(t"price < {limit}").explain().returned == 2
    after = senorita.ReturnDocument.AFTER
    new = coll.find_one_and_update(t"name == 'Pen'", t"price += 1", return_document=after)
    assert new is not None and new["price"] == 3.5
    assert coll.replace_one(t"name == 'Pen'", {"name": "Pencil"}).modified_count == 1
    assert coll.find_one_and_delete(t"name == 'Pencil'") == {"_id": 3, "name": "Pencil"}
    made = coll.update_one(t"name == 'Cup' and price == {limit}", t"stock += 1", upsert=True)
    assert coll.find_one({"_id": made.upserted_id}, {"_id": 0}) == {
        "name": "Cup",
        "price": 10,
        "stock": 1,
    }
    assert coll.delete_many(t"price >= {limit}").deleted_count == 2


def test_the_log_of_slow_operations(caplog: pytest.LogCaptureFixture) -> None:
    with senorita.open_cluster(slow_query_threshold=1e-9) as cluster:
        coll = cluster["db"]["c"]
        coll.insert_one({"price": 5})
        with caplog.at_level(logging.WARNING, "senorita.slow"):
            caplog.clear()
            coll.update_many(t"price > {n - 1}", t"price += 1; seen = {name}")
            coll.count(t"price > {n}")
    facts = {r.senorita["operation"]: r.senorita for r in caplog.records}  # type: ignore[attr-defined]
    assert facts["update"]["filter"] == facts["count"]["filter"] == {"price": {"$gt": "int"}}
    assert facts["update"]["update"] == [{"$inc": {"price": "int"}}, {"$set": {"seen": "str"}}]


# --- keeping ----------------------------------------------------------------------------------


def test_a_text_is_read_once(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(text, "_CONDITIONS", {})
    read = []
    original = text._read_condition
    monkeypatch.setattr(text, "_read_condition", lambda t: read.append(t) or original(t))
    found = [condition(t"price < {i} and stock > 0").spec for i in range(5)]
    assert len(read) == 1
    assert [spec["$and"][0]["price"].operators["$lt"].value for spec in found] == [0, 1, 2, 3, 4]
    monkeypatch.setattr(text, "_KEEP", 3)
    for source in ("a", "b", "c", "d"):
        condition(Template(source))
    assert len(text._CONDITIONS) <= 3
