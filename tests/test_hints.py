"""Missing indexes that ``doctor()`` and the log point out (M7 design, step 7b)."""

from __future__ import annotations

import logging
import re
import threading
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import DESC, F, ResourceLimitExceeded, ValidationError
from senorita._client import _hints

from ._clusters import wait_for
from .conftest import DISK_CONFIG

COUNT = 1500


def products() -> list[dict[str, Any]]:
    return [
        {
            "name": f"p{n:04}",
            "price": n % 500,
            "size": {"width": n % 300},
            "color": n % 40,
            "tags": [f"t{n % 90}", "x"],
        }
        for n in range(COUNT)
    ]


@pytest.fixture(params=["memory", "btree"])
def db(request: pytest.FixtureRequest, tmp_path: Path) -> Any:
    folder: Any = ":memory:" if request.param == "memory" else tmp_path / "data"
    with senorita.open(folder, config=DISK_CONFIG) as db:
        db.create_collection("products", key="name").add(products())
        yield db


def advice(db: senorita.Database) -> list[str]:
    return [f.message for f in db.cluster.doctor() if f.topic == "indexes"]


def often(query: Callable[[], Any], times: int = 10) -> None:
    for _ in range(times):
        query()


Query = Callable[[senorita.Collection], Any]
#: What is asked, and the index that would help.
WANTED: list[tuple[Query, list[tuple[str, int]]]] = [
    (lambda c: list(c.where(t"price == {7}")), [("price", 1)]),
    (lambda c: c.find({"price": 7}).to_list(), [("price", 1)]),
    (lambda c: c.find(F.price == 7).to_list(), [("price", 1)]),
    (lambda c: c.where(t"price < 5").count(), [("price", 1)]),
    (lambda c: c.where(t"price < 5").sum("color"), [("price", 1)]),
    (lambda c: c.where(t"price < 5").group("color").count(), [("price", 1)]),
    (lambda c: c.where(t"price > 5000").update(color=1), [("price", 1)]),
    (lambda c: c.where(t"price > 5000").delete(), [("price", 1)]),
    (lambda c: c.where(t"size.width == 3").first() and c.count({"size.width": 3}), []),
    (lambda c: c.where(t"size.width == 3").count(), [("size.width", 1)]),
    (lambda c: list(c.where(t"'t4' in tags")), [("tags", 1)]),
    (lambda c: list(c.sort("-price").limit(5)), [("price", 1)]),
    (lambda c: list(c.sort("-price", "color").limit(5)), [("price", 1), ("color", -1)]),
    (lambda c: list(c.where(color=3).sort("price").limit(5)), [("color", 1), ("price", 1)]),
    # The records with one value are in the order of their key in any index.
    (lambda c: list(c.where(price=7).sort("name")), [("price", 1)]),
    (lambda c: list(c.where(price=7).sort("-name")), [("price", 1)]),
    (lambda c: list(c.sort("price", "name").limit(5)), [("price", 1)]),
    (lambda c: list(c.sort("-price", "name").limit(5)), [("price", 1), ("name", -1)]),
    (lambda c: list(c.where(t"color == 3 and price < 9")), [("color", 1), ("price", 1)]),
    (lambda c: list(c.where(t"price < 9 and color == 3")), [("color", 1), ("price", 1)]),
    # The condition finds little already, so the order is not worth an index.
    (lambda c: list(c.where(t"price < 5").sort("color")), [("price", 1)]),
    (
        lambda c: c.aggregate([{"$match": {"price": 7}}, {"$count": "n"}]).to_list(),
        [("price", 1)],
    ),
]
#: No index helps these, or they have one.
FINE: list[Query] = [
    lambda c: c.sum("price"),
    lambda c: c.count({}),
    lambda c: list(c.all()),
    lambda c: c.where(t"price < 400").count(),  # most of them
    lambda c: c.where(t"color != 3").count(),
    lambda c: c.find({"$or": [{"price": 3}, {"color": 5}]}).to_list(),
    lambda c: c.where(t"name >= 'p02' and name < 'p021'").count(),
    lambda c: list(c.sort("-name").limit(3)),
    lambda c: c.get("p0007"),
    lambda c: list(c.find().skip(1400).limit(3)),
]


@pytest.mark.parametrize(("query", "fields"), WANTED)
def test_what_is_missing(
    db: senorita.Database, query: Query, fields: list[tuple[str, int]]
) -> None:
    often(lambda: query(db.products))
    found = advice(db)
    if not fields:  # two queries that each stop early
        return
    (one,) = found
    paths = [path for path, _ in fields]
    assert " by " + " and ".join(map(repr, paths)) + " read 1,500 records each" in one
    # Doing what it says helps, and ends it.
    words = [path if way > 0 else f"-{path}" for path, way in fields]
    line = re.search(r"write (index = .*) under \[collections\.products\] in", one)
    assert line is not None
    assert tomllib.loads(line[1])["index"] == [words[0] if len(words) == 1 else words]
    db.products.create_index(fields)
    assert advice(db) == []
    before = db.cluster._metrics.hints._missing.copy()
    often(lambda: query(db.products))
    assert db.cluster._metrics.hints._missing == before


@pytest.mark.parametrize("query", FINE)
def test_what_is_not(db: senorita.Database, query: Query) -> None:
    often(lambda: query(db.products), 20)
    assert advice(db) == []


def test_when_it_is_worth_a_word(db: senorita.Database) -> None:
    query = lambda: db.products.where(t"price == 7").count()  # noqa: E731
    often(query, 9)
    assert advice(db) == []  # an exception, perhaps
    query()
    (one,) = advice(db)
    assert one.startswith("10 queries of products by 'price' read 1,500 records each to find 3. ")
    # A small collection needs none.
    db.small.add([{"n": n} for n in range(999)])
    often(lambda: db.small.where(n=5).count())
    assert len(advice(db)) == 1
    # A collection that is gone needs none, either.
    db.products.drop()
    assert advice(db) == []


def test_it_is_logged_once(db: senorita.Database, caplog: pytest.LogCaptureFixture) -> None:
    def told() -> list[Any]:
        facts = [getattr(record, "senorita", {}) for record in caplog.records]
        return [each for each in facts if each["event"] == "missing index"]

    with caplog.at_level(logging.WARNING, "senorita"):
        often(lambda: db.products.where(t"price == 7").count(), 30)
        wait_for(told)
        often(lambda: db.products.where(t"price == 8").count(), 30)
        often(lambda: db.products.where(t"color == 77").count())
        wait_for(lambda: len(told()) == 2)
        db.cluster._metrics.hints.tell(db.cluster)
    assert [each["fields"] for each in told()] == [["price"], ["color"]]
    assert {each["collection"] for each in told()} == {"main.products"}
    assert "7" not in caplog.text.replace("77", "").split("each to")[0].split("queries")[-1]


def test_a_query_that_was_stopped(db: senorita.Database) -> None:
    """Those that never end need an index most of all."""
    hints = db.cluster._metrics.hints
    for _ in range(10):
        with pytest.raises(ResourceLimitExceeded):
            db.products.find(F.color == 77, timeout=1e-9).to_list()
    assert not hints._missing  # it had not read much yet
    with pytest.raises(ValidationError):
        db.products.count({"price": {"$gt": 5}})  # refused: it has read nothing
    assert not hints._missing


def test_where_to_write_it(tmp_path: Path) -> None:
    """The advice is ready to be copied, whichever way the database was opened."""
    folder = tmp_path / "data"
    folder.mkdir()
    file = folder / "senorita.toml"

    def ask() -> str:
        with senorita.open(folder, encryption="none") as db:
            for name in ("products", "shop.items"):
                if not db[name].count():
                    db[name].add(products())
            often(lambda: db["shop.items"].where(color=77).count())
            often(lambda: db.products.where(t"color == 77 and size.width == 3").count())
            return "\n".join(advice(db))

    ask()
    file.write_text(
        '[collections.products]\nindex = ["price"]\n[collections."shop.items"]\n', encoding="utf-8"
    )
    text = ask()
    assert f'write index = ["color"] under [collections."shop.items"] in {file}' in text
    add = f'add ["color", "size.width"] to the list index under [collections.products] in {file}'
    assert add in text
    file.write_text(
        '[collections.products]\nindex = ["price", ["color", "size.width"]]\n'
        '[collections."shop.items"]\nindex = ["color"]\n',
        encoding="utf-8",
    )
    assert ask() == ""

    with senorita.open_cluster(tmp_path / "cluster", create=True, encryption="none") as cluster:
        items = cluster["shop"]["items"]
        items.insert_many(products())
        often(lambda: items.count({"price": 3}))
        often(
            lambda: items.find({"color": 3}, sort=[("price", DESC), ("name", 1)], limit=1).to_list()
        )
        found = [f.message for f in cluster.doctor() if f.topic == "indexes"]
        for message in found:
            code = re.search(r"An index makes them fast: (.*)$", message)
            assert code is not None
            eval(code[1], {"cluster": cluster})
        assert [list(map(tuple, index["key"])) for index in items.list_indexes()[1:]] == [
            [("price", 1)],
            [("color", 1), ("price", 1), ("name", -1)],
        ]
        assert not [f for f in cluster.doctor() if f.topic == "indexes"]


def test_names_from_outside(db: senorita.Database) -> None:
    names = ['the "size"', "back\\slash", "größe", "मूल्य", "a b", "x" * 80]
    for name in names:
        often(lambda name=name: db.products.count({name: 5}))  # type: ignore[misc]
    found = "\n".join(advice(db))
    lines = re.findall(r"write (index = .*) under", found)
    assert sorted(tomllib.loads(line)["index"][0] for line in lines) == sorted(names)
    for name in ("x" * 81, "new\nline", "\u202eright to left", "\x1b[31m"):
        often(lambda name=name: db.products.count({name: 5}))  # type: ignore[misc]
    assert len(advice(db)) == len(names)


def test_they_are_limited_and_counted_right(db: senorita.Database) -> None:
    hints = db.cluster._metrics.hints

    def work() -> None:
        often(lambda: db.products.where(t"price == 7").count(), 40)

    threads = [threading.Thread(target=work) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    (missing,) = hints._missing.values()
    assert (missing.queries, missing.examined, missing.returned) == (240, 240 * COUNT, 240 * 3)
    for n in range(_hints._ENTRIES + 10):
        db.products.count({f"field{n}": 5})
    assert 0 < len(hints._missing) <= _hints._ENTRIES
