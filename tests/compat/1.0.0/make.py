"""Make the compatibility fixtures of Senorita 1.0.0 (M7 design, step 3).

Run it once, with the build of 1.0.0, from the root of the repository::

    python tests/compat/1.0.0/make.py

and never again for 1.0.0. These files are what 1.0.0 wrote, and every later
release must read them as they are (``docs/format.md``, section 10). A later
release makes a set of its own, with a program of its own.

Each cluster is made in a temporary folder outside the repository, by a
process of its own that ends without closing the cluster, so that its last
commits are only in the log and recovery must replay them. Then this copies,
next to itself:

``plain/``, ``encrypted/``
    The clusters. The second opens with ``Encryption("env",
    variable=KEY_VARIABLE)``, the variable holding :func:`key`, which is
    derived from a fixed text so that no key is stored here.
``backups/<fixture>-full/``, ``backups/<fixture>-incremental/``
    A full backup of each, and an incremental one that builds on it.
``archive/<fixture>/``
    The log archive (``wal_archive``) of each, up to the moment it was closed.
``export/<fixture>-items.ndjson``
    ``shop.items`` as NDJSON, in its last state.
``expected.ndjson``
    What each state holds, one JSON object a line, with ``fixture`` and
    ``state``: ``full`` and ``incremental`` (the two backups), ``closed`` (the
    archive's end) and ``final`` (the cluster after recovery). A line has a
    ``collection`` and a ``record``; or the ``databases`` and their
    collections; or a database's ``migrations``; or a ``collection``, a
    ``filter``, a ``sort`` and a ``hint``, with the ``ids`` that they find: the
    keys of the records, which are their first fields.
    Values are in extended JSON (``senorita.ejson``).
"""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

import senorita
from senorita import Migration, ejson

HERE = Path(__file__).resolve().parent
FIXTURES = ("plain", "encrypted")
KEY_VARIABLE = "SENORITA_COMPAT_KEY"
UTC = dt.UTC
#: Small pages and segments keep the files small.
SETTINGS = """\
[storage]
page_size = "4KiB"

[durability]
wal_segment_size = "64KiB"
checkpoint_interval = "1d"

[limits]
query_timeout = "60s"
"""
#: Each value of `_id` that `shop.keys` holds: every type that `_id` takes, and
#: values at the ends of their ranges. They are stored in the order of their
#: keys, which reading them back checks.
KEY_IDS: list[Any] = [
    -(2**63),
    -5,
    0,
    7,
    2**40,
    2**70,
    -2.25,
    1.5,
    1e300,
    float("inf"),
    float("-inf"),
    Decimal("3.14159"),
    Decimal("-1E+50"),
    Decimal("1E-30"),
    "",
    "a",
    "ab",
    "b",
    "ñ",
    "日本",
    "a\x00b",
    b"",
    b"\x00",
    b"\x00\x01",
    b"\xff",
    uuid.UUID(int=0),
    uuid.UUID(int=2**128 - 1),
    dt.datetime(1, 1, 1, tzinfo=UTC),
    dt.datetime(2026, 12, 21, 10, 30, 15, 123456, tzinfo=UTC),
    dt.datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
    dt.date(1, 1, 1),
    dt.date(2026, 12, 21),
    dt.date(9999, 12, 31),
]
#: Questions for each index, with `filter`, `sort` and `hint`.
QUERIES: list[tuple[str, dict[str, Any], list[list[Any]] | None, str]] = [
    ("shop.items", {"sku": "SKU-00042"}, None, "by_sku"),
    # Any number of records can be without a value in a unique index.
    ("shop.items", {"sku": None}, [["_id", 1]], "by_sku"),
    ("shop.items", {}, [["sku", -1]], "by_sku"),
    ("shop.items", {"category": "tech"}, [["category", 1], ["price", -1]], "by_category_price"),
    ("shop.items", {"tags": "b"}, [["_id", 1]], "by_tags"),
    ("shop.items", {"tags": "sale"}, [["_id", 1]], "by_tags"),
    ("shop.items", {"name": "Desk 7"}, None, "by_name"),
    ("shop.sessions", {"seen": dt.datetime(2100, 1, 1, 0, 12, tzinfo=UTC)}, None, "by_seen"),
    ("shop.sessions", {"user": 5}, [["_id", 1]], "by_user_device"),
    ("shop.sessions", {"user": 6, "device": None}, [["_id", -1]], "by_user_device"),
    ("shop.sessions", {"user": 8, "device": "phone"}, None, "by_user_device"),
    # Two collections with a key of their own. The index on tags notes that a
    # field held a text: then it cannot answer "in" by itself.
    ("shop.products", {"name": "Lamp 3"}, None, "_id_"),
    ("shop.products", {"tags": "office"}, [["name", 1]], "by_tags"),
    ("shop.products", {"tags": {"contains": "office"}}, [["name", 1]], "by_tags"),
    ("shop.products", {"kinds": {"contains": "b"}}, [["name", -1]], "by_kinds"),
    ("shop.visits", {"page": 3}, [["id", 1]], "by_page"),
]


def as_filter(filter: dict[str, Any]) -> dict[str, Any]:
    """``filter`` as the library takes it. Here, operators stand without their
    ``$``, because extended JSON keeps such names for its types."""

    def operators(given: dict[str, Any]) -> Any:
        return senorita.trusted({f"${name}": value for name, value in given.items()})

    return {
        name: operators(value) if isinstance(value, dict) else value
        for name, value in filter.items()
    }


def key() -> str:
    """The key of the encrypted fixture, for the ``env`` key provider."""
    return base64.b64encode(
        hashlib.sha256(b"senorita 1.0.0 compatibility fixture").digest()
    ).decode("ascii")


def item(i: int) -> dict[str, Any]:
    """A record with every type the codec has."""
    special = {1: float("nan"), 2: float("inf"), 3: -0.0}.get(i, 1.5)
    return {
        "_id": i,
        "sku": f"SKU-{i:05d}",
        "name": f"{['Laptop', 'Phone', 'Desk', 'Chair', 'Lamp'][i % 5]} {i}",
        "category": ["tech", "home", "office"][i % 3],
        "price": Decimal(f"{(i * 37) % 1000}.{i % 100:02d}"),
        "stock": (i * 13) % 50,
        "ratio": i / 7,
        "special": special,
        "tags": [t for n, t in enumerate("abcde") if (i >> n) & 1],
        "added": dt.datetime(2026, 1, 1, tzinfo=UTC) + dt.timedelta(hours=i, microseconds=i),
        "since": dt.date(2020, 1, 1) + dt.timedelta(days=i),
        "uid": uuid.UUID(int=i * 7919),
        "blob": bytes(range(i % 32)),
        "big": 2**70 + i if i % 10 == 0 else -i,
        "flags": {"active": i % 2 == 0, "note": None},
        "nested": {"a": [1, 2.5, "x", None, True], "b": {"c": "ñ漢🙂", "d": []}},
    }


def session(n: int) -> dict[str, Any]:
    """Two for each user. Those of users 5 and 6 have no ``device``, in three ways."""
    seen = dt.datetime(2000 if n < 10 else 2100, 1, 1, tzinfo=UTC) + dt.timedelta(minutes=n)
    record = {"_id": f"s{n:02d}", "user": n // 2, "seen": seen}
    if n // 2 == 5:
        record["device"] = []
    elif n == 12:
        record["device"] = None
    elif n != 13:
        record["device"] = ["phone", "tablet"] if n % 2 else "desk"
    return record


def product(i: int) -> dict[str, Any]:
    """A record of the collection whose key is ``name``."""
    tags: Any = ["office", "light"][: i % 3]
    if i == 7:
        tags = "office"  # a text, not a list with one
    return {"price": i * 5, "name": f"Lamp {i}", "tags": tags, "kinds": ["a", "b", "c"][: i % 4]}


def line(out: list[str], **fields: Any) -> None:
    out.append(
        json.dumps(
            {name: ejson.to_json(value) for name, value in fields.items()},
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        )
    )


def dump(cluster: senorita.Cluster, fixture: str, state: str, out: list[str]) -> None:
    """Everything that ``cluster`` holds now, as lines of ``expected.ndjson``."""
    databases = {db: sorted(cluster[db].list_collections()) for db in cluster.list_databases()}
    line(out, fixture=fixture, state=state, databases=databases)
    for db, names in sorted(databases.items()):
        for name in names:
            for record in cluster[db][name].find():
                line(out, fixture=fixture, state=state, collection=f"{db}.{name}", record=record)


def build(fixture: str, tmp: Path) -> None:
    """Make one fixture in ``tmp``. Ends the process without closing the cluster."""
    path = tmp / fixture
    path.mkdir()
    (path / "senorita.toml").write_text(SETTINGS, encoding="utf-8")
    encryption: senorita.Encryption | str = "none"
    if fixture == "encrypted":
        os.environ[KEY_VARIABLE] = key()
        encryption = senorita.Encryption("env", variable=KEY_VARIABLE)
    archive = tmp / "archive" / fixture
    backups = tmp / "backups"
    out: list[str] = []

    # The cluster up to its first backup.
    with senorita.open_cluster(
        path, create=True, encryption=encryption, wal_archive=str(archive)
    ) as c:
        shop, other = c["shop"], c["other"]
        items = shop["items"]
        items.insert_many([item(i) for i in range(120)])
        items.insert_many([{"_id": 200, "name": "a gift"}, {"_id": 201, "sku": None}])
        items.create_index("sku", unique=True, name="by_sku")
        items.insert_many([{"_id": 202, "name": "a sample"}, {"_id": 203, "sku": None}])
        items.create_index([("category", 1), ("price", -1)], name="by_category_price")
        items.create_index("tags", name="by_tags")
        shop["keys"].insert_many([{"_id": v, "n": n} for n, v in enumerate(KEY_IDS)])
        sessions = shop["sessions"]
        sessions.create_index("seen", expire_after=3600, name="by_seen")
        sessions.create_index([("user", 1), ("device", -1)], unique=True, name="by_user_device")
        sessions.insert_many(session(n) for n in range(20))
        shop["old"].insert_many({"_id": n, "v": n} for n in range(10))
        products = shop.create_collection("products", key="name")
        products.create_index("tags", name="by_tags")
        products.create_index("kinds", name="by_kinds")
        products.add([product(i) for i in range(20)])
        visits = shop.create_collection("visits", key="id")
        visits.create_index("page", name="by_page")
        visits.add([{"page": n % 5, "n": n} for n in range(20)])  # they get their keys
        other["notes"].insert_many(
            [
                {"_id": "n1", "text": "hello"},
                {"_id": "n2", "text": "world", "when": dt.date(2026, 12, 21)},
            ]
        )
        shop.migrate(
            [
                Migration(
                    1, "index on name", lambda db: db["items"].create_index("name", name="by_name")
                ),
                Migration(
                    2,
                    "mark empty stock",
                    lambda db: db["items"].update_many({"stock": 0}, {"$set": {"empty": True}}),
                    transaction=True,
                ),
            ]
        )
        c.backup(backups / f"{fixture}-full")
        dump(c, fixture, "full", out)

        # Changes, then an incremental backup.
        shop.drop_collection("old")
        for i in range(0, 120, 11):
            items.delete_one({"_id": i})
        for i in range(5, 120, 5):
            items.update_one(
                {"_id": i},
                {
                    "$set": {"price": Decimal("9.99")},
                    "$inc": {"stock": 1},
                    "$push": {"tags": "sale"},
                },
            )
        items.insert_many([item(i) for i in range(120, 130)])
        items.update_one({"_id": 201}, {"$set": {"sku": "SKU-00201"}})
        items.update_one({"_id": 9}, {"$unset": {"sku": ""}})
        products.where(t"price < {20}").delete()
        products.where(name="Lamp 5").update(t"price += 1; tags.append('office')")
        visits.add(page=3, n=100)
        c.backup(backups / f"{fixture}-incremental", incremental=True)
        dump(c, fixture, "incremental", out)

        # More changes: closing archives them.
        other["notes"].update_one({"_id": "n1"}, {"$set": {"text": "hello again"}})
        items.replace_one(
            {"_id": 3}, {"_id": 3, "sku": "SKU-00003", "name": "Desk 3", "replaced": True}
        )
        sessions.delete_one({"_id": "s15"})
        dump(c, fixture, "closed", out)

    # Opened again, without the archive: the last commits stay in the log. A
    # cursor keeps a snapshot from before them, so that vacuum keeps the
    # versions that they replace.
    c = senorita.open_cluster(path, encryption=encryption)
    items = c["shop"]["items"]
    held = iter(items.find())
    next(held)
    for i in range(1, 133, 7):
        items.update_one({"_id": i}, {"$inc": {"stock": 10}})
    items.delete_one({"_id": 2})
    items.insert_many([item(i) for i in range(130, 133)])
    c["other"]["notes"].insert_one({"_id": "n3", "text": "after the last checkpoint"})
    c["shop"]["products"].add(product(3))
    c["shop"]["visits"].add(page=3, n=101)
    (tmp / "export").mkdir(exist_ok=True)
    items.export_ndjson(tmp / "export" / f"{fixture}-items.ndjson")
    dump(c, fixture, "final", out)
    for db in c.list_databases():
        applied = [[m.version, m.name] for m in c[db].migrations()]
        if applied:
            line(out, fixture=fixture, state="final", database=db, migrations=applied)
    for collection, filter, sort, hint in QUERIES:
        db, name = collection.split(".")
        found = c[db][name].find(as_filter(filter), sort=sort, hint=hint)
        ids = [next(iter(record.values())) for record in found]
        line(
            out,
            fixture=fixture,
            state="final",
            collection=collection,
            filter=filter,
            sort=sort,
            hint=hint,
            ids=ids,
        )
    (tmp / f"expected-{fixture}.ndjson").write_text(
        "".join(f"{text}\n" for text in out), encoding="utf-8"
    )
    sys.stdout.flush()
    os._exit(0)  # no close: recovery must replay what came after the last checkpoint


def main() -> None:
    if len(sys.argv) == 4 and sys.argv[1] == "--build":
        build(sys.argv[2], Path(sys.argv[3]))
        return
    if any((HERE / name).exists() for name in (*FIXTURES, "backups", "archive", "export")):
        sys.exit(f"the fixtures in {HERE} exist already: they are never made again")
    with tempfile.TemporaryDirectory(prefix="senorita-compat-") as name:
        tmp = Path(name)
        for fixture in FIXTURES:
            subprocess.run([sys.executable, __file__, "--build", fixture, str(tmp)], check=True)
        expected = "".join(
            (tmp / f"expected-{fixture}.ndjson").read_text(encoding="utf-8") for fixture in FIXTURES
        )
        # LOCK.owner names this machine; LOCK is empty. Neither is part of a cluster.
        skip = shutil.ignore_patterns("LOCK", "LOCK.owner")
        for fixture in FIXTURES:
            shutil.copytree(tmp / fixture, HERE / fixture, ignore=skip)
        for part in ("backups", "archive", "export"):
            shutil.copytree(tmp / part, HERE / part, ignore=skip)
        (HERE / "expected.ndjson").write_text(expected, encoding="utf-8", newline="\n")
    print(f"made the fixtures of {senorita.__version__} in {HERE}")


if __name__ == "__main__":
    main()
