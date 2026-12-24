"""Writes ``docs/api.md``, the reference of the public API (M7 design, step 7)::

    python docs/build_api.py

What it says comes from the package itself: the signatures, the docstrings, the
``#:`` comments of dataclass fields, the settings of ``_config.py`` and the errors.
Only the order of the topics and the words between them are written here.

``tests/test_docs.py`` checks that ``docs/api.md`` is what this writes today. Run
it again after changing a public signature or a docstring.
"""

from __future__ import annotations

import ast
import dataclasses
import enum
import inspect
import re
import sys
import textwrap
import typing
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import senorita
import senorita.asyncio
import senorita.storage
from senorita import _config, ejson, errors
from senorita._client._planner import Explain
from senorita._client.aggregation import AggregationCursor
from senorita._client.aio import AsyncAggregationCursor, AsyncClusterEncryption, AsyncGroups
from senorita._client.encryption import ClusterEncryption
from senorita._client.selection import Groups, Records
from senorita._query.builder import Field

TARGET = Path(__file__).with_name("api.md")
WIDTH = 88

HEAD = """\
# API reference

Every public name of `senorita` 1.0. What a filter, an update, a projection, a sort and a
pipeline can hold is in [queries.md](queries.md), how to run a cluster in
[operations.md](operations.md), and what may change in later releases in
[versioning.md](versioning.md).

This file is written by [build_api.py](build_api.py) from the signatures and docstrings of the
package: change those, then run `python docs/build_api.py`.
"""

WORDS = """\
Signatures use these short names:

| Name | Stands for |
|---|---|
| `Filter` | `{"price": 5}`, or a condition: `t"price < {limit}"`, or with [`F`](#f); `None`: all |
| `Update` | changes: `t"price *= {factor}"`, or operators in a dict: `{"$set": {"price": 5}}` |
| `Projection` | which fields to return: `{"name": 1}`, a list of names, or `None`: all of them |
| `Timeout` | seconds, or text such as `"500ms"` or `"2m"`; `None`: the setting `query_timeout` |
| `Doc` | `dict[str, Any]`: a record |
| `StrPath` | a `str` or a `pathlib.Path` |
"""

#: (title, introduction, names). Every public name is in exactly one of them.
TOPICS: list[tuple[str, str, list[str]]] = [
    (
        "Opening a database",
        "`from senorita import db` is all that a program needs. A database is in a folder, and "
        "one process at a time has it open. All threads of that process can share it. The folder "
        "is a cluster: it can hold several databases, and backups, checks and transactions are "
        "about all of them together.",
        ["db", "open", "open_cluster", "Cluster"],
    ),
    (
        "Databases and collections",
        "Both are handles: making one touches nothing on the disk, and the first write creates "
        "what is missing.",
        ["Database", "Collection"],
    ),
    (
        "Selections and records",
        "What the short words of a collection give.",
        ["Selection", "Groups", "Record"],
    ),
    (
        "What operations return",
        "",
        [
            "InsertOneResult",
            "InsertManyResult",
            "UpdateResult",
            "DeleteResult",
            "ReturnDocument",
            "ImportResult",
        ],
    ),
    ("Cursors", "", ["Cursor", "AggregationCursor", "Explain"]),
    (
        "Building filters",
        "",
        ["F", "Field", "Condition", "literal", "Literal", "trusted", "Trusted", "ASC", "DESC"],
    ),
    ("Transactions", "", ["Transaction"]),
    ("Migrations", "", ["Migration", "AppliedMigration"]),
    (
        "Backups",
        "[operations.md](operations.md) says when to take which backup, and how to restore one.",
        [
            "list_backups",
            "verify_backup",
            "prune_backups",
            "restore",
            "BackupInfo",
            "RestoreResult",
        ],
    ),
    (
        "Checks, repairs and maintenance",
        "",
        ["Finding", "Problem", "RepairReport", "salvage", "SalvageReport", "CompactReport"],
    ),
    (
        "Encryption",
        "[security.md](security.md) says what it protects from, and how to keep the keys.",
        ["Encryption", "generate_key", "ClusterEncryption"],
    ),
    ("Logs", "", ["request_id", "JsonFormatter"]),
    ("Identifiers", "", ["new_id", "uuid7"]),
    (
        "Warnings",
        "`senorita.open()` gives these where something endangers the data. Each is a "
        "`UserWarning`, so `warnings.filterwarnings()` can silence it, or make an error of it.",
        ["UnencryptedClusterWarning", "NoRecoveryKeyWarning", "CloudSyncWarning"],
    ),
]

ASYNC_INTRO = """\
`from senorita.asyncio import db` is all that a program needs. The words are the same, with
`await` and `async for`:

```python
from senorita.asyncio import db


@db.products.update
async def sell(product, pieces):
    product.stock -= pieces
    await db.orders.add(product=product.name, pieces=pieces)


async def main():
    await db.products.add(name="Desk lamp", price=35, stock=12)
    await sell("Desk lamp", 2)
    async for product in db.products.where(t"price < 200").sort("-price"):
        print(product.name, product.stock)
```
"""

ASYNC = """\
They have the methods of the others, under the same names and with the same arguments and
results:

{table}

What differs:

- A method that does something is a coroutine: `await products.insert_one({{...}})`. Those that
  only prepare something are not, and neither are the lines above a function:
{plain}
- It is `async with` in place of `with`, and `async for` in place of `for`.
- `txn = await cluster.transaction()` starts a transaction without `async with`.
- Below `@db.transaction` stands an `async def`, which awaits what it does with the database. A
  transaction does one thing at a time: a task that is started in the function, as
  `asyncio.gather()` does, cannot use the database until the function has returned.
- Below `@db.products.update`, a plain `def` can stand as well, if it only works with its record.
  It runs in a thread, which is faster. It is called with `await`, too.
- A rule, below `@db.products.rule`, is a plain `def`, or an `async def` if it reads other
  records. It can await the database, but nothing else.
- [`AsyncCluster.sync`](#asyncclustersync) is the `Cluster` underneath.

Every coroutine does its work in one of the cluster's threads, so nothing holds up the event
loop. If it is cancelled, it ends once the thread is done: a commit that has started is
completed, and nothing goes on behind the caller's back. (Only `rotate_data_key()` and
`enable()` of its encryption do, in the background.) At most `max_concurrent_ops` operations are
under way at once for each event loop, and others wait their turn. Several event loops can share
a cluster, each in a thread of its own. A cursor and a transaction stay in the one that they
began in.
"""

SETUP = """\
The file `senorita.toml` says where the database of a program is, what its collections need,
and any of the settings below. `python -m senorita init` writes one with comments into the
folder in which you are.

```toml
[database]
folder = "data"

[collections.products]
key = "name"
index = ["price", "tags"]

[collections.sessions]
expire = { last_seen = "30m" }

[backup]
folder = "E:/backups"
every = "1d"
```

`senorita.db` looks for it where the environment variable `SENORITA_CONFIG` says, then in the
working directory, then next to the program. `senorita.open(folder)` takes the one in the folder.
A word that does not belong in the first two sections is an error.

| In `[database]` | Meaning |
|---|---|
| `folder = "data"` | Where the records are kept. A relative path starts at the folder of \
the file, and `":memory:"` keeps them in memory, for tests. Without this line, it is `data` |
| `name = "main"` | The name of the database in the folder. Without this line, it is `main` |
| `create = false` | A missing folder is an error. Otherwise it is created |

The environment variables `SENORITA_DATABASE__FOLDER`, `SENORITA_DATABASE__NAME` and
`SENORITA_DATABASE__CREATE` go before the file.

| In `[collections.<name>]` | Meaning |
|---|---|
| `key = "name"` | The field that identifies a record, so that `get("Desk lamp")` goes \
straight to it. It cannot change later. Without this line, a new collection gives each record \
an `id` |
| `index = ["price", "tags"]` | Searching and sorting by these fields is fast. A list in the \
list, as in `[["city", "-age"]]`, is one index on several fields; `-` is for the highest first |
| `unique = ["email"]` | No two records can have the same value there. Searching by it is fast \
as well |
| `expire = { last_seen = "30m" }` | A record is deleted this long after the date and time in \
the field |

What is missing is created when the database opens. An index that the file no longer names stays,
because building one again can take long, and `doctor()` mentions it. But records no longer
expire by it, and while it keeps a field unique, a warning says so. The other way round, if
queries keep reading many records to find a few, `doctor()` and the log name the line for
`index` that makes them fast.

With `[backup]`, the database makes [backups](#backups) by itself while the program runs, from
its first start on. The age of the newest one in the folder decides when the next is due, so a
program that is often restarted has them, too. When the program ends while one is being made,
it waits for that. `doctor()` and `health()` say if something is wrong with them. How long they
are kept is one of the [settings](#backup-backup).
"""

SETTINGS = """\
A setting comes from the first of these that has it:

1. an argument of `senorita.open()` or `senorita.open_cluster()`:
   `senorita.open("data", cache_size="1GiB")`, by the name in the column "In Python";
2. an environment variable: `SENORITA_<SECTION>__<KEY>`, with two underscores between them,
   such as `SENORITA_STORAGE__CACHE_SIZE=1GiB`;
3. the [setup file](#the-setup-file) `senorita.toml`;
4. its default.

Sizes are numbers of bytes, or text such as `"512KB"` or `"16MiB"`. Durations are numbers of
seconds, or text such as `"500ms"`, `"60s"`, `"5m"`, `"1h"`, `"7d"` or `"inf"`. An option that
this version does not know is ignored with a warning.
"""

SECTIONS = {
    "storage": "Storage",
    "durability": "Durability",
    "transactions": "Transactions",
    "limits": "Limits",
    "data": "Data",
    "security": "Security",
    "backup": "Backup",
    "observability": "Logs and metrics",
}

ERRORS = """\
Every error of Senorita is a `SenoritaError`, and is in `senorita` as well as in
`senorita.errors`. `error.code` is a number that never changes, for logs and for answers to
clients. `error.retryable` says that the same call may succeed if it is made again. Messages
name collections, indexes, fields and operators, but never show a value from a record or a
filter, because applications log them. A `DuplicateKeyError` has the value in `error.key`.
"""

EJSON = """\
NDJSON files, and whatever else needs records as JSON, use MongoDB's Extended JSON for the
types that JSON does not have.
"""

STORAGE = """\
The interface between the client and a storage engine, for engines of one's own. It is
**provisional**: a minor release can change it ([versioning.md](versioning.md)).
"""

ALIASES = {
    "CHUNK_BYTES": "The size, in bytes, after which a chunk of entries ends.",
    "TreeId": "The number of a tree: an `int`.",
    "WriteOp": "What a batch can hold: `Put`, `Delete`, `CreateTree`, `DropTree` or `Check`.",
}

PYMONGO_INTRO = (
    "Filters, updates and pipelines look like MongoDB's, and [queries.md](queries.md) lists what "
    "there is of them. One thing is different: a filter in a plain dict holds values, not "
    "operators, so that nothing from outside can become one. Write `F.price < 1000`, or "
    '`{"price": trusted({"$lt": 1000})}`, in place of `{"price": {"$lt": 1000}}`. The '
    "setting `strict_values = false` accepts that, too."
)
#: What pymongo calls it, and what to write here.
PYMONGO = [
    (
        "`MongoClient(uri)`, `AsyncMongoClient(uri)`",
        "`senorita.open_cluster(path)`, `senorita.open_async(path)`",
    ),
    (
        '`client["shop"]["products"]`, `insert_one`, `insert_many`, `find`, `find_one`, '
        "`update_one`, `update_many`, `replace_one`, `delete_one`, `delete_many`, "
        "`find_one_and_update`, `find_one_and_replace`, `find_one_and_delete`, `distinct`, "
        "`aggregate`, `create_index`, `drop_index`, `drop_indexes`",
        "the same",
    ),
    ("`count_documents(filter)`, `estimated_document_count()`", "`count(filter)`, `count()`"),
    (
        "`list_database_names()`, `list_collection_names()`",
        "`list_databases()`, `list_collections()`",
    ),
    ("`index_information()`", "`list_indexes()`"),
    ("`bulk_write([...])`", "the operations one after another in a [transaction](#transactions)"),
    (
        "`with client.start_session() as s: s.with_transaction(work)`",
        "`cluster.run_transaction(work)`",
    ),
    ("`create_index(..., expireAfterSeconds=60)`", "`create_index(..., expire_after=60)`"),
    ("`find(...).max_time_ms(500)`", '`find(..., timeout="500ms")`'),
    ("`pymongo.ASCENDING`, `pymongo.DESCENDING`", "`senorita.ASC`, `senorita.DESC`"),
    ("`bson.ObjectId`", "a UUID (version 7), made by [`senorita.uuid7()`](#senoritauuid7)"),
    ("`bson.Decimal128`", "`decimal.Decimal`"),
    (
        "`mongodump`, `mongorestore`",
        "[`Cluster.backup()`](#clusterbackup), [`senorita.restore()`](#senoritarestore)",
    ),
    ("`mongoexport`, `mongoimport`", "`export_ndjson()`, `import_ndjson()`"),
]

NAMES: dict[str, Any] = {
    **{name: getattr(senorita, name) for name in senorita.__all__},
    "AggregationCursor": AggregationCursor,
    "AsyncAggregationCursor": AsyncAggregationCursor,
    "AsyncClusterEncryption": AsyncClusterEncryption,
    "ClusterEncryption": ClusterEncryption,
    "AsyncGroups": AsyncGroups,
    "Explain": Explain,
    "Field": Field,
    "Groups": Groups,
}
ASYNC_OF: dict[str, type] = {
    "Cluster": senorita.AsyncCluster,
    "Database": senorita.AsyncDatabase,
    "Collection": senorita.AsyncCollection,
    "Selection": senorita.AsyncSelection,
    "Groups": AsyncGroups,
    "Cursor": senorita.AsyncCursor,
    "AggregationCursor": AsyncAggregationCursor,
    "Transaction": senorita.AsyncTransaction,
    "ClusterEncryption": AsyncClusterEncryption,
}
#: Classes whose constructor users call.
BUILT = {"Encryption", "Migration"}
#: What collections and selections share. It is described at collections, where
#: readers look for it first.
SHARED = [name for name in vars(Records) if not name.startswith("_")]
SHARED_BY = {"Selection": "Collection"}
#: Methods that come first, in place of the order of the source.
FIRST = {"Collection": ["add", "get", *SHARED, "update", "rule", "delete"]}
#: Shown as the first of their forms: the others are refused.
DECORATORS = {
    senorita.Collection.update: typing.get_overloads(senorita.Collection.update)[0],
}
#: It refuses to do anything, also for asyncio.
REFUSING = {"Collection.delete"}
#: How signatures show types that only the package knows.
TYPES = {
    "_dt.datetime": "datetime",
    "str | os.PathLike[str]": "StrPath",
    "Until": "datetime | str | int | None",
    "Passphrase": "str | bytes",
    "Cipher": "str",
    "_Opening": "Awaitable",
    "Callable[Concatenate[Any, P], R]": "Callable",
    "Callable[Concatenate[Any, P], Any]": "Callable",
    "Callable[P, Coroutine[Any, Any, R]]": "Callable",
    "Callable[Concatenate[Any, P], Coroutine[Any, Any, Any]]": "Callable",
    "Callable[P, R]": "Callable",
    "Rule": "Callable",
}
#: Names that have a place of their own below.
ELSEWHERE = {
    "__version__",
    "ejson",
    "Config",
    "open_async",
    *(cls.__name__ for cls in ASYNC_OF.values()),
    *errors.__all__,
}


# --- text -------------------------------------------------------------------------------


def wrapped(text: str) -> str:
    return textwrap.fill(text, 95, break_long_words=False, break_on_hyphens=False)


def anchor(heading: str) -> str:
    """The anchor that GitHub gives a heading."""
    text = re.sub(r"[^\w\- ]", "", heading.lower())
    return text.replace(" ", "-")


def heading_of(name: str) -> str:
    """The heading under which a public name, or ``Class.member``, is described."""
    if "." in name or inspect.isclass(NAMES.get(name)) or name in ("F", "ASC", "DESC"):
        return name
    return f"senorita.{name}"


def link(target: str, owner: str | None) -> str:
    """A cross-reference of a docstring, such as ``:meth:`Cluster.check```."""
    name = target.lstrip("~").removeprefix("senorita.").removeprefix("errors.")
    if name in errors.__all__:
        return f"[`{name}`](#errors)"
    if name in NAMES:
        called = "()" if inspect.isfunction(NAMES[name]) else ""
        text = heading_of(name)
        return f"[`{text}{called}`](#{anchor(text)})"
    cls, _, member = name.rpartition(".")
    cls = cls or owner or ""
    if member in SHARED:
        cls = SHARED_BY.get(cls, cls)
    if cls in NAMES and hasattr(NAMES[cls], member):
        called = "" if isinstance(getattr(NAMES[cls], member), property) else "()"
        shown = f"{member}{called}" if cls == owner else f"{cls}.{member}{called}"
        return f"[`{shown}`](#{anchor(f'{cls}.{member}')})"
    raise ValueError(f"a docstring refers to {target!r}, which is not public")


def inline(text: str, owner: str | None) -> str:
    text = re.sub(
        r":(?:meth|class|func|data|attr):`([^`]+)`",
        lambda m: link(m.group(1), owner),
        text,
    )
    return re.sub(r"``(.+?)``", r"`\1`", text, flags=re.DOTALL)


def markdown(doc: str | None, owner: str | None = None) -> str:
    """A docstring as Markdown: literal blocks become Python code."""
    out: list[str] = []
    lines = inspect.cleandoc(doc or "").splitlines()
    at = 0
    prose: list[str] = []

    def finish() -> None:
        if prose:
            out.append(inline("\n".join(prose), owner))
            prose.clear()

    while at < len(lines):
        line = lines[at]
        at += 1
        if not line.endswith("::"):
            prose.append(line)
            continue
        if line.strip() != "::":
            prose.append(line[:-1])
        elif prose and not prose[-1]:
            prose.pop()
        finish()
        block: list[str] = []
        while at < len(lines) and (not lines[at] or lines[at].startswith("    ")):
            block.append(lines[at])
            at += 1
        code = textwrap.dedent("\n".join(block)).strip("\n")
        out.append(f"\n```python\n{code}\n```\n")
    finish()
    return "\n".join(out).strip("\n")


# --- signatures ---------------------------------------------------------------------------


class _Raw:
    """Shows as the text itself."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return self.text


def _annotation(value: Any) -> Any:
    if value is inspect.Signature.empty:
        return value
    text = value if isinstance(value, str) else getattr(value, "__name__", repr(value))
    for alias, meaning in TYPES.items():
        text = re.sub(rf"(?<![\w.]){re.escape(alias)}(?!\w)", lambda _: meaning, text)  # noqa: B023
    return _Raw(text)


def _default(value: Any) -> Any:
    if value is ...:  # nothing
        return _Raw("...")
    if value is inspect.Parameter.empty or not isinstance(value, enum.Enum):
        return value
    return _Raw(str(value))


def signature(name: str, obj: Any, *, drop_first: bool = False) -> str:
    """``name(...) -> ...``, on several lines if it is long."""
    sig = inspect.signature(DECORATORS.get(obj, obj))
    parameters = [
        p.replace(annotation=_annotation(p.annotation), default=_default(p.default))
        for p in sig.parameters.values()
    ]
    if drop_first:
        parameters = parameters[1:]
    returns = "" if inspect.isclass(obj) else f" -> {_annotation(sig.return_annotation)!r}"
    whole = str(inspect.Signature(parameters))
    if len(name) + len(whole) + len(returns) <= WIDTH:
        return f"{name}{whole}{returns}"
    kinds = inspect.Parameter
    parts: list[str] = []
    star = False
    for i, p in enumerate(parameters):
        if p.kind is kinds.KEYWORD_ONLY and not star:
            parts.append("*")
            star = True
        star = star or p.kind is kinds.VAR_POSITIONAL
        parts.append(str(p))
        after = parameters[i + 1].kind if i + 1 < len(parameters) else None
        if p.kind is kinds.POSITIONAL_ONLY and after is not kinds.POSITIONAL_ONLY:
            parts.append("/")
    body = "".join(f"    {part},\n" for part in parts)
    return f"{name}(\n{body}){returns}"


# --- classes ------------------------------------------------------------------------------


def members(cls: type) -> dict[str, Any]:
    """Public members in the order of the source, those of Senorita's own bases
    after the class's own. What overrides a method of Python's (as
    ``JsonFormatter.format`` does) is described there."""
    theirs = [base for base in cls.__mro__ if not base.__module__.startswith("senorita")]
    found: dict[str, Any] = {}
    for base in cls.__mro__:
        if base not in theirs:
            for name, value in vars(base).items():
                if not name.startswith("_") and not any(hasattr(b, name) for b in theirs):
                    found.setdefault(name, value)
    first = FIRST.get(cls.__name__, [])
    return {name: found[name] for name in dict.fromkeys([*first, *found])}


def field_comments(cls: type) -> dict[str, str]:
    """The ``#:`` comments above the fields of a dataclass, or members of an enum."""
    lines = inspect.getsourcelines(cls)[0]
    tree = ast.parse(textwrap.dedent("".join(lines))).body[0]
    assert isinstance(tree, ast.ClassDef)
    found = {}
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            name = node.target.id
        elif isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
        else:
            continue
        text: list[str] = []
        at = node.lineno - 2
        while at >= 0 and lines[at].strip().startswith("#:"):
            text.insert(0, lines[at].strip().removeprefix("#:").strip())
            at -= 1
        found[name] = " ".join(text)
    return found


def class_text(name: str, cls: type) -> Iterator[str]:
    yield f"### {name}\n"
    if name in BUILT:
        yield f"```python\n{signature(f'senorita.{name}', cls)}\n```\n"
    yield markdown(cls.__doc__, name) + "\n"
    comments = field_comments(cls) if dataclasses.is_dataclass(cls) or _enum(cls) else {}
    if _enum(cls):
        for member in cls:  # type: ignore[attr-defined]
            yield f"- `{name}.{member.name}`: {inline(comments[member.name], name)}"
        yield ""
        return
    fields = [f.name for f in dataclasses.fields(cls)] if dataclasses.is_dataclass(cls) else []
    if fields:
        for field in dataclasses.fields(cls):
            kind = str(_annotation(field.type)) if not isinstance(field.type, str) else field.type
            text = inline(comments[field.name], name)
            yield f"- `{field.name}: {_annotation(kind)!r}`: {text}"
        yield ""
    shared = SHARED if name in SHARED_BY else []
    if shared:
        words = ", ".join(link(f"{name}.{word}", SHARED_BY[name]) for word in shared)
        yield wrapped(f"It shares these words with `{SHARED_BY[name]}`: {words}.") + "\n"
    for attr, value in members(cls).items():
        if attr in fields or attr in shared:
            continue
        obj = getattr(value, "__func__", value)
        if isinstance(value, property):
            kind = _annotation(inspect.signature(value.fget).return_annotation)  # type: ignore[arg-type]
            yield f"#### {name}.{attr}\n\n*Property: `{kind!r}`.*\n"
            yield markdown(value.fget.__doc__, name) + "\n"
        elif inspect.isfunction(obj):
            shown = attr if not isinstance(value, (classmethod, staticmethod)) else f"{name}.{attr}"
            prefix = "async " if inspect.iscoroutinefunction(obj) else ""
            drop = not isinstance(value, staticmethod)
            code = prefix + signature(shown, obj, drop_first=drop)
            yield f"#### {name}.{attr}\n\n```python\n{code}\n```\n"
            yield markdown(obj.__doc__, name) + "\n"


def _enum(cls: type) -> bool:
    return issubclass(cls, enum.Enum)


def name_text(name: str) -> Iterator[str]:
    obj = NAMES[name]
    if inspect.isclass(obj):
        yield from class_text(name, obj)
        return
    yield f"### {heading_of(name)}\n"
    if inspect.isfunction(obj):
        yield f"```python\n{signature(f'senorita.{name}', obj)}\n```\n"
        yield markdown(obj.__doc__) + "\n"
    else:
        yield wrapped(markdown(VALUES[name])) + "\n"


VALUES = {
    "db": "The :class:`Database` that the program's [setup file](#the-setup-file) describes: "
    "``from senorita import db``. Without a file, it is in the folder ``data`` next to the "
    "program. It opens at its first use, so importing it does nothing yet, and it is closed when "
    "the program ends. All modules and threads of the program can share it. After "
    "``db.close()``, the next use opens it again, as the setup file is then.",
    "asyncio.db": "The same database as ``senorita.db``, for ``asyncio``: a program can use both. "
    "A thread opens it at its first use, so the event loop goes on meanwhile. (Only ``db.name`` "
    "and ``db.cluster`` cannot wait for that. If one of them comes first, it opens the database "
    "at once.) ``async with db:`` opens it now, and closes it at the end of the block, as the "
    "``lifespan`` of a web application may do. It works in several event loops, also one after "
    "another.",
    "F": "``F.price`` stands for the field ``price`` in a filter: ``find(F.price < 1000)``. "
    '``F["size.width"]`` is a path as text. Each is a :class:`Field`.',
    "ASC": "``1``: in ascending order, in a sort or an index.",
    "DESC": "``-1``: in descending order.",
    "request_id": "A ``contextvars.ContextVar`` for the id of the request, or job, that is being "
    "served: ``senorita.request_id.set(id)``. What Senorita logs meanwhile has it as "
    "``request_id``. So has everything that goes through a :class:`JsonFormatter`.",
}


# --- the other sections ----------------------------------------------------------------------


def async_text() -> Iterator[str]:
    """The classes for asyncio, compared with the others."""
    plain: list[str] = []
    rows = ["| Class | In place of |", "|---|---|"]
    for name, cls in ASYNC_OF.items():
        rows.append(f"| `{cls.__name__}` | [`{name}`](#{anchor(name)}) |")
        one, other = members(NAMES[name]), members(cls)
        extra = set(other) - set(one) - {"sync"}
        differ = extra | (set(one) - set(other))
        assert not differ, f"{name} and {cls.__name__} differ: {differ}"
        for attr, value in one.items():
            twin = other[attr]
            if isinstance(value, property):
                assert isinstance(twin, property), f"{name}.{attr}"
                continue
            assert parameters_of(value) == parameters_of(twin), f"{name}.{attr}"
            shown = f"{name}.{attr}"
            described = name not in SHARED_BY or attr not in SHARED
            if not inspect.iscoroutinefunction(twin) and described and shown not in REFUSING:
                plain.append(f"`{shown}()`")
    yield "## asyncio\n"
    yield ASYNC_INTRO
    yield "### senorita.asyncio.db\n"
    yield wrapped(markdown(VALUES["asyncio.db"])) + "\n"
    for shown, function in (
        ("senorita.asyncio.open", senorita.asyncio.open),
        ("senorita.open_async", senorita.open_async),
    ):
        yield f"### {shown}\n\n```python\n{signature(shown, function)}\n```\n"
        yield markdown(function.__doc__) + "\n"
    yield "### The classes for asyncio\n"
    listed = textwrap.fill(
        ", ".join(plain) + ".", WIDTH, initial_indent="  ", subsequent_indent="  "
    )
    yield ASYNC.format(table="\n".join(rows), plain=listed)
    sync = members(senorita.AsyncCluster)["sync"]
    yield "#### AsyncCluster.sync\n\n*Property: `Cluster`.*\n"
    yield markdown(sync.fget.__doc__, "Cluster") + "\n"


def parameters_of(function: Any) -> list[tuple[str, Any, Any]]:
    """Names, kinds and defaults: annotations may differ (a coroutine function
    in place of a function)."""
    signed = inspect.signature(function)
    return [(p.name, p.kind, p.default) for p in signed.parameters.values()]


def shown_default(field: str, value: Any) -> str:
    """A default as ``senorita.toml`` would say it."""
    if value is None:
        return "none"
    if isinstance(value, bool):
        return f"`{str(value).lower()}`"
    if isinstance(value, str):
        return f'`"{value}"`'
    if field in _config._SIZE_FIELDS:
        for unit, size in (("GiB", 2**30), ("MiB", 2**20), ("KiB", 2**10)):
            if value and not value % size:
                return f'`"{value // size}{unit}"`'
    if field in _config._DURATION_FIELDS:
        for unit, seconds in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1), ("ms", 0.001)):
            if value >= seconds and not round(value % seconds, 6) % seconds:
                return f'`"{round(value / seconds)}{unit}"`'
    return f"`{value}`"


def settings_text() -> Iterator[str]:
    config = senorita.Config()
    comments = field_comments(senorita.Config)
    yield "## The setup file\n"
    yield SETUP
    yield "## Settings\n"
    yield SETTINGS
    done = set()
    for section, title in SECTIONS.items():
        yield f"### {title}: `[{section}]`\n"
        yield "| In `senorita.toml` | In Python | Default | Meaning |"
        yield "|---|---|---|---|"
        for (where, key), (field, _) in _config._SCHEMA.items():
            if where == section:
                done.add(field)
                text = inline(comments[field], "Config")
                default = shown_default(field, getattr(config, field))
                yield f"| `{key}` | `{field}` | {default} | {text} |"
        yield ""
    assert done == {f.name for f in dataclasses.fields(senorita.Config)}
    yield "### Config\n"
    yield markdown(senorita.Config.__doc__, "Config") + "\n"
    yield 'Its fields are the names in the column "In Python".\n'
    for attr, value in members(senorita.Config).items():
        obj = getattr(value, "__func__", value)
        if inspect.isfunction(obj):
            shown = f"Config.{attr}" if isinstance(value, classmethod) else attr
            code = signature(shown, obj, drop_first=True)
            yield f"#### Config.{attr}\n\n```python\n{code}\n```\n"
            yield markdown(obj.__doc__, "Config") + "\n"


def error_rows(cls: type, depth: int = 0) -> Iterator[str]:
    """``cls`` and what is derived from it, as rows of a table."""
    assert issubclass(cls, senorita.SenoritaError)
    indent = "&nbsp;" * 4 * depth
    text = " ".join(markdown(cls.__doc__).split())
    retry = "yes" if cls.retryable else ""
    yield f"| {indent}`{cls.__name__}` | {cls.code} | {retry} | {text} |"
    for child in sorted(cls.__subclasses__(), key=lambda c: c.code):
        yield from error_rows(child, depth + 1)


def errors_text() -> Iterator[str]:
    yield "## Errors\n"
    yield ERRORS
    yield "| Error | Code | Retryable | When |"
    yield "|---|---|---|---|"
    yield from error_rows(senorita.SenoritaError)
    yield ""
    yield "`SenoritaDeprecationWarning` is no error, but a warning:\n"
    yield markdown(errors.SenoritaDeprecationWarning.__doc__) + "\n"


def ejson_text() -> Iterator[str]:
    yield "## senorita.ejson\n"
    yield EJSON
    for name in ejson.__all__:
        obj = getattr(ejson, name)
        yield f"### ejson.{name}\n\n```python\n{signature(f'ejson.{name}', obj)}\n```\n"
        yield markdown(obj.__doc__) + "\n"


def storage_text() -> Iterator[str]:
    yield "## senorita.storage\n"
    yield STORAGE
    for name in senorita.storage.__all__:
        obj = getattr(senorita.storage, name)
        text = ALIASES.get(name) or inline(" ".join(first_paragraph(obj)), None)
        yield f"- `{name}`: {text}"
    yield ""


def first_paragraph(obj: Any) -> list[str]:
    return inspect.cleandoc(obj.__doc__).split("\n\n")[0].splitlines()


def pymongo_text() -> Iterator[str]:
    yield "## Coming from pymongo\n"
    yield wrapped(PYMONGO_INTRO) + "\n"
    yield "| pymongo | Senorita |"
    yield "|---|---|"
    for theirs, ours in PYMONGO:
        yield f"| {theirs} | {ours} |"
    yield ""


def render() -> str:
    """The whole file."""
    named = [name for _, _, names in TOPICS for name in names]
    assert len(named) == len(set(named)), "a name is in two topics"
    assert set(named) | ELSEWHERE == set(NAMES), sorted((set(named) | ELSEWHERE) ^ set(NAMES))
    body: list[str] = []
    for title, intro, names in TOPICS:
        body.append(f"## {title}\n")
        if intro:
            body.append(wrapped(intro) + "\n")
        for name in names:
            body += name_text(name)
    for part in (async_text, settings_text, errors_text, ejson_text, storage_text, pymongo_text):
        body += part()
    text = "\n".join(body)
    contents = [
        f"- [{title}](#{anchor(title)})" for title in re.findall(r"^## (.+)$", text, re.MULTILINE)
    ]
    text = "\n".join([HEAD, *contents, "", WORDS, text])
    return re.sub(r"\n{3,}", "\n\n", text).rstrip("\n") + "\n"


if __name__ == "__main__":
    TARGET.write_text(render(), encoding="utf-8", newline="\n")
    print(f"wrote {TARGET}", file=sys.stderr)
