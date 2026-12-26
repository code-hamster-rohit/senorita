"""Helpers for tests that compare whole clusters, or damage their files."""

from __future__ import annotations

import contextlib
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import senorita

from .conftest import DISK_CONFIG, ENCRYPTED_CONFIG

PAGE = DISK_CONFIG.page_size
FREE, LEAF, INNER, OVERFLOW = 2, 3, 4, 5  # page types
CATALOG, RECORDS = 0, 1  # the catalog's tree, and that of the first collection

Contents = dict[str, dict[Any, dict[str, Any]]]


def unhurried(check: Callable[[], object]) -> None:
    """Run a ``check`` of how much a read finds at a time. A read that takes long ends
    early: a small one after half a millisecond, any other after 20. On a busy computer,
    that can be any of them. It is no mistake, and the check runs again."""
    for _ in range(50):
        with contextlib.suppress(AssertionError):
            check()
            return
    check()


#: Both kinds of files: the settings, and what opens them.
KINDS: dict[str, tuple[senorita.Config, senorita.Encryption | None]] = {
    "plain": (DISK_CONFIG, None),
    "encrypted": (ENCRYPTED_CONFIG, senorita.Encryption("env")),
}


def create(path: Path, kind: str = "plain", **settings: Any) -> senorita.Cluster:
    return senorita.open_cluster(
        path, create=True, config=KINDS[kind][0].with_overrides(**settings)
    )


def damage_record(
    coll: senorita.Collection,
    number: int,
    damage: Callable[[bytes], bytes] = lambda raw: raw + b"\0",
) -> None:
    """Write bytes that are no record in the place of the one with this ``number``."""
    cluster = coll.database.cluster
    batch = senorita.storage.WriteBatch()
    with cluster._snapshot() as view:
        layout = coll._layout(view)
        assert layout is not None
        key, raw = list(view.scan(layout.tree))[number]
    batch.put(layout.tree, key, damage(raw))
    cluster._engine.commit(batch, None)


def contents(cluster: senorita.Cluster) -> Contents:
    """Every record of every collection."""
    return {
        f"{db}.{name}": {doc["_id"]: doc for doc in cluster[db][name].find()}
        for db in cluster.list_databases()
        for name in cluster[db].list_collections()
    }


def contents_of(path: Path, kind: str = "plain") -> Contents:
    """What is in a cluster that nobody has open, after a thorough check."""
    with senorita.open_cluster(path, config=KINDS[kind][0]) as cluster:
        assert cluster.check(deep=True)["ok"]
        return contents(cluster)


def pages(path: Path) -> dict[int, tuple[int, int]]:
    """Type and tree of every page in a data file that is not encrypted."""
    data = (path / "data.sdb").read_bytes()
    return {
        at // PAGE: (data[at + 4], int.from_bytes(data[at + 24 : at + 32], "little") - 2)
        for at in range(0, len(data), PAGE)
    }


def damage(path: Path, page: int, at: int = 1500) -> None:
    """Flip one bit of a page in the data file."""
    with (path / "data.sdb").open("r+b") as file:
        file.seek(page * PAGE + at)
        byte = file.read(1)[0]
        file.seek(page * PAGE + at)
        file.write(bytes([byte ^ 0x10]))


def wait_for(condition: Callable[[], Any], timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "it never happened"
        time.sleep(0.02)
