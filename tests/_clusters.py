"""Helpers for tests that compare whole clusters, or damage their files."""

from __future__ import annotations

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
    """Run a ``check`` of how much a read finds at a time. A read that takes 20 ms ends
    early, and on a busy computer any of them can. That is no mistake, and the check
    runs again."""
    for _ in range(50):
        began = time.perf_counter()
        try:
            check()
            return
        except AssertionError:
            if time.perf_counter() - began < 0.02:
                raise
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
