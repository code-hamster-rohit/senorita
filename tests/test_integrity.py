"""Finding damage, repairing it, and salvaging what is left (M5 design, section 5).

The engine's part, with damage to every byte, is tested in Rust
(``salvage_tests.rs``). Here: whole clusters, with their catalog and indexes.
"""

from __future__ import annotations

import logging
import shutil
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import senorita
from senorita import (
    ConfigurationError,
    CorruptionError,
    DuplicateKeyError,
    F,
    InvalidOperation,
    Migration,
    ReadOnlyError,
    SenoritaError,
    salvage,
)
from senorita._client import _catalog, _indexes, integrity
from senorita._client._maintenance import _SCRUB_PAGES, Maintenance
from senorita._client.integrity import _space_and_pages
from senorita._codec import encode_record
from senorita._keys import encode_key, tuple_key
from senorita.storage import Snapshot, WriteBatch

from ._clusters import (
    CATALOG,
    FREE,
    KINDS,
    LEAF,
    OVERFLOW,
    PAGE,
    RECORDS,
    Contents,
    contents,
    contents_of,
    create,
    damage,
    pages,
    wait_for,
)


def fill(cluster: senorita.Cluster, count: int = 400) -> None:
    people = cluster["app"]["people"]
    people.create_index("email", unique=True)
    people.create_index([("city", 1), ("age", -1)])
    people.create_index("tags")
    people.insert_many(
        [
            {
                "_id": i,
                "email": f"p{i}@example.com",
                "city": f"city {i % 7}",
                "age": i % 90,
                "tags": [f"t{i % 5}", f"t{i % 3}"] if i % 4 else None,
                "bio": "x" * (i % 300),
            }
            for i in range(count)
        ]
    )
    cluster["app"]["files"].insert_many(
        [{"_id": f"f{i}", "data": bytes([i]) * 9_000} for i in range(8)]
    )


def specs(cluster: senorita.Cluster) -> dict[str, _indexes.IndexSpec]:
    return {spec.name: spec for spec in cluster["app"]["people"]._specs()}


def write(cluster: senorita.Cluster, change: Any) -> None:
    """Write to the trees directly, past the collection."""

    def op(view: Snapshot, batch: WriteBatch) -> None:
        change(view, batch)

    cluster._auto._write(op)


# --- checking and repairing indexes ---------------------------------------------------------


def test_a_healthy_cluster(cluster: senorita.Cluster) -> None:
    assert cluster.check()["ok"]
    fill(cluster)
    people = cluster["app"]["people"]
    people.update_many({"age": 5}, {"$set": {"tags": ["new"]}})
    people.delete_many(F.age > 80)
    for deep in (False, True):
        result = cluster.check(deep)
        assert result["ok"] and result["problems"] == []
        assert result["trees"] == 6  # the catalog, two collections, three indexes
    assert cluster.repair().fixed == []


def test_an_index_that_disagrees_with_the_records(cluster: senorita.Cluster) -> None:
    fill(cluster)
    people = cluster["app"]["people"]
    want = contents(cluster)
    before = {name: spec.tree for name, spec in specs(cluster).items()}
    email = city = 0  # the trees of these indexes now: a repair builds an index in a new one

    def without_multikey(view: Snapshot, batch: WriteBatch) -> None:
        meta = _catalog.get_coll(view, "app", "people")
        assert meta is not None
        for index in meta["indexes"]:
            index["multikey"] = False
        _catalog.put_coll(batch, "app", "people", meta)

    def without_texts(view: Snapshot, batch: WriteBatch) -> None:
        lo = tuple_key("texts", email)
        [(note, _)] = view.scan(_catalog.CATALOG_TREE, lo, lo + b"\xff")
        batch.delete(_catalog.CATALOG_TREE, note)

    def one_lost(view: Snapshot, batch: WriteBatch) -> None:
        key, _ = next(iter(view.scan(email)))
        batch.delete(email, key)

    def one_too_many(view: Snapshot, batch: WriteBatch) -> None:
        batch.put(city, b"\x00", b"nobody")

    def another_record(view: Snapshot, batch: WriteBatch) -> None:
        rows = list(view.scan(email, limit=2))
        batch.put(email, rows[0][0], rows[1][1])

    for change, name, what in [
        (one_lost, "email_1", "it lacks an entry for a record"),
        (another_record, "email_1", "it lacks an entry for a record"),
        (one_too_many, "city_1_age_-1", "it has entries without a record"),
        (without_multikey, "tags_1", "it does not know that it has arrays"),
        (without_texts, "email_1", "it does not know that it has texts"),
    ]:
        email, city = (specs(cluster)[n].tree for n in ("email_1", "city_1_age_-1"))
        write(cluster, change)
        assert cluster.check()["ok"]  # every tree is fine by itself
        result = cluster.check(deep=True, strict=False)
        assert not result["ok"]
        assert [str(p) for p in result["problems"]] == [f"index {name} of app.people: {what}"]
        assert result["problems"][0].repairable
        with pytest.raises(CorruptionError, match="1 problems: index"):
            cluster.check(deep=True)
        assert not cluster.health()["read_only"]  # nothing stored is damaged
        report = cluster.repair()
        assert report.ok and report.fixed == result["problems"]
        assert cluster.check(deep=True)["ok"]
    assert contents(cluster) == want
    assert all(specs(cluster)[n].tree != before[n] for n in ("email_1", "city_1_age_-1", "tags_1"))
    assert people.find({"email": "p7@example.com"}).explain().winning_index == "email_1"
    with pytest.raises(DuplicateKeyError):
        people.insert_one({"email": "p7@example.com"})


def test_trees_without_an_owner(cluster: senorita.Cluster) -> None:
    fill(cluster)
    if cluster._core is None:
        pytest.skip("the memory engine does not list its trees")
    write(cluster, lambda view, batch: batch.put(99, b"k", b"v"))
    result = cluster.check(strict=False)
    assert [str(p) for p in result["problems"]] == [
        "tree 99: a tree that no collection or index uses"
    ]
    assert cluster.repair().ok
    assert cluster.check(deep=True)["ok"]


def test_an_index_that_cannot_be_built_again(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        people = cluster["app"]["people"]
        record = people.find_one({"_id": 7})
        assert record is not None
        raw = people._encode({**record, "_id": 1000})
        key = people._prepare({"_id": 1000}).key
        write(cluster, lambda view, batch: batch.put(RECORDS, key, raw))
        report = cluster.repair()
        assert not report.ok
        (problem,) = [p for p in report.left if p.kind == "index"]
        assert "it was dropped, because it cannot be built again" in problem.what
        assert "email_1" not in [i["name"] for i in people.list_indexes()]
        assert people.count() == 401
        # Now it is up to the user.
        people.delete_one({"_id": 1000})
        people.create_index("email", unique=True)
        assert cluster.check(deep=True)["ok"]


# --- damaged pages ----------------------------------------------------------------------------


def first(path: Path, tree: int, kind: int = LEAF) -> int:
    return next(page for page, found in pages(path).items() if found == (kind, tree))


def test_a_damaged_index(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
        want = contents(cluster)
        tree = specs(cluster)["city_1_age_-1"].tree
    damage(path, first(path, tree))
    with create(path) as cluster:
        people = cluster["app"]["people"]
        with pytest.raises(CorruptionError):
            people.find({"city": "city 0"}, hint="city_1_age_-1").to_list()
        # From now on, nothing is written...
        with pytest.raises(ReadOnlyError, match=r"read-only since .* \(damage\).*repair\(\)"):
            people.insert_one({"_id": -1})
        health = cluster.health()
        assert (health["status"], health["cause"]) == ("read-only", "damage")
        assert people.count() == 400  # ...but reading goes on
        result = cluster.check(deep=True, strict=False)
        assert {p.kind for p in result["problems"]} == {"index", "page"}
        # ...until it is repaired.
        report = cluster.repair()
        assert report.ok and len(report.fixed) == 2
        assert cluster.health()["status"] == "ok"
        assert contents(cluster) == want
        people.insert_one({"_id": -1, "city": "city 0"})
        assert people.find({"city": "city 0"}).explain().winning_index == "city_1_age_-1"
    assert "repaired 2 problems" in caplog.text or "the damage was repaired" in caplog.text
    want["app.people"][-1] = {"_id": -1, "city": "city 0"}
    assert contents_of(path) == want


@pytest.mark.parametrize("index", [False, True])
def test_a_damaged_free_list(tmp_path: Path, index: bool) -> None:
    """Building an index again needs free pages, before there is a new list of them."""
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
        cluster["app"]["gone"].insert_many([{"_id": i, "x": "y" * 900} for i in range(300)])
        cluster["app"]["gone"].drop()
        cluster._engine.vacuum()  # type: ignore[attr-defined]
        want = contents(cluster)
        tree = specs(cluster)["email_1"].tree
    free = [page for page, (kind, _) in pages(path).items() if kind == FREE]
    assert len(free) > 20
    # The list ends with one of these two, and begins with the other.
    damage(path, free[0])
    damage(path, free[-1])
    if index:
        damage(path, first(path, tree))
    with create(path) as cluster:
        result = cluster.check(deep=True, strict=False)
        found = {p.kind for p in result["problems"]}
        assert found == {"free space", "page"} | ({"index"} if index else set())
        assert cluster.repair().ok
        cluster["app"]["more"].insert_many([{"_id": i, "x": "y" * 900} for i in range(300)])
        want["app.more"] = {i: {"_id": i, "x": "y" * 900} for i in range(300)}
        assert contents(cluster) == want
    assert contents_of(path) == want


def test_damaged_records_cannot_be_repaired(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
    damage(path, first(path, RECORDS))
    with create(path) as cluster:
        report = cluster.repair()
        assert not report.ok
        assert "app.people" in {p.where for p in report.left}
        assert not any(p.repairable for p in report.left if p.where == "app.people")
        assert cluster.health()["read_only"]
        people = cluster["app"]["people"]
        with pytest.raises(ReadOnlyError):
            people.insert_one({"_id": 9999})
        cluster.resume_writes()  # by somebody who knows what they do
        people.insert_one({"_id": 9999, "email": "new@example.com"})
        assert people.find_one({"_id": 9999}) is not None
        people.drop()
        assert cluster.check()["ok"]


def test_a_damaged_catalog(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
    damage(path, first(path, CATALOG))
    with pytest.raises(CorruptionError) as caught:
        create(path)
    assert "senorita.salvage()" in " ".join(caught.value.__notes__)
    # The failed attempt did not leave the cluster locked.
    with pytest.raises(CorruptionError):
        create(path)


def salvaged_names(cluster: senorita.Cluster) -> dict[str, str]:
    """The name of each collection, by the one salvage gives it if the catalog
    is lost."""
    with cluster._snapshot() as view:
        return {
            f"salvaged.tree_{int(meta['tree'])}": f"{db}.{meta['name']}"
            for db in _catalog.list_dbs(view)
            for meta in _catalog.list_colls(view, db)
        }


def lost_records(got: Contents, want: Contents) -> int:
    """Whatever came back must be right. Returns how much did not."""
    for name, records in got.items():
        for key, record in records.items():
            assert want[name][key] == record
    return sum(len(r) for r in want.values()) - sum(len(r) for r in got.values())


def test_a_cluster_whose_log_was_deleted_says_so(tmp_path: Path) -> None:
    """There may have been commits in it, which would be gone without a word."""
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster, 200)
        want = contents(cluster)
    for name in (path / "wal").iterdir():
        name.unlink()
    with pytest.raises(CorruptionError, match="were deleted or damaged") as caught:
        create(path)
    assert any("senorita.salvage()" in note for note in caught.value.__notes__)
    report = salvage(path, tmp_path / "s")
    assert (report.lost, contents_of(tmp_path / "s")) == (0, want)


def test_any_damaged_page_can_be_dealt_with(tmp_path: Path) -> None:
    """Exit criterion 2: whatever page is damaged, ``repair()`` or ``salvage()``
    brings back every record that the damage did not touch."""
    good = tmp_path / "good"
    segment = 2**20  # copied for each page
    with create(good, wal_segment_size=segment) as cluster:
        fill(cluster, 200)
        want = contents(cluster)
        with cluster._snapshot() as view:
            meta = _catalog.get_coll(view, "app", "files")
            assert meta is not None
            files = int(meta["tree"])  # one leaf, and a chain of pages for each record
    for name in (good / "wal").iterdir():
        # The log still has a copy of everything, from before the checkpoint.
        # What lies there is not read any more: only the segment's header is.
        header = name.read_bytes()[:32]
        name.write_bytes(header + bytes(name.stat().st_size - len(header)))
    layout = pages(good)
    repaired = salvaged = 0
    for page in range(2, len(layout)):
        path, target = tmp_path / f"c{page}", tmp_path / f"s{page}"
        shutil.copytree(good, path)
        damage(path, page)
        try:
            with create(path, wal_segment_size=segment) as cluster:
                fixed = cluster.repair().ok
                if fixed:
                    assert contents(cluster) == want
        except CorruptionError:
            fixed = False
        if fixed:
            repaired += 1
        else:
            kind, tree = layout[page]
            report = salvage(path, target)
            salvaged += 1
            if tree == CATALOG and kind == LEAF:
                # Names may be lost, and which migrations were applied.
                assert any("do not run your program" in note for note in report.notes)
                assert sum(report.records.values()) == 208
            else:
                lost = lost_records(contents_of(target), want)
                told = any("app.people may be missing" in note for note in report.notes)
                assert told == (tree == RECORDS and kind == LEAF)
                assert sum(report.records.values()) == 208 - lost
                # What the page held: the records of a leaf of a collection, or
                # the one record that an overflow page is a part of.
                held = {RECORDS: 60, files: 8}.get(tree, 0) if kind == LEAF else 0
                assert lost <= held + (kind == OVERFLOW), (page, kind, tree, report)
                assert report.damaged_pages > 0
            shutil.rmtree(target)
        shutil.rmtree(path)
    assert repaired > 5 and salvaged > 5, (repaired, salvaged)


# --- salvaging --------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", list(KINDS))
def test_salvaging_a_healthy_cluster_brings_back_everything(
    tmp_path: Path, kind: str, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "c"
    with create(path, kind) as cluster:
        fill(cluster)
        cluster["other"].migrate([Migration(1, "a", lambda db: None), Migration(4, "b", print)])
        cluster["app"]["people"].set_expire_after(
            cluster["app"]["people"].create_index("seen", expire_after="1h"), "2h"
        )
        want = contents(cluster)
        indexes = cluster["app"]["people"].list_indexes()
        applied = cluster["other"].migrations()
    (path / "senorita.toml").write_text('[storage]\npage_size = "8KiB"\n', encoding="utf-8")
    before = {p.name: p.read_bytes() for p in path.rglob("*") if p.is_file()}
    report = salvage(path, tmp_path / "s", encryption=KINDS[kind][1])
    after = {p.name: p.read_bytes() for p in path.rglob("*") if p.is_file()}
    assert {k: v for k, v in after.items() if not k.startswith("LOCK")} == {
        k: v for k, v in before.items() if not k.startswith("LOCK")
    }
    assert (report.lost, report.damaged_pages, report.notes) == (0, 0, [])
    assert report.records == {"app.files": 8, "app.people": 400}
    assert "salvaged 408 records" in caplog.text
    assert contents_of(tmp_path / "s", kind) == want
    with create(tmp_path / "s", kind) as cluster:
        assert cluster["app"]["people"].list_indexes() == indexes
        assert cluster["other"].migrations() == applied
        assert cluster._engine.stats()["page_size"] == 8192  # type: ignore[attr-defined]


def test_what_is_only_in_the_log(tmp_path: Path) -> None:
    """As after a crash: the last changes did not reach the data file."""
    path = tmp_path / "c"
    # Small segments, so that the checkpoint deletes most of the log before it.
    with create(path, wal_segment_size="64KiB") as cluster:
        fill(cluster)
        cluster._engine.checkpoint()  # type: ignore[attr-defined]
        cluster["app"]["people"].update_many({}, {"$set": {"late": True}})
        cluster["app"]["people"].delete_one({"_id": 3})
        want = contents(cluster)
        names = salvaged_names(cluster)
        crashed = tmp_path / "crashed"
        shutil.copytree(path, crashed, ignore=shutil.ignore_patterns("LOCK*"))
    (crashed / "data.sdb").write_bytes(b"\xff" * 20 * PAGE)  # and that one is gone, too
    report = salvage(crashed, tmp_path / "s")
    # Pages that never changed since the checkpoint are lost, the catalog's
    # among them: what is left comes back without the name of its collection.
    got = {names.get(name, name): records for name, records in contents_of(tmp_path / "s").items()}
    assert lost_records(got, want) >= 0 and got
    assert report.damaged_pages > 0
    shutil.rmtree(tmp_path / "s")
    shutil.copyfile(path / "data.sdb", crashed / "data.sdb")
    report = salvage(crashed, tmp_path / "s")
    assert report.lost == 0
    assert contents_of(tmp_path / "s") == want


def test_collections_without_a_name(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
        want = contents(cluster)
    for file in (path / "wal").iterdir():
        file.unlink()
    for page, (_, tree) in pages(path).items():
        if tree == CATALOG:
            damage(path, page)
    report = salvage(path, tmp_path / "s")
    got = contents_of(tmp_path / "s")
    assert set(got) == set(report.records) and all(n.startswith("salvaged.tree_") for n in got)
    assert sorted(len(records) for records in got.values()) == [8, 400]
    assert list(want["app.people"].values()) in [list(records.values()) for records in got.values()]
    assert sum("the name of collection" in note for note in report.notes) == 2
    assert any("do not run your program" in note for note in report.notes)


def test_what_is_no_record_is_lost(tmp_path: Path) -> None:
    """Entries that can be read, but do not hold what they should."""
    path = tmp_path / "c"
    with create(path) as cluster:
        products = cluster["app"].create_collection("products", key="code")
        products.add([{"code": n, "twin": n} for n in range(5)])
        with cluster._snapshot() as view:
            tree = products._tree(view)
        good, other = encode_record({"code": 3, "twin": 3}), encode_record({"name": "c"})
        # The first ones are none, either.
        for key, raw in ((-2, b"nothing"), (-1, other), ("a", b"nothing"), ("b", good)):
            at = encode_key(key)
            write(cluster, lambda _, batch, at=at, raw=raw: batch.put(tree, at, raw))
    report = salvage(path, tmp_path / "s")
    assert (report.records, report.lost) == ({"app.products": 5}, 4)
    # Without its name, the key is told by the records.
    with create(path) as cluster:
        write(cluster, lambda _, batch: batch.delete(CATALOG, tuple_key("coll", "app", "products")))
    report = salvage(path, tmp_path / "t")
    name = f"tree_{tree}"
    assert (report.records, report.lost) == ({f"salvaged.{name}": 5}, 4)
    with create(tmp_path / "t") as cluster:
        found = cluster["salvaged"][name]
        assert found.get(3) == {"code": 3, "twin": 3}
        assert found.list_indexes()[0]["key"] == [("code", 1)]


def test_records_that_may_be_old(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The engine finds them (see ``salvage_tests.rs``), and the report names them."""
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
    real = integrity._core.Salvage
    doubtful = {encode_key(5), encode_key(250), encode_key("f3")}

    class Doubtful:
        def __init__(self, *args: Any) -> None:
            self._real = real(*args)
            self._tree = CATALOG

        def __getattr__(self, name: str) -> Any:
            return getattr(self._real, name)

        def start(self, tree: int) -> None:
            self._tree = tree
            self._real.start(tree)

        def rows(self, *most: int) -> Any:
            rows, lost, done, unsure = self._real.rows(*most)
            assert unsure == []
            keys = [key for key, _ in rows]
            old = keys[:2] if self._tree == CATALOG else [key for key in keys if key in doubtful]
            return rows, lost, done, old

    monkeypatch.setattr(integrity, "_core", SimpleNamespace(Salvage=Doubtful))
    report = salvage(path, tmp_path / "s")
    assert (report.unsure, report.lost) == (3, 0)
    notes = " ".join(report.notes)
    assert "2 records of app.people may be older than they were, or deleted since" in notes
    assert "_id: 5, 250" in notes and "_id: 'f3'" in notes
    assert "2 entries of the catalog may be older" in notes
    monkeypatch.undo()
    assert len(contents_of(tmp_path / "s")["app.people"]) == 400


def test_what_salvage_leaves_out_of_the_settings(tmp_path: Path) -> None:
    path, folder = tmp_path / "c", tmp_path / "backups"
    with create(path) as cluster:
        fill(cluster)
    # Of a cluster that makes its backups by itself: one of the half that is salvaged
    # so far would be the newest.
    (path / "senorita.toml").write_text(f"[backup]\nfolder = {str(folder)!r}\n", encoding="utf-8")
    report = salvage(path, tmp_path / "s", encryption="none")
    assert report.records == {"app.files": 8, "app.people": 400}
    assert not folder.exists()
    with senorita.open_cluster(tmp_path / "s", encryption="none"):  # but from now on
        wait_for(lambda: senorita.list_backups(folder))


def test_salvage_that_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)

    def fail(*_: Any) -> None:
        raise OSError("no more")

    monkeypatch.setattr("senorita._client.integrity._put_raw", fail)
    with pytest.raises(OSError, match="no more") as info:
        salvage(path, tmp_path / "s")
    assert info.value.__notes__ == [
        f"{tmp_path / 's'} holds only what was salvaged before this happened"
    ]


def test_salvage_refuses(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
        with pytest.raises(senorita.ClusterLockedError):
            salvage(path, tmp_path / "s")
    with pytest.raises(ConfigurationError, match="there is no cluster"):
        salvage(tmp_path / "nothing", tmp_path / "s")
    with pytest.raises(ConfigurationError, match="not an empty folder"):
        salvage(path, path)
    (tmp_path / "junk").mkdir()
    (tmp_path / "junk" / "data.sdb").write_bytes(b"junk" * 5000)
    with pytest.raises(SenoritaError):
        salvage(tmp_path / "junk", tmp_path / "s")
    with create(tmp_path / "e", "encrypted") as cluster:
        fill(cluster)
    for given in (None, "none"):
        with pytest.raises(senorita.EncryptionKeyError):
            salvage(tmp_path / "e", tmp_path / "s", encryption=given)
    with pytest.raises(ConfigurationError, match=r"a senorita\.Encryption, or 'none'"):
        salvage(tmp_path / "e", tmp_path / "s", encryption="keyring")
    assert not (tmp_path / "s").exists()


# --- in the background ------------------------------------------------------------------------


def test_scrubbing_finds_damage_that_nobody_reads(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
    damage(path, first(path, RECORDS))
    with create(path, scrub_interval="2s") as cluster:
        wait_for(lambda: cluster.health()["read_only"])
        assert cluster.health()["cause"] == "damage"
        assert cluster.metrics()["scrub"]["damaged"] >= 1


def test_checks_do_not_lose_their_place(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Several can be on their way through the file: two checks, and the upkeep."""
    path = tmp_path / "c"
    with create(path) as cluster:
        fill(cluster)
    damage(path, first(path, RECORDS))
    monkeypatch.setattr("senorita._client.integrity._PAGES", 3)
    with create(path, scrub_interval="inf") as cluster:
        core = cluster._core
        assert core is not None
        both = [_space_and_pages(core, True) for _ in range(2)]
        assert core.scrub(core.page_count() - 1, 5)[3] is None  # to the end
        found = [next(both[0]), *both[1], *both[0]]
        assert len(found) == 2 and {problem.kind for problem in found} == {"page"}


def test_scrubbing_begins_anywhere(tmp_path: Path) -> None:
    """A program that never runs for long would look at the same pages every time."""
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        starts = set()
        for _ in range(30):
            upkeep = Maintenance(cluster)
            upkeep._scrub(cluster)
            starts.add(upkeep._scrub_page)
        assert len(starts) > 5


def test_scrubbing_goes_around(tmp_path: Path) -> None:
    with create(tmp_path / "c", scrub_interval="1s") as cluster:
        fill(cluster)
        core = cluster._core
        assert core is not None
        core.checkpoint()  # what is not in the file yet cannot be checked
        pages = core.page_count()
        wait_for(lambda: cluster.metrics()["scrub"]["checked"] > 3 * pages)
        cluster._maintenance.stop()
        assert cluster._maintenance._scrub_page <= core.page_count()


def test_scrubbing_heals_what_is_still_in_memory(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "c"
    with create(path, scrub_interval="1s") as cluster:
        fill(cluster)
        cluster._engine.checkpoint()  # type: ignore[attr-defined]
        damage(path, first(path, RECORDS))
        wait_for(lambda: cluster.metrics()["scrub"]["healed"])
        assert not cluster.health()["read_only"]
        assert "written again from memory" in caplog.text
        assert cluster.check(deep=True)["ok"]


def test_scrubbing_takes_its_time(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:  # every 7 days
        fill(cluster)
        time.sleep(1.2)
        assert cluster.metrics()["scrub"]["checked"] <= 1
    with create(tmp_path / "c", scrub_interval="inf") as cluster:
        time.sleep(0.7)
        assert cluster.metrics()["scrub"]["checked"] == 0


def test_scrubbing_after_a_long_sleep(tmp_path: Path) -> None:
    """As when the lid of a computer was closed: it does not catch up on all of it."""
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        upkeep = Maintenance(cluster)
        upkeep._scrub(cluster)
        assert upkeep._scrubbed_at is not None
        upkeep._scrubbed_at -= 365 * 86400
        upkeep._scrub(cluster)
        assert upkeep._pages_due <= _SCRUB_PAGES


def test_repairs_are_logged(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="senorita")
    with create(tmp_path / "c") as cluster:
        fill(cluster)
        email = specs(cluster)["email_1"].tree
        write(cluster, lambda view, batch: batch.drop_tree(email))
        cluster.repair()
    (record,) = [r for r in caplog.records if r.senorita["event"] == "repair"]  # type: ignore[attr-defined]
    assert record.senorita["fixed"] == [  # type: ignore[attr-defined]
        "index email_1 of app.people: it lacks an entry for a record"
    ]


def test_memory_and_closed_clusters(tmp_path: Path) -> None:
    with senorita.open_cluster() as memory:
        fill(memory)
        assert memory.check(deep=True)["ok"] and memory.repair().ok
        memory.resume_writes()
        assert memory.health()["status"] == "ok"
    for call in (memory.check, memory.repair, memory.health, memory.resume_writes):
        with pytest.raises(InvalidOperation, match="closed"):
            call()
