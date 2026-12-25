"""``senorita.db``, ``senorita.open()`` and the setup file (M7 design, step 7b)."""

from __future__ import annotations

import contextlib
import copy
import datetime as dt
import logging
import os
import pickle
import re
import subprocess
import sys
import textwrap
import threading
import tomllib
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from hypothesis import event, given
from hypothesis import strategies as st

import senorita
import senorita.__main__
from senorita import (
    AlreadyExistsError,
    ClusterLockedError,
    CollectionNotFound,
    ConfigurationError,
    DuplicateKeyError,
    InvalidOperation,
    UnencryptedClusterWarning,
    ValidationError,
)
from senorita._client import _setup
from senorita._client.main import MainDatabase, _to_close

#: Small and quick, and no warning that it is not encrypted.
QUICK = (
    '[storage]\npage_size = 4096\ncache_size = "8MiB"\n'
    '[durability]\nwal_segment_size = "1MiB"\n'
    '[security]\nencryption = "none"\n'
)


class Program:
    """A folder with a program in it, which is also the working directory."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.db = MainDatabase()

    def says(self, text: str, *, quick: bool = True) -> None:
        """What the setup file says from now on, as at the next start."""
        self.db.close()
        (self.folder / "senorita.toml").write_text(
            textwrap.dedent(text) + (QUICK if quick else ""), encoding="utf-8"
        )

    def indexes(self, name: str = "products") -> dict[str, dict[str, Any]]:
        return {index["name"]: index for index in self.db[name].list_indexes()[1:]}


@pytest.fixture
def program(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Program]:
    for name in list(os.environ):
        if name.startswith("SENORITA_") and name != "SENORITA_MASTER_KEY":
            monkeypatch.delenv(name)
    folder = tmp_path / "program"
    folder.mkdir()
    monkeypatch.chdir(folder)
    made = Program(folder)
    yield made
    made.db.close()


def key_of(collection: senorita.Collection) -> str:
    return collection.list_indexes()[0]["key"][0][0]


def run(folder: Path, code: str, *args: str) -> subprocess.CompletedProcess[str]:
    """Run ``code`` as a program in ``folder``."""
    file = folder / "program.py"
    file.write_text(textwrap.dedent(code), encoding="utf-8")
    return subprocess.run(
        [sys.executable, str(file), *args], cwd=folder, capture_output=True, text=True, timeout=60
    )


# --- senorita.db --------------------------------------------------------------------------


def test_db_opens_at_its_first_use(program: Program) -> None:
    program.says("")
    db = program.db
    assert "products" not in dir(db)
    products = db.products  # a handle, for now
    assert repr(db) == "<Database of the setup file, not open yet>"
    assert {"stats", "close", "list_collections"} <= set(dir(db))
    assert not (program.folder / "data").exists()

    products.add(name="Desk lamp", price=35)
    assert (program.folder / "data" / "data.sdb").is_file()
    assert repr(db) == "<Database 'main'>"
    db["visits"].add(page="/")
    assert "visits" in dir(db)
    assert (db.name, db.cluster.closed) == ("main", False)


def test_db_opens_again_after_it_was_closed(program: Program) -> None:
    program.says("")
    db, products = program.db, program.db.products
    db.close()  # there was nothing to close
    products.add(name="Desk lamp")
    first = db.cluster
    db.close()
    db.close()
    assert first.closed
    assert repr(db) == "<Database of the setup file, not open yet>"
    assert products.where(name="Desk lamp").count() == 1  # the old handle works as well
    assert db.cluster is not first


def test_db_in_a_with_block(program: Program) -> None:
    program.says("")
    with program.db as db:
        assert db is program.db
        db.products.add(name="Desk lamp")
        cluster = db.cluster
    assert cluster.closed


def test_there_is_one_db(program: Program) -> None:
    from senorita import db

    assert copy.copy(db) is db
    assert copy.deepcopy({"db": db})["db"] is db
    assert pickle.loads(pickle.dumps(db)) is db
    assert (db == db, db == program.db, len({db, db})) == (True, False, 1)
    assert not hasattr(db, "__wrapped__")
    assert "not open yet" in repr(db)  # nothing of this opened it


def test_db_without_a_setup_file(program: Program, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SENORITA_SECURITY__ENCRYPTION", "none")
    program.db.products.add(name="Desk lamp")
    assert program.db.cluster._engine.path == program.folder / "data"  # type: ignore[attr-defined]


def test_db_is_not_encrypted_unless_asked(program: Program) -> None:
    with pytest.warns(UnencryptedClusterWarning, match='encryption = "none" under') as caught:
        program.db.products.add(name="Desk lamp")
    assert caught[0].filename == __file__  # the line of the program that opened it
    program.says('[database]\nfolder = "secret"\n[security]\nkey_provider = "env"\n', quick=False)
    program.db.products.add(name="Desk lamp")
    assert program.db.cluster.encryption.status()["enabled"]


def test_threads_open_db_once(program: Program) -> None:
    program.says("[collections.products]\nkey = 'name'\nindex = 'price'\n")
    start = threading.Barrier(8)
    clusters: list[senorita.Cluster] = []

    def work(number: int) -> None:
        start.wait()
        program.db.products.add(name=f"Lamp {number}", price=number)
        clusters.append(program.db.cluster)

    threads = [threading.Thread(target=work, args=(n,)) for n in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(clusters) == 8
    assert len(set(map(id, clusters))) == 1
    assert program.db.products.count() == 8


def test_db_is_closed_when_the_program_ends(tmp_path: Path) -> None:
    code = """
        import logging, sys
        logging.basicConfig(level="INFO", format="%(message)s")
        from senorita import db

        def main():
            db.visits.add(page="/")
            print(db.visits.count())
            if len(sys.argv) > 1:
                raise RuntimeError(sys.argv[1])

        main()
    """
    (tmp_path / "senorita.toml").write_text(QUICK, encoding="utf-8")
    first, second, third = run(tmp_path, code), run(tmp_path, code, "a bug"), run(tmp_path, code)
    assert (first.returncode, second.returncode, third.returncode) == (0, 1, 0), first.stderr
    assert "RuntimeError: a bug" in second.stderr
    assert [r.stdout.strip() for r in (first, second, third)] == ["1", "2", "3"]
    for result in (first, second, third):
        assert "recovering" not in result.stderr  # nothing was left in the log
    assert "opened the cluster" in third.stderr


# --- finding the setup file ---------------------------------------------------------------


@pytest.fixture
def main_file(monkeypatch: pytest.MonkeyPatch) -> Callable[[Path | None], None]:
    """Sets the file of the running program."""

    def set_it(file: Path | None) -> None:
        if file is None:
            monkeypatch.delattr(sys.modules["__main__"], "__file__", raising=False)
        else:
            monkeypatch.setattr(sys.modules["__main__"], "__file__", str(file), raising=False)

    return set_it


def test_where_the_setup_file_is_looked_for(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, main_file: Callable[[Path | None], None]
) -> None:
    places = {name: tmp_path / name for name in ("named", "working", "beside")}
    for folder in places.values():
        folder.mkdir()
        (folder / "senorita.toml").write_text(QUICK, encoding="utf-8")
    (tmp_path / "senorita.toml").write_text(QUICK, encoding="utf-8")  # above: never used
    main_file(places["beside"] / "program.py")
    monkeypatch.chdir(places["working"])
    monkeypatch.setenv("SENORITA_CONFIG", str(places["named"] / "senorita.toml"))

    assert _setup.find() == places["named"] / "senorita.toml"
    monkeypatch.setenv("SENORITA_CONFIG", "../named/senorita.toml")
    found = _setup.find()
    assert found is not None
    assert found.is_absolute()
    assert found.samefile(places["named"] / "senorita.toml")
    monkeypatch.setenv("SENORITA_CONFIG", "missing.toml")
    with pytest.raises(ConfigurationError, match=r"SENORITA_CONFIG names .*missing\.toml"):
        _setup.find()
    monkeypatch.delenv("SENORITA_CONFIG")
    assert _setup.find() == places["working"] / "senorita.toml"
    (places["working"] / "senorita.toml").unlink()
    assert _setup.find() == places["beside"] / "senorita.toml"
    (places["beside"] / "senorita.toml").unlink()
    assert _setup.find() is None


def test_the_folder_of_the_program(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, main_file: Callable[[Path | None], None]
) -> None:
    working, beside = tmp_path / "working", tmp_path / "beside"
    working.mkdir()
    beside.mkdir()
    monkeypatch.chdir(working)
    main_file(beside / "program.py")
    assert _setup.program_folder() == beside.resolve()
    (beside / "program.pyz").touch()
    main_file(beside / "program.pyz" / "__main__.py")  # Python runs programs in a zip file
    assert _setup.program_folder() == beside.resolve()
    main_file(None)  # a prompt
    assert _setup.program_folder() == working
    for tool in ("Scripts/uvicorn.exe/__main__.py", "Lib/site-packages/uvicorn/__main__.py"):
        main_file(Path(sys.prefix, tool))
        assert _setup.program_folder() == working
    monkeypatch.setattr(sys, "frozen", True, raising=False)  # packed as an .exe
    monkeypatch.setattr(sys, "executable", str(beside / "shop.exe"))
    assert _setup.program_folder() == beside.resolve()


def test_a_program_started_from_elsewhere(tmp_path: Path) -> None:
    code = "from senorita import db\ndb.visits.add(page='/')\nprint(db.cluster._engine.path)"
    program, elsewhere = tmp_path / "program", tmp_path / "elsewhere"
    program.mkdir()
    elsewhere.mkdir()
    (program / "main.py").write_text(code, encoding="utf-8")
    env = {**os.environ, "SENORITA_SECURITY__ENCRYPTION": "none"}
    done = subprocess.run(
        [sys.executable, str(program / "main.py")],
        cwd=elsewhere,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
    assert Path(done.stdout.strip()) == program.resolve() / "data"
    assert list(elsewhere.iterdir()) == []


def test_a_setup_file_in_the_folder(program: Program, monkeypatch: pytest.MonkeyPatch) -> None:
    data = program.folder / "data"
    data.mkdir()
    (data / "senorita.toml").write_text(
        QUICK + "[collections.products]\nkey = 'name'\n", encoding="utf-8"
    )
    program.db.products.add(name="Desk lamp")
    assert key_of(program.db.products) == "name"
    assert program.db.cluster.config.page_size == 4096

    program.says("")
    with pytest.warns(UserWarning, match="there are two setup files") as caught:
        program.db.products.add(name="Mug")
    assert caught[0].filename == __file__
    assert str(data / "senorita.toml") in str(caught[0].message)

    program.db.close()  # the same file, found in two ways
    (data / "senorita.toml").write_text(QUICK + "[database]\nfolder = '.'\n", encoding="utf-8")
    monkeypatch.setenv("SENORITA_CONFIG", str(data / "senorita.toml"))
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert program.db.products.count() == 2


# --- [database] ---------------------------------------------------------------------------


def test_the_folder_is_relative_to_the_file(
    program: Program, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    program.says('[database]\nfolder = "../elsewhere/shop"\nname = "shop"\n')
    monkeypatch.setenv("SENORITA_CONFIG", str(program.folder / "senorita.toml"))
    monkeypatch.chdir(tmp_path)
    program.db.products.add(name="Desk lamp")
    assert (tmp_path / "elsewhere" / "shop" / "data.sdb").is_file()
    assert program.db.name == "shop"

    program.db.close()
    program.db = MainDatabase()
    program.says(f"[database]\nfolder = '{tmp_path / 'absolute'}'\n")
    program.db.products.add(name="Desk lamp")
    assert (tmp_path / "absolute" / "data.sdb").is_file()

    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    program.says('[database]\nfolder = "~/at home"\n')
    program.db.products.add(name="Desk lamp")
    assert (tmp_path / "at home" / "data.sdb").is_file()


def test_other_paths_are_relative_to_the_file(
    program: Program, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    program.says('[backup]\nwal_archive = "archive"\n')
    monkeypatch.setenv("SENORITA_CONFIG", str(program.folder / "senorita.toml"))
    monkeypatch.chdir(tmp_path)
    assert program.db.cluster.config.wal_archive == str(program.folder / "archive")


def test_db_in_memory(program: Program, monkeypatch: pytest.MonkeyPatch) -> None:
    program.says('[database]\nfolder = ":memory:"\n[collections.products]\nkey = "name"\n')
    program.db.products.add(name="Desk lamp")
    assert key_of(program.db.products) == "name"
    program.db.close()  # as a test does at its end
    assert program.db.products.count() == 0
    program.says("")
    monkeypatch.setenv("SENORITA_DATABASE__FOLDER", ":memory:")
    program.db.products.add(name="Desk lamp")
    assert [path.name for path in program.folder.iterdir()] == ["senorita.toml"]


def test_the_environment_goes_before_the_file(
    program: Program, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    program.says('[database]\nfolder = "data"\nname = "shop"\ncreate = false\n')
    monkeypatch.setenv("SENORITA_DATABASE__FOLDER", "other")  # from the working directory
    monkeypatch.setenv("SENORITA_DATABASE__NAME", "test")
    monkeypatch.setenv("SENORITA_DATABASE__CREATE", "True")
    monkeypatch.setenv("SENORITA_STORAGE__CACHE_SIZE", "9MiB")
    monkeypatch.setenv("SENORITA_CONFIG", str(program.folder / "senorita.toml"))
    monkeypatch.chdir(tmp_path)
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # these are known names
        program.db.products.add(name="Desk lamp")
    assert (tmp_path / "other" / "data.sdb").is_file()
    assert program.db.name == "test"
    assert program.db.cluster.config.cache_size == 9 * 2**20
    program.db.close()
    monkeypatch.setenv("SENORITA_DATABASE__CREATE", "perhaps")
    with pytest.raises(ConfigurationError, match="SENORITA_DATABASE__CREATE: create must be true"):
        program.db.products.count()


def test_a_mistake_is_looked_for_where_it_is(
    program: Program, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In the file, although the environment says something else, and the other way
    round."""
    monkeypatch.setenv("SENORITA_DATABASE__FOLDER", ":memory:")
    for line in ("create = 'no'", "name = 'a/b'", "name = 5"):
        program.says(f"[database]\n{line}\n")
        with pytest.raises(ConfigurationError, match=r"senorita.toml: \[database\]: "):
            program.db.products.count()
    program.says("[database]\nfolder = 5\n")
    assert program.db.products.count() == 0  # what the environment says goes before it
    program.db.close()
    monkeypatch.setenv("SENORITA_DATABASE__NAME", "a/b")
    with pytest.raises(ConfigurationError, match=r"^SENORITA_DATABASE__NAME: "):
        program.db.products.count()


def test_the_home_folder(program: Program, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home = tmp_path / "home"
    monkeypatch.setenv("USERPROFILE", str(home))
    program.says("")
    monkeypatch.setenv("SENORITA_DATABASE__FOLDER", "~/shop")
    monkeypatch.setenv("SENORITA_BACKUP__WAL_ARCHIVE", "~/log")
    program.db.products.add(name="Desk lamp")
    assert (home / "shop" / "data.sdb").is_file()
    assert program.db.cluster.config.wal_archive == str(home / "log")
    program.db.close()
    (home / "senorita.toml").write_text(f"[database]\nfolder = 'other'\n{QUICK}", "utf-8")
    monkeypatch.delenv("SENORITA_DATABASE__FOLDER")
    monkeypatch.setenv("SENORITA_CONFIG", "~/senorita.toml")
    program.db.products.add(name="Desk lamp")
    assert (home / "other" / "data.sdb").is_file()


def test_a_program_without_a_home_folder(
    program: Program, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Some services run like that."""
    program.says("")
    code = """
        from senorita import db
        db.products.add(name="Desk lamp")
        print(db.products.count())
    """
    for name in ("USERPROFILE", "HOMEDRIVE", "HOMEPATH", "HOME"):
        monkeypatch.delenv(name, raising=False)
    done = run(program.folder, code)
    assert (done.stdout, done.returncode) == ("1\n", 0), done.stderr
    for name, value in (
        ("SENORITA_CONFIG", "~/senorita.toml"),
        ("SENORITA_DATABASE__FOLDER", "~/data"),
        ("SENORITA_BACKUP__FOLDER", "~/backups"),
    ):
        monkeypatch.setenv(name, value)
        with pytest.raises(ConfigurationError, match=f"^{name}: ~/.* without a home folder"):
            program.db.products.count()
        monkeypatch.delenv(name)
    program.says("[database]\nfolder = '~/data'\n")
    with pytest.raises(ConfigurationError, match=r"\[database\]: ~/data .* without a home folder"):
        program.db.products.count()


def test_a_missing_folder_can_be_an_error(program: Program) -> None:
    program.says("[database]\ncreate = false\n")
    with pytest.raises(ConfigurationError, match=r"there is no database in .*data, and create = f"):
        program.db.products.count()
    assert not (program.folder / "data").exists()
    program.says("")
    program.db.products.add(name="Desk lamp")
    program.says("[database]\ncreate = false\n")
    assert program.db.products.count() == 1


def test_the_name_stays_while_the_program_runs(program: Program) -> None:
    program.says('[database]\nname = "shop"\n')
    program.db.products.add(name="Desk lamp")
    program.says('[database]\nname = "store"\n')
    with pytest.raises(ConfigurationError, match="cannot change while the program runs"):
        program.db.products.count()


def test_after_a_failure_the_next_use_tries_again(program: Program) -> None:
    program.says("[collections.products]\nunique = ['']\n")
    for _ in range(2):
        with pytest.raises(ConfigurationError, match=r"\[collections.products\]: unique"):
            program.db.products.count()
    program.says("[collections.products]\nkey = 'name'\n")
    program.db.products.add([{"name": "Desk lamp", "code": 1}, {"name": "Mug", "code": 1}])
    program.says("[collections.products]\nunique = ['code']\n")
    for _ in range(2):  # the folder is free again each time
        with pytest.raises(DuplicateKeyError):
            program.db.products.count()
    program.says("")
    assert program.db.products.count() == 2


# --- [collections] ------------------------------------------------------------------------


def test_collections_are_made_as_the_file_says(program: Program) -> None:
    program.says("""\
        [collections.products]
        key = "name"
        index = ["price", ["city", "-age"], "-rating", "size.width"]
        unique = ["code"]

        [collections.sessions]
        index = "user"
        expire = { last_seen = "30m", login.at = "1d", day = 60 }

        [collections.visits]
    """)
    db = program.db
    assert db.list_collections() == ["products", "sessions", "visits"]
    keys = {name: key_of(db[name]) for name in db.list_collections()}
    assert keys == {"products": "name", "sessions": "id", "visits": "id"}
    described = [(i["key"], i["unique"], i.get("expire_after")) for i in program.indexes().values()]
    assert described == [
        ([("price", 1)], False, None),
        ([("city", 1), ("age", -1)], False, None),
        ([("rating", -1)], False, None),
        ([("size.width", 1)], False, None),
        ([("code", 1)], True, None),
    ]
    sessions = [
        (i["key"], i["unique"], i.get("expire_after")) for i in program.indexes("sessions").values()
    ]
    assert sessions == [
        ([("user", 1)], False, None),
        ([("last_seen", 1)], False, 1800),
        ([("login.at", 1)], False, 86400),
        ([("day", 1)], False, 60),
    ]
    assert program.indexes("visits") == {}
    # At the next start, all of it is there.
    trees = {s.name: s.tree for s in db.products._specs()}
    program.db.close()
    assert {s.name: s.tree for s in program.db.products._specs()} == trees


def test_an_index_on_the_key_is_there_already(program: Program) -> None:
    program.says("[collections.products]\nkey = 'name'\nindex = ['name']\nunique = ['name']\n")
    program.db.products.add(name="Desk lamp")
    assert program.indexes() == {}


def test_an_index_can_expire_and_be_unique(program: Program) -> None:
    program.says("[collections.codes]\nunique = 'until'\nexpire = { until = '5m' }\n")
    (index,) = program.indexes("codes").values()
    assert (index["unique"], index["expire_after"]) == (True, 300)


def test_an_index_that_the_program_made_stays_as_it_is(program: Program) -> None:
    program.says("")
    products = program.db.products
    products.create_index("price", unique=True, name="mine")
    products.create_index("until", expire_after=60)
    products.create_index("size")
    program.says("[collections.products]\nindex = ['price', 'until', 'size']\n")
    assert [
        (name, i["unique"], i.get("expire_after")) for name, i in program.indexes().items()
    ] == [("mine", True, None), ("until_1", False, 60), ("size_1", False, None)]
    program.says("[collections.products]\n")
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # the file never asked for them
        assert len(program.indexes()) == 3
    assert [f for f in program.db.cluster.doctor() if "setup file" in f.message] == []


def test_an_index_becomes_unique_and_back(program: Program) -> None:
    program.says("[collections.products]\nkey = 'name'\nindex = ['code']\n")
    program.db.products.add([{"name": "Desk lamp", "code": 1}, {"name": "Mug", "code": 2}])
    program.says("[collections.products]\nunique = ['code']\n")
    assert program.indexes()["code_1"]["unique"]
    with pytest.raises(DuplicateKeyError):
        program.db.products.add(name="Poster", code=1)
    program.db.products.add([{"name": "Chalk"}, {"name": "Sponge"}])  # they have none
    program.says("[collections.products]\nindex = ['code']\n")
    assert not program.indexes()["code_1"]["unique"]
    program.db.products.add(name="Poster", code=1)

    program.says("[collections.products]\nunique = ['code']\n")
    with pytest.raises(DuplicateKeyError) as caught:
        program.db.products.count()
    (note,) = caught.value.__notes__
    assert note == (
        f"The setup file asks for it: {program.folder / 'senorita.toml'}, [collections.products]"
    )
    program.says("[collections.products]\n")
    assert not program.indexes()["code_1"]["unique"]  # it is as before


def test_an_index_that_cannot_become_unique_still_expires(program: Program) -> None:
    program.says("")
    program.db.sessions.create_index("until", expire_after=60)
    late = dt.datetime.now(dt.UTC) + dt.timedelta(days=1)
    program.db.sessions.add([{"until": late}, {"until": late}])
    program.says("[collections.sessions]\nunique = ['until']\n")
    with pytest.raises(DuplicateKeyError):
        program.db.sessions.count()
    program.says("")
    index = program.indexes("sessions")["until_1"]
    assert not index["unique"] and index["expire_after"] == 60


def test_an_index_that_becomes_unique_still_expires(program: Program) -> None:
    """Unless it was the file that said when."""
    program.says("")
    program.db.sessions.create_index("until", expire_after=60)
    program.says("[collections.sessions]\nunique = ['until']\n")
    index = program.indexes("sessions")["until_1"]
    assert index["unique"] and index["expire_after"] == 60
    program.says("[collections.sessions]\nexpire = { until = '2m' }\n")
    index = program.indexes("sessions")["until_1"]
    assert not index["unique"] and index["expire_after"] == 120
    program.says("[collections.sessions]\nunique = ['until']\n")
    index = program.indexes("sessions")["until_1"]
    assert index["unique"] and "expire_after" not in index


def test_when_records_expire_can_change(program: Program) -> None:
    program.says("[collections.sessions]\nexpire = { seen = '30m' }\n")
    long_ago = dt.datetime(2020, 1, 1, tzinfo=dt.UTC)
    program.db.sessions.add(seen=dt.datetime.now(dt.UTC))
    tree = program.db.sessions._specs()[0].tree
    program.says("[collections.sessions]\nexpire = { seen = '1h' }\n")
    assert program.indexes("sessions")["seen_1"]["expire_after"] == 3600
    program.says("[collections.sessions]\nindex = ['seen']\n")
    assert "expire_after" not in program.indexes("sessions")["seen_1"]
    program.says("[collections.sessions]\nexpire = { seen = '2h' }\n")
    assert program.indexes("sessions")["seen_1"]["expire_after"] == 7200
    program.says("[collections.sessions]\n")  # nothing expires that the file does not name
    assert "expire_after" not in program.indexes("sessions")["seen_1"]
    program.db.sessions.add(seen=long_ago)
    assert program.db.sessions.count() == 2
    assert program.db.sessions._specs()[0].tree == tree  # it was never built again


def test_what_the_file_no_longer_names_stays(
    program: Program, caplog: pytest.LogCaptureFixture
) -> None:
    program.says("""\
        [collections.products]
        index = ["price"]
        unique = ["code"]
        expire = { until = "1h" }
    """)
    program.db.products.add(name="Desk lamp", price=35, code=1)
    program.says("[collections.visits]\n")
    caplog.set_level(logging.INFO, "senorita")
    with pytest.warns(UserWarning, match="no longer says that 'code' is unique") as caught:
        names = list(program.indexes())
    assert names == ["price_1", "code_1", "until_1"]
    assert len(caught) == 1
    assert caught[0].filename == __file__
    assert "records of products no longer expire" in caplog.text
    advice = [f for f in program.db.cluster.doctor() if "setup file" in f.message]
    assert [(f.level, f.topic) for f in advice] == [("advice", "indexes")] * 3
    for finding in advice:  # each says what to do
        exec(finding.message.rpartition(": ")[2], {"db": program.db})
    assert program.indexes() == {}
    assert [f for f in program.db.cluster.doctor() if "setup file" in f.message] == []


def test_a_file_without_collections_says_nothing_about_them(program: Program) -> None:
    program.says("[collections.products]\nunique = ['code']\nexpire = { until = '1h' }\n")
    program.db.products.add(name="Desk lamp", code=1)
    program.says("")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert program.indexes()["until_1"]["expire_after"] == 3600
    assert [f for f in program.db.cluster.doctor() if "setup file" in f.message] == []


def test_a_key_never_changes(program: Program) -> None:
    program.says("")
    program.db.products.add([{"name": "Desk lamp", "price": 35}, {"name": "Mug", "price": 8}])
    program.says("[collections.products]\nindex = ['price']\n")
    program.db.products.count()  # the file says nothing about the key
    program.says("[collections.products]\nkey = 'name'\nindex = ['price']\n")
    with pytest.raises(ConfigurationError, match="a key never changes") as caught:
        program.db.products.count()
    message = str(caught.value)
    assert "key = 'name', but products has the key 'id'" in message
    # The way out that it describes works, with the line taken out of the file.
    program.says("[collections.products]\nindex = ['price']\n")
    exec(textwrap.dedent(message.partition("put it back:\n")[2]), {"db": program.db})
    program.says("[collections.products]\nkey = 'name'\nindex = ['price']\n")
    assert program.db.products.get("Desk lamp").price == 35
    assert list(program.indexes()) == ["price_1"]
    assert program.db.list_collections() == ["products"]


def test_a_mistake_in_the_name_of_a_collection(program: Program) -> None:
    program.says("[collections.products]\nkey = 'name'\n[collections.orders]\n")
    db = program.db
    use: list[Callable[[Any], Any]] = [
        lambda items: items.add(name="Desk lamp"),
        lambda items: items.where(t"price < 5").first(),
        lambda items: items.get("Desk lamp"),
        lambda items: items.count(),
        lambda items: items.insert_one({"name": "Desk lamp"}),
        lambda items: items.find_one(),
        lambda items: items.where(name="Desk lamp").update(price=5),
        lambda items: items.all().delete(),
    ]
    for action in use:
        with pytest.raises(CollectionNotFound, match=r"'prodcuts'. Did you mean 'products'\?"):
            action(db.prodcuts)
    with pytest.raises(CollectionNotFound, match=r"\[collections.order\]"):
        db.order.count()
    db.visits.add(page="/")  # like none in the file
    assert db.customers.count() == 0
    db.create_collection("order")  # on purpose
    db.order.add(name="A")
    assert db.order.count() == 1
    assert db.list_collections() == ["order", "orders", "products", "visits"]


def test_a_collection_of_the_file_that_was_dropped(program: Program) -> None:
    """Its name is no mistake, however much it looks like another one."""
    program.says("[collections.order]\n[collections.orders]\n")
    program.db.drop_collection("order")
    assert program.db.order.count() == 0
    with pytest.raises(CollectionNotFound, match="Did you mean"):
        program.db.oders.count()


def test_names_that_come_from_outside(program: Program, monkeypatch: pytest.MonkeyPatch) -> None:
    """A program may look into ``db[name]`` for every name that somebody sends."""
    monkeypatch.setattr(_setup, "_LOOKED_FOR", 10)
    program.says("[collections.products]\n")
    for number in range(100):
        assert program.db[f"x{number}"].count() == 0
    setup = program.db.cluster._setup
    assert setup is not None and len(setup._meant) <= 10
    with pytest.raises(CollectionNotFound, match="Did you mean 'products'"):
        program.db.product.count()


def test_a_mistake_without_a_list_of_collections(program: Program) -> None:
    program.says("")
    program.db.products.add(name="Desk lamp")
    assert program.db.prodcuts.count() == 0


# --- one file after the other -------------------------------------------------------------

Lines = dict[str, Any]
some_fields = st.sampled_from([("a",), ("-a",), ("b",), ("a.b",), ("a", "b"), ("b", "-a")])
some_lines = st.fixed_dictionaries(
    {},
    optional={
        "key": st.sampled_from(["id", "a"]),
        "index": st.lists(some_fields.map(list), max_size=3),
        "unique": st.lists(some_fields.map(list), max_size=2),
        "expire": st.dictionaries(
            st.sampled_from(["a", "b", "at"]), st.sampled_from([60, 3600]), max_size=2
        ),
    },
)
some_values = st.sampled_from([1, 2, "x", None, [1, 2], [], {"b": 1}])
some_records = st.lists(
    st.fixed_dictionaries({"a": st.integers(1, 99)}, optional={"b": some_values}), max_size=4
)


@given(st.lists(st.tuples(some_lines, some_records), min_size=1, max_size=5))
def test_one_setup_file_after_the_other(starts: list[tuple[Lines, list[dict[str, Any]]]]) -> None:
    """Each start of the program has another file, and adds records. What the file
    asks for is there afterwards, or an error says why not, and nothing is lost."""
    cluster = senorita.open_cluster()
    products = cluster["main"]["products"]
    for lines, records in starts:
        before = {spec.fields: spec for spec in products._specs()}
        wanted = _setup._collection("the file", "products", lines)
        setup = _setup.Setup(Path("the file"), collections={"products": wanted})
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # of indexes that stay unique
            try:
                _setup.apply(setup, cluster)
            except (ConfigurationError, DuplicateKeyError, ValidationError) as error:
                event(type(error).__name__)
                done = False
            else:
                event("applied")
                done = True
        after = {spec.fields: spec for spec in products._specs()}
        assert before.keys() <= after.keys()
        assert all(spec.ready for spec in after.values())
        for line in wanted.indexes if done else ():
            if line.fields == ((key_of(products), 1),):
                continue  # the key has one of its own
            spec = after[line.fields]
            assert spec.setup
            assert (spec.unique, spec.expire_after) == (line.unique, line.expire_after)
        asked = {line.fields for line in wanted.indexes}
        for fields in (after.keys() - asked) if done else ():
            assert after[fields].unique == before[fields].unique
            assert after[fields].expire_after is None
        for record in records:
            with contextlib.suppress(DuplicateKeyError, ValidationError):
                products.add(record)
        assert cluster.check(deep=True)["ok"]


# --- mistakes in the file -----------------------------------------------------------------

MISTAKES = [
    ("[database]\nfodler = 'x'", r"\[database\]: unknown word 'fodler'. Did you mean folder\?"),
    ("[database]\npath = 'x'", r"unknown word 'path'. There are folder, name and create"),
    ("[database]\nfolder = 5", r"\[database\]: folder must be a text, such as folder = "),
    ("[database]\nfolder = ''", r"\[database\]: folder must be a text"),
    ("[database]\nname = ['shop']", r"\[database\]: name must be a text"),
    ("[database]\nname = 'a/b'", r"\[database\]: .*name"),
    ("[database]\ncreate = 'no'", r"\[database\]: create must be true or false"),
    ("[databse]\nfolder = 'x'", r"unknown section 'databse'. Did you mean \[database\]\?"),
    ("[colections.p]\nkey = 'x'", r"section 'colections'. Did you mean \[collections.p\]\?"),
    ("[COLLECTIONS.p]\nkey = 'x'", r"section 'COLLECTIONS'. Did you mean \[collections.p\]\?"),
    ("[collection]", r"unknown section 'collection'. Did you mean \[collections\]\?"),
    ("[p]\nkey = 'x'\nindex = ['a']", r"section 'p'. Did you mean \[collections.p\]\?"),
    ("['a.b']\nunique = ['c']", r"section 'a.b'. Did you mean \[collections.\"a.b\"\]\?"),
    ("database = 'x'", r"'database' must be a \[section\]"),
    ("collections = ['x']", r"'collections' must be a \[section\]"),
    ("[collections]\nproducts = 'name'", r"\[collections.products\] must be a section of its own"),
    ("[collections.'a/b']", r"\[collections.a/b\]: .*name"),
    ("[collections.p]\nkeys = 'x'", r"\[collections.p\]: unknown word 'keys'. Did you mean key\?"),
    ("[collections.p]\nindexes = ['x']", r"unknown word 'indexes'. Did you mean index\?"),
    ("[collections.p]\nuniqe = ['x']", r"unknown word 'uniqe'. Did you mean unique\?"),
    ("[collections.p]\nttl = 5", r"There are key, unique, index and expire"),
    ("[collections.p]\nkey = ['a', 'b']", r"key must be a text"),
    ("[collections.p]\nkey = 'a.b'", r"\[collections.p\]: "),
    ("[collections.p]\nkey = '$a'", r"\[collections.p\]: "),
    ("[collections.p]\nindex = 5", r"index is a list of fields, such as index = \[\"price\"\]"),
    ("[collections.p]\nindex = [5]", r"index is a list of fields"),
    ("[collections.p]\nindex = [[]]", r"index is a list of fields"),
    ("[collections.p]\nindex = [['a', 5]]", r"index is a list of fields"),
    ("[collections.p]\nindex = [['a', 'a']]", r"\[collections.p\]: index: "),
    ("[collections.p]\nindex = ['']", r"\[collections.p\]: index: "),
    ("[collections.p]\nunique = ['a..b']", r"\[collections.p\]: unique: "),
    ("[collections.p]\nexpire = '30m'", r"expire names a field with a date, and how long"),
    ("[collections.p]\nexpire = { seen = 'soon' }", r"expire: invalid duration 'soon'"),
    ("[collections.p]\nexpire = { seen = 0 }", r"expire: duration must be positive"),
    ("[collections.p]\nexpire = { seen = 'inf' }", r"expire: 'seen': records cannot expire after"),
    ("[collections.p]\nexpire = { seen = 2026-01-01 }", r"expire: invalid duration"),
    ("[collections.p]\nkey = 'a'\n[collections.p]\nkey = 'b'", r"invalid TOML"),
    ("[database\n", r"invalid TOML in .*senorita.toml"),
]


@pytest.mark.parametrize(("text", "message"), MISTAKES)
def test_mistakes_in_the_setup_file(program: Program, text: str, message: str) -> None:
    program.says(text + "\n", quick=False)
    with pytest.raises(ConfigurationError, match=message) as caught:
        program.db.products.count()
    assert "senorita.toml" in str(caught.value)  # where to look
    assert not (program.folder / "data").exists()  # nothing was done


def test_an_expiry_on_the_key_is_refused(program: Program) -> None:
    program.says("[collections.p]\nkey = 'at'\nexpire = { at = '5m' }\n")
    with pytest.raises(ValidationError) as caught:
        program.db.p.count()
    assert "[collections.p]" in caught.value.__notes__[0]


def test_files_as_windows_tools_save_them(program: Program) -> None:
    text = ("[database]\r\nname = 'shop'\r\n" + QUICK).encode()
    (program.folder / "senorita.toml").write_bytes(b"\xef\xbb\xbf" + text)
    assert program.db.name == "shop"
    program.db.close()
    (program.folder / "senorita.toml").write_bytes("[database]".encode("utf-16"))
    with pytest.raises(ConfigurationError, match="must be saved as UTF-8"):
        program.db.products.count()


# --- senorita.open() ----------------------------------------------------------------------


def test_open_a_folder(tmp_path: Path) -> None:
    with senorita.open(tmp_path / "data", encryption="none") as db:
        assert type(db) is senorita.Database
        assert db.name == "main"
        db.products.add(name="Desk lamp")
    with pytest.raises(InvalidOperation, match="closed"):
        db.products.count()
    with senorita.open(str(tmp_path / "data"), create=False) as db:
        assert db.products.count() == 1
    with pytest.raises(ConfigurationError, match=r"there is no database in .*other"):
        senorita.open(tmp_path / "other", create=False)
    with senorita.open(":memory:") as db:
        db.products.add(name="Desk lamp")
    with senorita.open(":memory:", create=False) as db:
        assert db.products.count() == 0


def test_open_reads_the_file_in_the_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    file = tmp_path / "data" / "senorita.toml"
    file.parent.mkdir()
    file.write_text(
        "[database]\nname = 'shop'\n[collections.products]\nkey = 'name'\n" + QUICK,
        encoding="utf-8",
    )
    # Where senorita.db is concerns only senorita.db. The settings concern both.
    monkeypatch.setenv("SENORITA_DATABASE__FOLDER", str(tmp_path / "other"))
    monkeypatch.setenv("SENORITA_DATABASE__NAME", "other")
    monkeypatch.setenv("SENORITA_STORAGE__CACHE_SIZE", "9MiB")
    with senorita.open(tmp_path / "data", max_nesting_depth=7) as db:
        config = db.cluster.config
        assert (db.name, key_of(db.products)) == ("shop", "name")
        assert (config.page_size, config.cache_size) == (4096, 9 * 2**20)
        assert config.max_nesting_depth == 7
        with pytest.raises(CollectionNotFound, match="Did you mean 'products'"):
            db.product.count()
    ready = senorita.Config(encryption="none", page_size=4096)
    with senorita.open(tmp_path / "data", config=ready) as db:  # in place of both
        assert (db.name, db.cluster.config.cache_size) == ("main", 64 * 2**20)

    for folder, fits in ((".", True), ("../data", True), ("../other", False)):
        file.write_text(f"[database]\nfolder = '{folder}'\n" + QUICK, encoding="utf-8")
        if fits:
            senorita.open(tmp_path / "data").close()
        else:
            with pytest.raises(ConfigurationError, match="is for another folder"):
                senorita.open(tmp_path / "data")


def test_open_cluster_leaves_the_collections_alone(tmp_path: Path) -> None:
    (tmp_path / "senorita.toml").write_text(
        "[database]\nname = 'shop'\n[collections.products]\nkey = 'name'\n" + QUICK,
        encoding="utf-8",
    )
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with senorita.open_cluster(tmp_path, create=True) as cluster:
            assert cluster.list_databases() == []
            assert cluster.config.page_size == 4096


def test_what_open_opened_is_closed_in_the_end(tmp_path: Path) -> None:
    db = senorita.open(tmp_path / "data", encryption="none")
    assert db.cluster in _to_close
    db.close()
    code = """
        import senorita
        db = senorita.open("data", encryption="none")
        db.visits.add(page="/")
        assert db.cluster._core.stats()["recovered_records"] == 0
        print(db.visits.count())
    """
    results = [run(tmp_path, code) for _ in range(3)]
    assert [r.stdout.strip() for r in results] == ["1", "2", "3"], results[-1].stderr


def test_a_folder_that_is_open_elsewhere(program: Program) -> None:
    program.says("")
    program.db.products.add(name="Desk lamp")
    with pytest.raises(ClusterLockedError, match=r"this program has .*data open already"):
        senorita.open("data")
    other = run(
        program.folder,
        """
        import senorita
        try:
            senorita.db.products.count()
        except senorita.ClusterLockedError as error:
            print(error)
        """,
    )
    assert f"another program has {program.folder / 'data'} open (pid {os.getpid()} " in other.stdout
    assert "worker processes" in other.stdout


def test_a_failed_open_leaves_the_folder_free(tmp_path: Path) -> None:
    with senorita.open(tmp_path / "data", encryption="none") as db:
        db.create_collection("products", key="code")
    (tmp_path / "data" / "senorita.toml").write_text(
        "[collections.products]\nkey = 'name'\n", encoding="utf-8"
    )
    with pytest.raises(ConfigurationError, match="has the key 'code'"):
        senorita.open(tmp_path / "data")
    with senorita.open_cluster(tmp_path / "data") as cluster:
        assert cluster["main"].list_collections() == ["products"]


def test_create_collection_says_which_key_it_has(tmp_path: Path) -> None:
    with senorita.open(":memory:") as db:
        db.create_collection("products", key="code")
        with pytest.raises(AlreadyExistsError, match="with the key 'code', not 'name'"):
            db.create_collection("products", key="name", exist_ok=True)


# --- python -m senorita init --------------------------------------------------------------------


def test_init(program: Program, capsys: pytest.CaptureFixture[str]) -> None:
    assert command_line([]) == 0
    file = program.folder / "senorita.toml"
    out = capsys.readouterr().out
    assert out.startswith(f"wrote {file}\n")
    program.db.close()
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # it says what is needed about encryption
        exec(
            textwrap.dedent(out.partition("now:")[2]).replace("from senorita import", "#"),
            {"db": program.db},
        )
    assert "Desk lamp" in capsys.readouterr().out
    assert (program.folder / "data" / "data.sdb").is_file()
    # A second time, it changes nothing.
    file.write_text("# mine", encoding="utf-8")
    assert command_line([]) == 1
    assert "is there already, and stays as it is" in capsys.readouterr().err
    assert file.read_text("utf-8") == "# mine"
    (program.folder / "sub").mkdir()
    assert command_line(["sub"]) == 0
    assert (program.folder / "sub" / "senorita.toml").is_file()
    assert command_line(["nowhere"]) == 1
    assert "cannot be written" in capsys.readouterr().err


def command_line(arguments: list[str]) -> int:
    return senorita.__main__.main(["init", *arguments])


def test_every_line_of_that_file_works(program: Program) -> None:
    """Also those that are comments at first."""
    text = senorita.__main__._SETUP
    lines = [re.sub(r"^# (?=\[|\w+ = )", "", line) for line in text.splitlines()]
    lines = [line for line in lines if not line.startswith("encryption = ")]
    full = "\n".join(lines).replace("E:/backups", (program.folder / "backups").as_posix())
    program.says(full, quick=False)
    with pytest.warns(senorita.NoRecoveryKeyWarning):
        assert key_of(program.db.products) == "name"
    assert set(program.indexes()) == {"price_1", "tags_1", "barcode_1"}
    assert program.indexes("sessions")["last_seen_1"]["expire_after"] == 1800
    config = program.db.cluster.config
    assert (config.key_provider, config.backup_every) == ("keyring", 86400)
    program.db.close()
    assert len(senorita.list_backups(program.folder / "backups")) == 1


def test_the_address_in_that_file() -> None:
    root = Path(__file__).parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text("utf-8"))["project"]
    (address,) = re.findall(r"https://\S+", senorita.__main__._SETUP)
    base, _, anchor = address.partition("/blob/main/docs/api.md#")
    assert base == project["urls"]["Source"]
    assert f"(#{anchor})" in (root / "docs" / "api.md").read_text("utf-8")


def test_from_the_command_line(program: Program) -> None:
    done = subprocess.run(
        [sys.executable, "-m", "senorita", "--version"],
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    assert done.stdout == f"senorita {senorita.__version__}\n"
