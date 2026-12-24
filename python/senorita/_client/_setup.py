"""The setup file of a program, ``senorita.toml`` (M7 design, step 7b): where its
database is, and what its collections need::

    [database]
    folder = "data"

    [collections.products]
    key = "name"
    index = ["price", "tags"]

    [collections.sessions]
    expire = { last_seen = "30m" }

The settings of a cluster, such as ``[storage]``, may stand in the same file:
``_config.py`` reads those. An unknown word in the sections above is an error,
because a typing mistake in ``unique`` must not go unnoticed.
"""

from __future__ import annotations

import contextlib
import logging
import math
import os
import sys
import warnings
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .. import _logs as logs
from .._codec import check_field_name
from .._config import PACKAGE, Config, parse_duration, read_toml
from .._names import validate_collection_name, validate_database_name
from ..errors import (
    CollectionNotFound,
    ConfigurationError,
    SenoritaError,
    ValidationError,
    shown,
    types_of,
)
from . import _catalog, _indexes

if TYPE_CHECKING:
    from .cluster import Cluster
    from .collection import Collection

__all__ = [
    "CONFIG_FILE",
    "MEMORY_PATH",
    "Setup",
    "apply",
    "leftovers",
    "program_folder",
    "read",
    "section_of",
]

CONFIG_FILE = "senorita.toml"
MEMORY_PATH = ":memory:"
_DATABASE = ("folder", "name", "create")
_COLLECTION = ("key", "unique", "index", "expire")


@dataclass(frozen=True, slots=True)
class IndexLine:
    """An index that the file asks for."""

    fields: _indexes.Fields
    unique: bool = False
    expire_after: float | None = None


@dataclass(frozen=True, slots=True)
class CollectionSetup:
    """What ``[collections.<name>]`` says."""

    #: ``None``: it says nothing, so a new collection gets ``id``.
    key: str | None = None
    indexes: tuple[IndexLine, ...] = ()


@dataclass(frozen=True, slots=True)
class Setup:
    """What a setup file says, besides the settings."""

    #: The file, if there is one.
    file: Path | None = None
    #: The folder of the database, or ``":memory:"``. ``None``: it says nothing.
    folder: str | None = None
    name: str = "main"
    create: bool = True
    #: ``None``: there is no such section, so the file is no authority on them.
    collections: Mapping[str, CollectionSetup] | None = None
    #: Names that were looked for, and what was probably meant.
    _meant: dict[str, str | None] = field(default_factory=dict)

    def check_name(self, name: str) -> None:
        """Raise if ``name``, of a collection that does not exist, is probably a
        mistake for one in the file."""
        if not self.collections or name in self.collections:
            return
        if name not in self._meant:
            self._meant[name] = _similar(name, self.collections)
        meant = self._meant[name]
        if meant is not None:
            raise CollectionNotFound(
                f"there is no collection {shown(name)}. Did you mean {shown(meant)}? (If it is a "
                f"new one, name it in the setup file: {section_of(name)})"
            )


def section_of(collection: str) -> str:
    """How the file names a collection. A name with a dot needs quotes there."""
    return f'[collections."{collection}"]' if "." in collection else f"[collections.{collection}]"


# --- finding the file ---------------------------------------------------------------------


def program_folder() -> Path:
    """The folder of the program that runs. Without one, as in a Python prompt, and
    if it is a tool that was installed, such as uvicorn or pytest, this is the
    working directory."""
    if getattr(sys, "frozen", False):  # packed as an .exe, which unpacks itself elsewhere
        return Path(sys.executable).resolve().parent
    file = getattr(sys.modules.get("__main__"), "__file__", None)
    if file is None:
        return Path.cwd()
    folder = Path(file).resolve().parent
    while not folder.is_dir():  # inside a .pyz or a tool's .exe
        folder = folder.parent
    if any(folder.is_relative_to(place) for place in _installed()):
        return Path.cwd()
    return folder


def _installed() -> Iterator[Path]:
    """The folders of Python, and of what was installed with it."""
    import site

    for place in (sys.prefix, sys.base_prefix, site.getuserbase()):
        if place:
            yield Path(place).resolve()


def find() -> Path | None:
    """The setup file of this program: ``SENORITA_CONFIG`` names it, or it is in the
    working directory, or next to the program. (Not in a folder above these: there
    somebody else may have put one.)"""
    named = os.environ.get("SENORITA_CONFIG")
    if named:
        file = Path(named).absolute()
        if not file.is_file():
            raise ConfigurationError(f"SENORITA_CONFIG names {file}, and there is no such file")
        return file
    for folder in (Path.cwd(), program_folder()):
        file = folder / CONFIG_FILE
        if file.is_file():
            return file
    return None


# --- reading it ---------------------------------------------------------------------------


def read(file: Path | None, *, main: bool) -> tuple[Setup, Config]:
    """What ``file`` says, and the settings in it and in the environment. For
    ``main``, which is ``senorita.db``, the environment can also say where the
    database is."""
    sections = {} if file is None else read_toml(file)
    config = Config._of(sections, file, os.environ, {})
    database = dict(sections.get("database", {}))
    where = f"{file}: [database]"
    _known_words(where, database, _DATABASE)
    if "folder" in database:
        folder = database["folder"] = _text(where, "folder", database["folder"])
        if file is not None and folder != MEMORY_PATH:
            database["folder"] = str(file.absolute().parent / Path(folder).expanduser())
    for word in _DATABASE if main else ():
        name = f"SENORITA_DATABASE__{word.upper()}"
        value = os.environ.get(name)
        if value:
            where = name
            database[word] = value
            if word == "create":
                database[word] = {"true": True, "false": False}.get(value.strip().lower(), value)
            elif word == "folder" and value != MEMORY_PATH:
                database[word] = str(Path(value).absolute())
    create = database.get("create", True)
    if not isinstance(create, bool):
        raise ConfigurationError(f"{where}: create must be true or false")
    named = _text(where, "name", database.get("name", "main"))
    with _in(where):
        validate_database_name(named)
    collections = None
    if "collections" in sections:
        collections = {
            name: _collection(f"{file}: {section_of(name)}", name, table)
            for name, table in sections["collections"].items()
        }
    return Setup(file, database.get("folder"), named, create, collections), config


@contextlib.contextmanager
def _in(where: str) -> Iterator[None]:
    """Errors name the place in the file."""
    try:
        yield
    except (ValidationError, ConfigurationError) as error:
        raise ConfigurationError(f"{where}: {error}") from None


def _known_words(where: str, table: Iterable[str], known: tuple[str, ...]) -> None:
    for word in table:
        if word not in known:
            meant = _similar(word, known, 0.6)
            guess = f" Did you mean {meant}?" if meant else ""
            raise ConfigurationError(
                f"{where}: unknown word {shown(word)}.{guess} There are {', '.join(known[:-1])} "
                f"and {known[-1]}"
            )


def _similar(name: str, known: Iterable[str], cutoff: float = 0.8) -> str | None:
    """The one of ``known`` that ``name`` is probably a typing mistake for."""
    import difflib  # rarely needed, and slow to import

    found = difflib.get_close_matches(name, known, 1, cutoff)
    return found[0] if found else None


def _text(where: str, word: str, value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ConfigurationError(f'{where}: {word} must be a text, such as {word} = "..."')
    return value


def _collection(where: str, name: str, table: object) -> CollectionSetup:
    with _in(where):
        validate_collection_name(name)
    if not isinstance(table, dict):
        raise ConfigurationError(f"{where} must be a section of its own")
    _known_words(where, table, _COLLECTION)
    key = None
    if "key" in table:
        key = _text(where, "key", table["key"])
        with _in(where):
            check_field_name(key)
    lines: dict[_indexes.Fields, IndexLine] = {}
    for word in ("index", "unique"):
        for fields in _indexed(where, word, table.get(word, [])):
            lines[fields] = IndexLine(fields, unique=word == "unique")
    expire = table.get("expire", {})
    if not isinstance(expire, dict):
        raise ConfigurationError(
            f"{where}: expire names a field with a date, and how long after it a record is "
            'deleted: expire = { last_seen = "30m" }'
        )
    for path, after in _flat(expire):
        with _in(f"{where}: expire"):
            fields = _indexes.normalize_fields(path)
            seconds = parse_duration(after)
            if math.isinf(seconds):
                raise ValidationError(f"{shown(path)}: records cannot expire after inf")
        lines[fields] = replace(lines.get(fields, IndexLine(fields)), expire_after=seconds)
    return CollectionSetup(key, tuple(lines.values()))


def _flat(table: Mapping[str, Any]) -> Iterator[tuple[str, Any]]:
    """``session.last_seen = "30m"`` is a table in a table for TOML, and a field in
    a field here."""
    for name, value in table.items():
        if isinstance(value, dict):
            yield from ((f"{name}.{path}", inner) for path, inner in _flat(value))
        else:
            yield name, value


def _indexed(where: str, word: str, value: object) -> Iterator[_indexes.Fields]:
    """The fields of each index in a list such as ``["price", ["city", "-age"]]``."""
    for item in [value] if isinstance(value, str) else value if isinstance(value, list) else [None]:
        paths = [item] if isinstance(item, str) else item
        if not isinstance(paths, list) or not paths or not all(isinstance(p, str) for p in paths):
            raise ConfigurationError(
                f'{where}: {word} is a list of fields, such as {word} = ["price"]. A list in it '
                f'is one index on several fields: {word} = [["city", "age"]]. Got {types_of(item)}'
            )
        with _in(f"{where}: {word}"):
            order = [(p.removeprefix("-"), -1 if p.startswith("-") else 1) for p in paths]
            yield _indexes.normalize_fields(order)


# --- doing what it says -------------------------------------------------------------------


def apply(setup: Setup, cluster: Cluster) -> None:
    """Create the collections that the file names, with their keys, and the indexes
    that they lack.

    An index that the file asked for once and no longer names stays: building one
    again can take long. But records no longer expire by it."""
    if setup.collections is None:
        return
    for name, wanted in setup.collections.items():
        try:
            _prepare(setup, cluster, name, wanted)
        except SenoritaError as error:
            if not isinstance(error, ConfigurationError):
                error.add_note(f"The setup file asks for it: {setup.file}, {section_of(name)}")
            raise
    for collection, spec in leftovers(setup, cluster):
        name = collection.name
        if spec.expire_after is not None:
            collection._change_index(spec.name, lambda spec: replace(spec, expire_after=None))
            _log(f"records of {name} no longer expire: the setup file does not say so any more")
        if spec.unique:
            fields = _names(spec.fields)
            warnings.warn(
                f"{setup.file} no longer says that {fields} is unique in {name}, but it still "
                f"is. To end that: db[{shown(name)}].drop_index({shown(spec.name)})",
                skip_file_prefixes=PACKAGE,
            )


def _prepare(setup: Setup, cluster: Cluster, name: str, wanted: CollectionSetup) -> None:
    database = cluster[setup.name]
    collection = database[name]
    with cluster._snapshot() as view:
        meta = collection._meta(view)
    if meta is None:
        database.create_collection(name, key=wanted.key or _catalog.SIMPLE_KEY, exist_ok=True)
    elif wanted.key is not None and wanted.key != _catalog.key_of(meta):
        raise ConfigurationError(_another_key(setup, name, _catalog.key_of(meta), wanted.key))
    have = {(spec.fields, spec.unique): spec for spec in _indexes.specs_of(meta)}
    for line in wanted.indexes:
        fields = line.fields
        spec = have.get((fields, line.unique)) or have.get((fields, not line.unique))
        if spec is None:
            _log(f"building the index on {_names(fields)} of {name}", quiet=meta is None)
            collection._create_index(fields, line.unique, None, line.expire_after, setup=True)
        elif line.unique != spec.unique and (line.unique or spec.setup):
            _log(f"building the index on {_names(fields)} of {name} again")
            _replace_index(collection, spec, line)
        elif line.expire_after != spec.expire_after and (
            line.expire_after is not None or spec.setup
        ):
            after = line.expire_after
            collection._change_index(spec.name, partial(replace, expire_after=after, setup=True))


def _replace_index(collection: Collection, old: _indexes.IndexSpec, line: IndexLine) -> None:
    """An index that is unique in place of one that is not, or the other way round."""
    collection._remove_index(old.name)
    try:
        collection._create_index(line.fields, line.unique, None, line.expire_after, setup=True)
    except BaseException:  # such as records that have the same
        collection._create_index(
            old.fields, old.unique, old.name, old.expire_after, setup=old.setup
        )
        raise


def leftovers(setup: Setup, cluster: Cluster) -> list[tuple[Collection, _indexes.IndexSpec]]:
    """The indexes that a setup file asked for once, and this one does not."""
    if setup.collections is None:
        return []
    database = cluster[setup.name]
    with cluster._snapshot() as view:
        metas = _catalog.list_colls(view, setup.name)
    found = []
    for meta in metas:
        wanted = setup.collections.get(meta["name"], CollectionSetup())
        fields = {line.fields for line in wanted.indexes}
        for spec in _indexes.specs_of(meta):
            if spec.setup and spec.fields not in fields:
                found.append((database[meta["name"]], spec))
    return found


def _names(fields: _indexes.Fields) -> str:
    return " and ".join(shown(path) for path, _ in fields)


def _log(message: str, *, quiet: bool = False) -> None:
    logs.log(logging.DEBUG if quiet else logging.INFO, "setup", message)


def _another_key(setup: Setup, name: str, has: str, wanted: str) -> str:
    old, new, key = shown(name), shown(f"{name}_new"), shown(wanted)
    return (
        f"{setup.file}: {section_of(name)} says key = {key}, but {name} has the key "
        f"{shown(has)}, and a key never changes. To move the records into a new collection, "
        "take that line out, run this once, and put it back:\n"
        f"    db.create_collection({new}, key={key}).add(db[{old}])\n"
        f"    db[{old}].drop()\n"
        f"    db[{new}].rename({old})"
    )
