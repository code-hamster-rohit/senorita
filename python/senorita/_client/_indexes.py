"""Secondary indexes: definitions, index keys and maintenance (plan 8.2, 8.9).

An index is an ordered tree next to the collection's primary tree:

* non-unique: key = ``fields + primary key``, value = primary key
* unique:     key = ``fields``,               value = primary key

``fields`` is the concatenated order-preserving encoding of each indexed
field's value (bytes inverted for descending fields). Encodings are
prefix-free, so the concatenation sorts like a tuple.

* A missing field is indexed as ``null``, so that an index has entries of every
  record. Sparse and partial indexes come later.
* What is not there cannot be there twice: where one of the values is ``null``
  (or an empty array), a unique index has the key of one that is not unique, and
  any number of records can be without the field. (That is SQL's rule. MongoDB
  allows one.)
* An array is indexed once per element ("multikey"); an empty array is
  indexed as itself. A compound index may hold at most one array field per
  record, otherwise the number of entries would explode.
* ``"office" in tags`` is answered by the entries of the elements, as long as no
  record holds a text in the field (``_texts.py``).
* Index entries are written in the same atomic batch as the record, so an
  index can never disagree with its collection, even after a crash.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import itertools
import uuid
from collections.abc import Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from .._codec import decode_record
from .._core import IndexKeys
from .._keys import encode_key, invert
from .._query.paths import resolve, split_path
from .._query.shape import normalize_sort
from ..errors import DuplicateKeyError, ValidationError, shown
from ..storage import Snapshot, TreeId, WriteBatch

if TYPE_CHECKING:
    from ._texts import TextNotes

__all__ = [
    "IDLE",
    "ID_INDEX",
    "MAX_INDEXES",
    "NOTHING",
    "IndexSpec",
    "IndexWriter",
    "any_of",
    "default_name",
    "index_keys",
    "normalize_fields",
]

ID_INDEX = "_id_"
MAX_INDEXES = 64
_NAME_MAX = 120

Fields = tuple[tuple[str, int], ...]


@dataclass(frozen=True, slots=True)
class IndexSpec:
    name: str
    fields: Fields
    unique: bool
    tree: TreeId
    state: str = "ready"  # "building" while the index is filled from existing records
    multikey: bool = False
    #: Whether the texts in its fields are noted (``_texts.py``). In a cluster
    #: from before 1.0 they are not, so any field may have held one.
    texts: bool = True
    #: Records expire this many seconds after the date in the field (see ``_ttl``).
    expire_after: float | None = None
    #: A setup file asked for it (``_setup.py``).
    setup: bool = False
    #: Finds the entries of stored records, as ``index_keys()`` does of decoded ones.
    entries: IndexKeys = field(init=False, repr=False, compare=False)
    #: What of a record its entries can depend on: the fields that the paths begin with.
    reads: frozenset[str] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "entries", IndexKeys(self.fields, self.unique))
        reads = frozenset(split_path(path)[0] for path, _ in self.fields)
        object.__setattr__(self, "reads", reads)

    @property
    def ready(self) -> bool:
        return self.state == "ready"

    def to_meta(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "fields": [[path, direction] for path, direction in self.fields],
            "unique": self.unique,
            "tree": self.tree,
            "state": self.state,
            "multikey": self.multikey,
            "texts": self.texts,
            **self._expiry(),
            **({"setup": True} if self.setup else {}),
        }

    def _expiry(self) -> dict[str, float]:
        return {} if self.expire_after is None else {"expire_after": self.expire_after}

    @classmethod
    def from_meta(cls, meta: Mapping[str, Any]) -> IndexSpec:
        return cls(
            name=meta["name"],
            fields=tuple((str(p), int(d)) for p, d in meta["fields"]),
            unique=bool(meta["unique"]),
            tree=int(meta["tree"]),
            state=str(meta.get("state", "ready")),
            multikey=bool(meta.get("multikey", False)),
            texts=bool(meta.get("texts", False)),
            expire_after=meta.get("expire_after"),
            setup=bool(meta.get("setup", False)),
        )

    def describe(self) -> dict[str, Any]:
        """The public view returned by ``list_indexes``."""
        return {
            "name": self.name,
            "key": list(self.fields),
            "unique": self.unique,
            "multikey": self.multikey,
            **self._expiry(),
        }


def specs_of(meta: Mapping[str, Any] | None) -> list[IndexSpec]:
    """Index specs stored in collection metadata (older clusters have none)."""
    if meta is None:
        return []
    return [IndexSpec.from_meta(m) for m in meta.get("indexes", [])]


def with_specs(meta: Mapping[str, Any], specs: Sequence[IndexSpec]) -> dict[str, Any]:
    return {**meta, "indexes": [s.to_meta() for s in specs]}


def normalize_fields(keys: Any) -> Fields:
    """``["a", "-b"]``, ``[("a", 1), ("b", -1)]`` or ``{"a": 1, "b": -1}`` ->
    ``(("a", 1), ("b", -1))``."""
    try:
        normalized = normalize_sort(keys)
    except ValidationError as exc:
        raise ValidationError(f"invalid index specification: {exc}") from None
    fields = tuple((".".join(parts), direction) for parts, direction in normalized)
    paths = [path for path, _ in fields]
    if len(set(paths)) != len(paths):
        raise ValidationError(f"a field appears twice in the index {list(fields)}")
    return fields


def default_name(fields: Fields) -> str:
    """The name of an index that comes without one: ``city_1_age_-1``. If that is too
    long for a name, its beginning, and a checksum of the rest."""
    name = "_".join(f"{path}_{direction}" for path, direction in fields)
    if len(name) <= _NAME_MAX:
        return name
    digest = hashlib.sha256(name.encode("utf-8", "surrogatepass")).hexdigest()[:16]
    return f"{name[: _NAME_MAX - 17]}_{digest}"


def validate_name(name: object) -> str:
    if not isinstance(name, str) or not name or len(name) > _NAME_MAX or "\x00" in name:
        raise ValidationError(f"invalid index name {shown(name)}")
    return name


_NULL, _EMPTY = encode_key(None), encode_key([])
#: The keys of what counts as no value at all, for either direction. (No other
#: value has one of them: the first byte says the type and the direction.)
NOTHING = frozenset({_NULL, _EMPTY, invert(_NULL), invert(_EMPTY)})

#: Values without parts. Any other, but for arrays, counts as a text
#: (``_texts.py``): a text, bytes, a dict, and to be safe whatever else there is.
_WHOLE = frozenset(
    {type(None), bool, int, float, Decimal, uuid.UUID, _dt.datetime, _dt.date},
)


def _field_values(doc: Mapping[str, Any], path: str) -> tuple[list[Any], bool, bool]:
    """Values to index for one field, whether it held an array, and whether it
    held a text (as ``_texts.py`` has it)."""
    found = resolve(doc, split_path(path))
    if not found:
        return [None], False, False
    values: list[Any] = []
    is_array = has_text = False
    for value in found:
        if isinstance(value, (list, tuple)):
            is_array = True
            values.extend(value if value else [value])
        else:
            values.append(value)
            has_text = has_text or type(value) not in _WHOLE
    return values, is_array or len(found) > 1, has_text


def index_keys(
    spec: IndexSpec, doc: Mapping[str, Any], pk: bytes
) -> tuple[set[bytes], bool, set[str]]:
    """The entry keys ``doc`` contributes to ``spec``, whether it is multikey,
    and the fields in which it holds a text (``_texts.py``)."""
    per_field: list[list[bytes]] = []
    multikey_fields: list[str] = []
    texts: set[str] = set()
    for path, direction in spec.fields:
        values, is_array, has_text = _field_values(doc, path)
        if is_array:
            multikey_fields.append(path)
        if has_text:
            texts.add(path)
        encoded = {encode_key(v, "utc") for v in values}
        per_field.append(sorted(invert(k) if direction < 0 else k for k in encoded))
    if len(multikey_fields) > 1:
        raise ValidationError(
            f"cannot index parallel arrays {', '.join(map(shown, multikey_fields))} in index "
            f"{shown(spec.name)}: "
            "a compound index may hold at most one array field per record"
        )
    combos = itertools.product(*per_field)
    if spec.unique:
        keys = {b"".join(c if NOTHING.isdisjoint(c) else (*c, pk)) for c in combos}
    else:
        keys = {b"".join((*c, pk)) for c in combos}
    return keys, bool(multikey_fields), texts


def _changes(
    spec: IndexSpec, pk: bytes, old: bytes | None, new: bytes | None
) -> tuple[list[bytes], list[bytes], bool, AbstractSet[str]]:
    """``spec.entries.change()``, for the records that Rust leaves to Python."""
    before: set[bytes] = set()
    after: set[bytes] = set()
    multikey, texts = False, set[str]()
    if old is not None:
        before = index_keys(spec, decode_record(old), pk)[0]
    if new is not None:
        after, multikey, texts = index_keys(spec, decode_record(new), pk)
    return sorted(before - after), sorted(after - before), multikey, texts


def any_of(view: Snapshot, tree: TreeId, keys: list[bytes]) -> bool:
    """Whether ``tree`` has one of these ``keys``."""
    if len(keys) <= 1:
        return any(view.get(tree, key) is not None for key in keys)
    # New keys mostly come after all others. Then one look is enough.
    if not view.count(tree, lo=min(keys), hi=max(keys) + b"\x00", most=1):
        return False
    begin = 0
    while begin < len(keys):
        found = view.get_many(tree, keys[begin:])  # it can stop before the last one
        if found.count(None) < len(found):
            return True
        begin += len(found)
    return False


def _display(spec: IndexSpec, doc: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for path, _ in spec.fields:
        found = resolve(doc, split_path(path))
        out[path] = found[0] if len(found) == 1 else (found or None)
    return out


class IndexWriter:
    """Keeps a collection's indexes, ``specs``, in step with its records within one
    batch. (Those that are still being built, too: see ``Collection._build_index()``.
    But not those that the batch cannot change.) It hears of records as they are stored.

    Changes are applied record by record against the committed index plus
    everything earlier in the batch, so uniqueness holds inside a batch too.

    ``texts``, if there are indexes, hears of the texts in their fields
    (``_texts.py``).
    """

    def __init__(
        self,
        collection: str,
        view: Snapshot,
        batch: WriteBatch,
        specs: Sequence[IndexSpec],
    ) -> None:
        self._collection = collection
        self._view = view
        self._batch = batch
        self._specs = specs
        #: What the batch did to unique indexes: which record has an entry now, if any.
        self._overlay: dict[TreeId, dict[bytes, bytes | None]] = {}
        #: The records that it wrote, if others can be expired.
        self._written: set[bytes] = set()
        self._became_multikey: set[str] = set()
        self._primary: TreeId | None = None
        self._expired: Callable[[Mapping[str, Any]], bool] | None = None
        self.texts: TextNotes | None = None

    @property
    def active(self) -> bool:
        return bool(self._specs)

    def make_way(self, primary: TreeId, expired: Callable[[Mapping[str, Any]], bool]) -> None:
        """Records in the tree ``primary`` can expire: those that did are in
        nobody's way, and go when somebody needs their unique value."""
        self._primary = primary
        self._expired = expired

    def expired(self, record: bytes) -> bool:
        """Whether this record has expired."""
        return self._expired is not None and self._expired(decode_record(record))

    def _evict(self, holder: bytes) -> bool:
        """Delete the record with the primary key ``holder``, if it is expired."""
        if self._primary is None or holder in self._written:  # it has been replaced
            return False
        record = self._view.get(self._primary, holder)
        if record is None or not self.expired(record):
            return False
        self._batch.delete(self._primary, holder)
        self.change(holder, record, None)
        return True

    def _has(self, spec: IndexSpec, key: bytes, pk: bytes) -> bool:
        """Whether an entry of a unique index, for a value that the record ``pk`` had,
        is its entry."""
        overlay = self._overlay[spec.tree]
        if key in overlay:
            return overlay[key] == pk  # it had expired, and another one got the value
        if spec.ready:
            return True
        if self._view.get(spec.tree, key) == pk:
            return True
        # The index is being built. It has no entry yet, or the one of another record
        # with the same value. The build may be adding ours at this moment.
        self._batch.check(spec.tree, key)
        return False

    def _note(self, spec: IndexSpec, multikey: bool, texts: AbstractSet[str]) -> None:
        """What new records say about an index."""
        if multikey and not spec.multikey:
            self._became_multikey.add(spec.name)
        if texts and spec.texts:
            assert self.texts is not None
            self.texts.saw(spec.tree, texts)

    def add(
        self, pks: list[bytes], records: list[bytes], specs: Sequence[IndexSpec] | None = None
    ) -> bool:
        """New records, all at once, and nothing else in this batch. ``False``: nothing was
        done, and they have to come one by one (``change()``), since one is unusual, or a
        unique value is taken already. With ``specs``, only they do not know the records
        yet."""
        found = []
        for spec in self._specs if specs is None else specs:
            entries = spec.entries.many(pks, records)
            if entries is None or (spec.unique and any_of(self._view, spec.tree, entries[0])):
                return False
            found.append((spec, *entries))
        for spec, keys, holders, multikey, texts in found:
            self._note(spec, multikey, texts)
            self._batch.put_many(spec.tree, keys, holders)
        return True

    def change(
        self,
        pk: bytes,
        old: bytes | None,
        new: bytes | None,
        specs: Sequence[IndexSpec] | None = None,
    ) -> None:
        """The record with primary key ``pk`` went from ``old`` to ``new``. With ``specs``,
        only they do not know the record yet."""
        if specs is None:
            specs = self._specs
            if new is not None and self._expired is not None:
                self._written.add(pk)
        for spec in specs:
            changes = spec.entries.change(pk, old, new) or _changes(spec, pk, old, new)
            go, come, multikey, texts = changes
            self._note(spec, multikey, texts)
            if not spec.unique:
                for key in go:
                    self._batch.delete(spec.tree, key)
                for key in come:
                    self._batch.put(spec.tree, key, pk)
                continue
            overlay = self._overlay.setdefault(spec.tree, {})
            for key in go:
                if self._has(spec, key, pk):
                    self._batch.delete(spec.tree, key)
                    overlay[key] = None
            for key in come:
                holder = overlay[key] if key in overlay else self._view.get(spec.tree, key)
                if holder is not None and holder != pk and not self._evict(holder):
                    assert new is not None
                    values = _display(spec, decode_record(new))
                    fields = ", ".join(shown(path) for path, _ in spec.fields)
                    raise DuplicateKeyError(
                        f"duplicate {fields} in {self._collection}: there is a record with "
                        f"this one already, and the index {shown(spec.name)} is unique "
                        "(the attribute 'key' of this error says which)",
                        key=values,
                    )
                self._batch.put(spec.tree, key, pk)
                overlay[key] = pk

    def new_specs(self, specs: Sequence[IndexSpec]) -> list[IndexSpec] | None:
        """All indexes of the collection, ``specs``, with what the records written say
        about them (``multikey``), or ``None`` if nothing changed."""
        if not self._became_multikey:
            return None
        return [self.now(spec) for spec in specs]

    def now(self, spec: IndexSpec) -> IndexSpec:
        """``spec`` with what the records written say about it."""
        if spec.name not in self._became_multikey:
            return spec
        return replace(spec, multikey=True)


#: For writes that no index hears of. It has nothing to remember, so they all share it.
IDLE = IndexWriter("", None, None, ())  # type: ignore[arg-type]
