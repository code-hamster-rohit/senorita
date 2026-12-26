"""Which indexed fields have held a text (M7 design, step 7b).

``"office" in tags`` finds an element of a list, which has an entry in an
index, but also a part of a text, which has none. Only for a field that never
held a text does an index know every answer. So the first record with a text
leaves a note in the catalog, for its index and field, in the same commit. A
query asks for the note in the snapshot that it reads.

A writer that sees no note leaves one under a key that nobody else has. Two
transactions can both store the first text, and do not conflict: there are two
notes then. A note stays as long as the index does.

*Text* stands for everything in which ``in`` finds something, but for lists:
texts, bytes and dicts.
"""

from __future__ import annotations

from collections.abc import Iterable, Set
from typing import TYPE_CHECKING

from ..storage import Snapshot, TreeId, WriteBatch
from . import _catalog

if TYPE_CHECKING:
    from ._indexes import IndexSpec

__all__ = ["Known", "TextNotes", "only_lists"]

#: The fields of each index (its tree) for which a note is committed, as far as
#: writers have found out. They need not look again.
Known = dict[TreeId, frozenset[str]]

_NONE: frozenset[str] = frozenset()
_KNOWN = 4096


def only_lists(
    view: Snapshot, specs: Iterable[IndexSpec], fields: Set[str]
) -> frozenset[tuple[TreeId, str]]:
    """Of the ``fields``, those that never held a text, for each index (its
    tree) that has them."""
    return frozenset(
        (spec.tree, field)
        for spec in specs
        if spec.texts and spec.ready
        for field, _ in spec.fields
        if field in fields and not _catalog.has_texts(view, spec.tree, field)
    )


class TextNotes:
    """Leaves the notes of one write. ``committed`` is what ``view`` shows
    without what its own transaction wrote."""

    __slots__ = ("_batch", "_committed", "_done", "_known", "_view")

    def __init__(
        self, view: Snapshot, committed: Snapshot, batch: WriteBatch, known: Known
    ) -> None:
        self._view = view
        self._committed = committed
        self._batch = batch
        self._known = known
        self._done: set[tuple[TreeId, str]] = set()

    def saw(self, tree: TreeId, fields: Set[str]) -> None:
        """A record that is written holds a text in these ``fields`` of an index."""
        known = self._known.get(tree, _NONE)
        if fields <= known:
            return
        for field in fields - known:
            if (tree, field) in self._done:
                continue
            self._done.add((tree, field))
            if _catalog.has_texts(self._committed, tree, field):
                if len(self._known) >= _KNOWN:
                    self._known.clear()  # there may be dropped indexes among them
                self._known[tree] = self._known.get(tree, _NONE) | {field}
            elif self._view is self._committed or not _catalog.has_texts(self._view, tree, field):
                _catalog.put_texts(self._batch, tree, field)
