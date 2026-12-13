"""A persistent sorted map from bytes to bytes: the memory engine's trees.

It is a B+tree whose nodes never change once a snapshot may see them. A write
copies the nodes on the path from the root to the leaf it changes (path
copying) and shares every other node, so taking a snapshot is O(1) and a
write O(log n), however many snapshots are alive.

Writes made with the same ``owner`` token edit the nodes created under that
token in place, like Clojure's transients: a commit copies each path at most
once, however many keys it writes. Each commit uses a new token, so a node a
snapshot may hold is never edited.
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections.abc import Iterator
from itertools import islice
from typing import Any, Generic, TypeVar

__all__ = ["SortedMap"]

V = TypeVar("V")

#: Entries in a leaf, or children of a branch, before the node splits.
_MAX = 128


class _Node:
    """A leaf (``values`` set) or a branch (``children`` set).

    In a branch, ``children[i]`` holds the keys below ``keys[i]`` (and at or
    above ``keys[i - 1]``); the last child holds the rest.
    """

    __slots__ = ("children", "keys", "owner", "values")

    def __init__(
        self,
        keys: list[bytes],
        values: list[Any] | None,
        children: list[_Node] | None,
        owner: object,
    ) -> None:
        self.keys = keys
        self.values = values
        self.children = children
        self.owner = owner

    def editable(self, owner: object) -> _Node:
        """This node if ``owner`` created it, otherwise a copy that ``owner`` may edit."""
        if self.owner is owner:
            return self
        return _Node(
            self.keys.copy(),
            None if self.values is None else self.values.copy(),
            None if self.children is None else self.children.copy(),
            owner,
        )


def _empty(owner: object) -> _Node:
    return _Node([], [], None, owner)


def _get(node: _Node, key: bytes) -> Any:
    while node.children is not None:
        node = node.children[bisect_right(node.keys, key)]
    keys = node.keys
    i = bisect_left(keys, key)
    if i != len(keys) and keys[i] == key:
        assert node.values is not None
        return node.values[i]
    return None


def _split(node: _Node, owner: object) -> tuple[_Node, bytes]:
    """Move the upper half of an oversized node (owned by ``owner``) into a
    new right sibling. Returns the sibling and the separator above them."""
    if node.children is None:
        assert node.values is not None
        mid = len(node.keys) // 2
        right = _Node(node.keys[mid:], node.values[mid:], None, owner)
        del node.keys[mid:], node.values[mid:]
        return right, right.keys[0]
    mid = len(node.children) // 2
    separator = node.keys[mid - 1]
    right = _Node(node.keys[mid:], None, node.children[mid:], owner)
    del node.keys[mid - 1 :], node.children[mid:]
    return right, separator


def _insert(
    node: _Node, key: bytes, value: Any, owner: object
) -> tuple[_Node, _Node | None, bytes, bool]:
    """Set ``key``. Returns (the node, a new right sibling if it split, the
    separator for that sibling, whether the key is new)."""
    node = node.editable(owner)
    if node.children is None:
        assert node.values is not None
        i = bisect_left(node.keys, key)
        if i != len(node.keys) and node.keys[i] == key:
            node.values[i] = value
            return node, None, b"", False
        node.keys.insert(i, key)
        node.values.insert(i, value)
        size, added = len(node.keys), True
    else:
        i = bisect_right(node.keys, key)
        child, right, separator, added = _insert(node.children[i], key, value, owner)
        node.children[i] = child
        if right is None:
            return node, None, b"", added
        node.keys.insert(i, separator)
        node.children.insert(i + 1, right)
        size = len(node.children)
    if size <= _MAX:
        return node, None, b"", added
    right, separator = _split(node, owner)
    return node, right, separator, added


def _delete(node: _Node, key: bytes, owner: object) -> tuple[_Node | None, bool]:
    """Remove ``key``. Returns (the node, or ``None`` if it became empty;
    whether the key was there). Untouched nodes are returned as they are."""
    if node.children is None:
        i = bisect_left(node.keys, key)
        if i == len(node.keys) or node.keys[i] != key:
            return node, False
        if len(node.keys) == 1:
            return None, True
        node = node.editable(owner)
        assert node.values is not None
        del node.keys[i], node.values[i]
        return node, True
    i = bisect_right(node.keys, key)
    child, removed = _delete(node.children[i], key, owner)
    if not removed:
        return node, False
    node = node.editable(owner)
    assert node.children is not None
    if child is not None:
        node.children[i] = child
        return node, True
    # The child is empty: drop it, with the separator on its right (or on its
    # left, for the last child), so its key range joins a neighbour.
    del node.children[i]
    if not node.children:
        return None, True
    del node.keys[i if i < len(node.keys) else i - 1]
    return node, True


def _first_leaf(node: _Node, stack: list[tuple[_Node, int]], last: bool) -> _Node:
    """Descend to the first (or last) leaf under ``node``, recording the path."""
    while node.children is not None:
        i = len(node.children) - 1 if last else 0
        stack.append((node, i))
        node = node.children[i]
    return node


def _next_leaf(stack: list[tuple[_Node, int]], backward: bool) -> _Node | None:
    """The leaf after (or before) the one ``stack`` leads to, or ``None``."""
    while stack:
        branch, i = stack.pop()
        assert branch.children is not None
        i += -1 if backward else 1
        if 0 <= i < len(branch.children):
            stack.append((branch, i))
            return _first_leaf(branch.children[i], stack, backward)
    return None


def _forward(root: _Node, lo: bytes | None, hi: bytes | None) -> Iterator[tuple[bytes, Any]]:
    stack: list[tuple[_Node, int]] = []
    node = root
    while node.children is not None:
        i = 0 if lo is None else bisect_right(node.keys, lo)
        stack.append((node, i))
        node = node.children[i]
    start = 0 if lo is None else bisect_left(node.keys, lo)
    leaf: _Node | None = node
    while leaf is not None:
        keys, values = leaf.keys, leaf.values
        assert values is not None
        stop = len(keys) if hi is None else bisect_left(keys, hi)
        yield from zip(islice(keys, start, stop), islice(values, start, stop), strict=True)
        if stop < len(keys):
            return  # reached hi
        leaf, start = _next_leaf(stack, backward=False), 0


def _backward(root: _Node, lo: bytes | None, hi: bytes | None) -> Iterator[tuple[bytes, Any]]:
    stack: list[tuple[_Node, int]] = []
    node = root
    while node.children is not None:
        i = len(node.children) - 1 if hi is None else bisect_left(node.keys, hi)
        stack.append((node, i))
        node = node.children[i]
    stop = len(node.keys) if hi is None else bisect_left(node.keys, hi)
    leaf: _Node | None = node
    while leaf is not None:
        keys, values = leaf.keys, leaf.values
        assert values is not None
        start = 0 if lo is None else bisect_left(keys, lo)
        for i in range(stop - 1, start - 1, -1):
            yield keys[i], values[i]
        if start > 0:
            return  # reached lo
        leaf = _next_leaf(stack, backward=True)
        stop = 0 if leaf is None else len(leaf.keys)


class SortedMap(Generic[V]):
    """An immutable sorted map, except to the ``owner`` that last changed it.

    ``set`` and ``delete`` return the changed map. With the ``owner`` token
    that created this map they change it in place; with any other token they
    leave it untouched and return a new map sharing most of its nodes.
    """

    __slots__ = ("_owner", "_root", "_size")

    def __init__(self) -> None:
        self._root = _empty(None)
        self._size = 0
        self._owner: object = None

    def __len__(self) -> int:
        return self._size

    def get(self, key: bytes) -> V | None:
        value: V | None = _get(self._root, key)
        return value

    def scan(
        self, lo: bytes | None = None, hi: bytes | None = None, reverse: bool = False
    ) -> Iterator[tuple[bytes, V]]:
        """Entries with ``lo <= key < hi`` (``None``: unbounded), in key order."""
        return _backward(self._root, lo, hi) if reverse else _forward(self._root, lo, hi)

    def set(self, key: bytes, value: V, owner: object) -> SortedMap[V]:
        root, right, separator, added = _insert(self._root, key, value, owner)
        if right is not None:
            root = _Node([separator], None, [root, right], owner)
        return self._changed(root, self._size + added, owner)

    def delete(self, key: bytes, owner: object) -> tuple[SortedMap[V], bool]:
        """Remove ``key``; returns the map and whether the key was there."""
        root, removed = _delete(self._root, key, owner)
        if not removed:
            return self, False
        if root is None:
            root = _empty(owner)
        while root.children is not None and len(root.children) == 1:
            root = root.children[0]  # a branch with one child adds nothing
        return self._changed(root, self._size - 1, owner), True

    def _changed(self, root: _Node, size: int, owner: object) -> SortedMap[V]:
        out: SortedMap[V] = self if self._owner is owner else SortedMap()
        out._root, out._size, out._owner = root, size, owner
        return out
