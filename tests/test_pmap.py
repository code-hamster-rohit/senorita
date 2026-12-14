"""The persistent sorted map behind the memory engine's trees."""

from __future__ import annotations

import random

import pytest

from senorita.storage._pmap import _MAX, SortedMap, _Node


def check(m: SortedMap) -> None:
    """Structural invariants: sorted keys, separators that bound their
    children, leaves at one depth, no oversized nodes, and the right size."""
    depths: set[int] = set()
    count = 0

    def visit(node: _Node, lo: bytes | None, hi: bytes | None, depth: int) -> None:
        nonlocal count
        assert node.keys == sorted(node.keys)
        assert len(set(node.keys)) == len(node.keys)
        assert all((lo is None or k >= lo) and (hi is None or k < hi) for k in node.keys)
        if node.children is None:
            assert node.values is not None and len(node.values) == len(node.keys)
            assert len(node.keys) <= _MAX
            assert node.keys or node is m._root, "only an empty root leaf may be empty"
            depths.add(depth)
            count += len(node.keys)
            return
        assert len(node.children) == len(node.keys) + 1 <= _MAX
        bounds = [lo, *node.keys, hi]
        for i, child in enumerate(node.children):
            visit(child, bounds[i], bounds[i + 1], depth + 1)

    visit(m._root, None, None, 0)
    assert len(depths) <= 1, "leaves at different depths"
    assert count == len(m)


def contents(m: SortedMap) -> dict[bytes, bytes]:
    return dict(m.scan())


@pytest.mark.parametrize("seed", range(4))
def test_random_changes_match_a_dict_and_never_touch_old_versions(seed: int) -> None:
    rng = random.Random(seed)
    current = SortedMap()
    model: dict[bytes, bytes] = {}
    # Old versions of the map, with what each must still contain.
    kept: list[tuple[SortedMap, dict[bytes, bytes]]] = []
    owner = object()
    for step in range(3000):
        if rng.random() < 0.02:
            kept.append((current, dict(model)))
            owner = object()  # a snapshot ends the transient edits of this owner
        elif rng.random() < 0.2:
            owner = object()
        key = b"%04d" % rng.randrange(600)
        if rng.random() < 0.65:
            value = b"%d" % step
            current = current.set(key, value, owner)
            model[key] = value
        else:
            current, removed = current.delete(key, owner)
            assert removed == (key in model)
            model.pop(key, None)
        assert current.get(key) == model.get(key)
    check(current)
    assert contents(current) == model
    for old, want in kept:
        check(old)
        assert contents(old) == want
        assert len(old) == len(want)


def test_scans_honour_bounds_in_both_directions() -> None:
    rng = random.Random(7)
    m = SortedMap()
    owner = object()
    keys = sorted({b"%05d" % rng.randrange(100_000) for _ in range(5000)})
    for key in keys:
        m = m.set(key, key, owner)
    check(m)
    probes = [None, b"", b"0", b"5", b"99999", b"zzz", *rng.sample(keys, 20)]
    for lo in probes:
        for hi in probes:
            want = [k for k in keys if (lo is None or k >= lo) and (hi is None or k < hi)]
            assert [k for k, _ in m.scan(lo, hi)] == want, (lo, hi)
            assert [k for k, _ in m.scan(lo, hi, reverse=True)] == want[::-1], (lo, hi)


def test_growing_and_emptying_a_deep_tree() -> None:
    m = SortedMap()
    owner = object()
    n = 40_000  # two levels of branches above the leaves
    for i in range(n):
        m = m.set(i.to_bytes(4, "big"), b"v", owner)
    check(m)
    assert len(m) == n
    snapshot = m
    owner = object()
    order = list(range(n))
    random.Random(1).shuffle(order)
    for i in order:
        m, removed = m.delete(i.to_bytes(4, "big"), owner)
        assert removed
    check(m)
    assert len(m) == 0 and list(m.scan()) == []
    assert m.get((5).to_bytes(4, "big")) is None
    # The version taken before the deletes is intact.
    check(snapshot)
    assert len(snapshot) == n
    assert [k for k, _ in snapshot.scan(None, (3).to_bytes(4, "big"))] == [
        i.to_bytes(4, "big") for i in range(3)
    ]


def test_one_owner_edits_in_place_and_others_copy() -> None:
    owner = object()
    a = SortedMap().set(b"k", b"1", owner)
    assert a.set(b"k", b"2", owner) is a  # same owner: edited in place
    b = a.set(b"k", b"3", object())
    assert b is not a and a.get(b"k") == b"2" and b.get(b"k") == b"3"
    c, removed = b.delete(b"missing", object())
    assert c is b and not removed  # nothing to delete: nothing copied
