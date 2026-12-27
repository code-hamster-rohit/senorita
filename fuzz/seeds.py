"""Write the seeds of the fuzz targets' corpora (M7 design, step 6).

Usage, in the development environment, from the checkout::

    python fuzz/seeds.py

Each target gets inputs in the form its harness reads (``fuzz/src``), made
from the 1.0.0 compatibility fixtures (``tests/compat/1.0.0``) and from
records that ``senorita`` encodes. Each file is named by the SHA-1 of its
contents, as libFuzzer names what it adds, so running this again adds nothing
twice. The long run (``run.py``) starts from these.
"""

from __future__ import annotations

import hashlib
import struct
from collections.abc import Iterator
from itertools import batched
from pathlib import Path
from typing import Any

from senorita import _codec, _keys, ejson

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "compat" / "1.0.0"
CORPUS = ROOT / "fuzz" / "corpus"
PAGE = 4096
#: Crockford's base 32, as the recovery key writes it (crypto/recovery.rs).
ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def u16(n: int) -> bytes:
    return struct.pack("<H", n)


def u32(n: int) -> bytes:
    return struct.pack("<I", n)


def piece(data: bytes) -> bytes:
    """``Input::piece``: the length, then the bytes."""
    return u16(len(data)) + data


def pages(path: Path) -> Iterator[bytes]:
    data = path.read_bytes()
    for at in range(0, len(data) - PAGE + 1, PAGE):
        yield data[at : at + PAGE]


def records(limit: int = 40) -> list[bytes]:
    """Some of the fixture's records, encoded: each line of ``expected.ndjson``
    that holds a record has it under ``record``, in extended JSON."""
    out = []
    for line in (FIXTURES / "expected.ndjson").read_text(encoding="utf-8").splitlines():
        record = ejson.loads(line).get("record")
        if record is not None and len(out) < limit:
            out.append(_codec.encode_record(record))
    out.append(_codec.encode_record({}))
    out.append(_codec.encode_record({"a": [1, 2.5, "x", None, True], "b": {"c": b"\x00"}}))
    return out


def wide() -> Iterator[dict[str, Any]]:
    """Records with a long list and a dict of many fields, in no order.

    From 21, 33 and 64 on, the standard library of Rust sorts in other ways, and a
    fuzzer needs hours to get there by itself."""
    for count in (33, 64, 150):
        order = [n * 7919 % count for n in range(count)]
        yield {"a": order, "b": {f"f{n}": None for n in order}}


def recovery_key(secret: bytes) -> str:
    """``recovery::format``: the secret and 12 bits of checksum, in groups of four."""
    check = hashlib.sha256(b"senorita recovery key" + secret).digest()
    bits = int.from_bytes(secret + bytes([check[0], check[1] & 0xF0]), "big")
    total = 8 * (len(secret) + 2)
    chars = [ALPHABET[(bits >> (total - 5 * (i + 1))) & 31] for i in range(28)]
    return "-".join("".join(chars[i : i + 4]) for i in range(0, 28, 4))


def conditions() -> Iterator[bytes]:
    """Programs for the matcher, as ``program`` in extension.rs reads them."""
    name = bytes([0]) + piece(b"name")
    key = piece(_keys.encode_key("a"))
    yield bytes([8]) + name + piece(bytes([6, 8]))  # type: a text or a list
    yield bytes([9]) + name + key + bytes([2]) + piece(b"a") + bytes([1]) + piece(b"a")  # contains
    yield bytes([9]) + name + piece(_keys.encode_key(b"a")) + bytes([0, 2]) + piece(b"a")
    yield bytes([10]) + name + bytes([1])  # truthy
    yield bytes([11]) + name + bytes([1])  # regex
    longer = bytes([5, 1, 0]) + piece(b"n") + piece(_keys.encode_key(2)) + bytes([0])
    yield bytes([12]) + name + longer  # length


def queries() -> Iterator[bytes]:
    """Queries for the grouper, as ``Maker`` in agree.py reads them."""
    a, b, c = (bytes([1, i]) for i in range(3))  # the first paths in the records
    field = bytes([0])
    yield bytes([1, 0]) + field + a + bytes([1, 0, 3, 1])  # by one field, and {"$sum": 1}
    yield bytes([1, 0, 6, 2]) + field + a + field + b + bytes([1, 1]) + field + c  # by two
    yield bytes([1, 1, 0]) + b + field + b + bytes([2, 4]) + field + a + bytes([5, 4, 1])  # unwound
    yield bytes([1, 0]) + field + a + bytes([1, 0, 7, 2, 1]) + field + b + field + c  # a product
    for word in range(6):
        yield bytes([0, 1]) + a + bytes([word]) + b


def fields() -> Iterator[bytes]:
    """The fields of an index, as ``entries`` in agree.py reads them."""
    a, b, c = (bytes([1, i]) for i in range(3))  # the first paths in the record
    yield bytes([0]) + a + bytes([0, 0])
    yield bytes([0]) + b + bytes([1, 1])  # descending, and unique
    yield bytes([1]) + a + bytes([0]) + c + bytes([1, 0])
    yield bytes([2]) + c + bytes([1]) + b + bytes([0]) + bytes([0]) + piece(b"b.c") + bytes([0, 1])


def seeds() -> dict[str, list[bytes]]:
    plain_data = FIXTURES / "plain" / "data.sdb"
    segments = sorted((FIXTURES / "plain" / "wal").glob("*.wal"))
    archived = sorted((FIXTURES / "archive" / "plain").glob("*/*.wal"))
    keys = [FIXTURES / "encrypted" / "KEYS", FIXTURES / "encrypted" / "KEYS.bak"]
    encoded = records()
    many = [_codec.encode_record(record) for record in wide()]
    nodes = [page for page in pages(plain_data) if page[4] in (3, 4)]
    data = plain_data.read_bytes()
    out: dict[str, list[bytes]] = {
        "data_file": [data, data[: 8 * PAGE]],
        "node": [bytes([page[4] == 4]) + piece(b"") + page for page in nodes[:16]],
        "wal_segment": [path.read_bytes() for path in [*segments, *archived[:2]]],
        "store": [
            # Puts, a checkpoint, more puts, then a crash that loses nothing synced.
            b"".join(bytes([0]) + piece(b"k%d" % i) + piece(b"v" * 40) for i in range(6))
            + bytes([3])
            + b"".join(bytes([0]) + piece(b"k%d" % i) + piece(b"w" * 900) for i in range(6))
            + bytes([0]),
            # A commit record of the harness's own making, with a whole page.
            bytes([0])
            + piece(b"key")
            + piece(b"value")
            + bytes([5, 0])
            + u16(2)
            + bytes([1])
            + piece(b"\x00" * 64)
            + bytes([1]),
            # A raw record of another kind.
            bytes([4, 0, 7]) + piece(b"not a commit") + bytes([1]),
        ],
        "delta": [
            bytes([1]) + u32(0) + piece(u32(100) + u32(3) + b"abc") + b"\x00" * 200,
            bytes([1]) + u32(0) + piece(u32(4) + u32(1) + b"\x63"),
        ],
        "keyfile": [bytes([0]) + path.read_bytes() for path in keys]
        + [bytes([2]) + keys[0].read_bytes()],
        "recovery_key": [
            recovery_key(bytes(16)).encode(),
            recovery_key(bytes(range(16))).encode().lower(),
            b"0000-0000-0000-0000-0000-0000-0000",
        ],
        "backup": [
            bytes([1]) + u32(100) + bytes([0xFF]),
            # The id of the third page, far past the end of the data (finding 7).
            bytes([1]) + u32(16 + 2 * (8 + PAGE) + 5) + bytes([1]),
            bytes([0]) + (FIXTURES / "backups" / "plain-incremental" / "pages.sdb").read_bytes(),
        ],
        "archive": [bytes([0, 1]) + u32(40) + bytes([7]), bytes([1, 0]) + archived[0].read_bytes()],
        "salvage": [piece(data[: 15 * PAGE]) + piece(segments[0].read_bytes()[: 32 * 1024])],
        "mvcc_keys": [
            struct.pack("<Q", 5) + piece(b"a\x00b") + b"a",
            struct.pack("<Q", 2**63) + piece(b"") + b"\x00\x00\x01",
        ],
        "record": encoded + many,
        "fields": [bytes([1, 1]) + piece(b"name") + record for record in encoded[:8]],
        "matcher": [
            # ("eq", ["name"], key, False, None) on each record.
            bytes([3, 0]) + piece(b"name") + piece(_keys.encode_key("x")) + bytes([0, 0]) + record
            # The last one says that its dict has four billion entries.
            for record in [
                *encoded[:8],
                b"\x01\x09" + u32(1) + u32(4) + b"name" + b"\x09" + u32(2**32 - 1),
            ]
        ]
        # The same for a dict of many fields, on its own record.
        + [
            bytes([3, 0]) + piece(b"b") + piece(_keys.encode_key(record["b"])) + bytes([0, 0]) + raw
            for record, raw in zip(wide(), many, strict=True)
        ]
        # The conditions that came with the simple syntax, on two records each.
        + [condition + record for condition in conditions() for record in encoded[:2]],
        "keys": encoded + many,
        "group": [
            bytes([2]) + b"".join(map(piece, some)) + query
            for some in batched([raw for raw in encoded if len(raw) <= 1000][:9], 3, strict=True)
            for query in queries()
        ],
        "entries": [
            piece(raw) + some for raw in encoded + many if len(raw) <= 4000 for some in fields()
        ],
    }
    return out


def main() -> None:
    for target, inputs in seeds().items():
        folder = CORPUS / target
        folder.mkdir(parents=True, exist_ok=True)
        for data in inputs:
            (folder / hashlib.sha1(data).hexdigest()).write_bytes(data)
        print(f"{target}: {len(list(folder.iterdir()))} inputs")


if __name__ == "__main__":
    main()
