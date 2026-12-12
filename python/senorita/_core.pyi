"""Type stubs for the compiled extension (crates/senorita-python)."""

from typing import Any

__version__: str

def crc32c(data: bytes | bytearray, crc: int = 0) -> int:
    """CRC32C (Castagnoli) of ``data``, optionally continuing from ``crc``."""

class BTreeEngine:
    def __init__(
        self,
        path: str,
        *,
        create: bool,
        page_size: int,
        cache_pages: int,
        wal_segment_size: int,
        checkpoint_wal_size: int,
        owner: str,
    ) -> None: ...
    @property
    def closed(self) -> bool: ...
    def get(self, tree: int, key: bytes) -> bytes | None: ...
    def scan(
        self,
        tree: int,
        lo: bytes | None = None,
        hi: bytes | None = None,
        reverse: bool = False,
        limit: int | None = None,
    ) -> list[tuple[bytes, bytes]]: ...
    def get_many(self, tree: int, keys: list[bytes]) -> list[bytes | None]: ...
    def index_fetch(
        self,
        index: int,
        primary: int,
        ranges: list[tuple[bytes | None, bytes | None]],
        reverse: bool,
        dedupe: bool,
        limit: int | None = None,
    ) -> tuple[list[tuple[bytes, bytes]], int]: ...
    def count(self, tree: int) -> int: ...
    def apply(self, ops: list[tuple[int, int, bytes | None, bytes | None]]) -> int: ...
    def checkpoint(self) -> None: ...
    def check(self) -> dict[int, int]: ...
    def stats(self) -> dict[str, Any]: ...
    def close(self) -> None: ...

class Regex:
    """A linear-time regular expression (Rust ``regex`` syntax; flags i, m, s, x)."""

    def __init__(self, pattern: str, flags: str = "") -> None: ...
    def is_match(self, text: str) -> bool: ...
    @property
    def pattern(self) -> str: ...
    @property
    def flags(self) -> str: ...
