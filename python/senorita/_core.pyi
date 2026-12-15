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
        durability: str = "group",
        sync_interval: float = 0.1,
        encryption: tuple[str, bytes | None, str | None, str] | None = None,
    ) -> None:
        """``encryption``: the key provider, its passphrase or key, a recovery
        key to open the cluster with instead, and the cipher of a new one."""
    @property
    def closed(self) -> bool: ...
    # Reads see the state as of ``ts`` (from ``snapshot()``), or as of the
    # newest visible commit when ``ts`` is None.
    def get(self, tree: int, key: bytes, ts: int | None = None) -> bytes | None: ...
    def scan(
        self,
        tree: int,
        lo: bytes | None = None,
        hi: bytes | None = None,
        reverse: bool = False,
        limit: int | None = None,
        ts: int | None = None,
    ) -> list[tuple[bytes, bytes]]: ...
    def chunk(
        self,
        tree: int,
        lo: bytes | None,
        hi: bytes | None,
        reverse: bool,
        limit: int,
        max_bytes: int,
        ts: int | None = None,
    ) -> tuple[list[tuple[bytes, bytes]], bool]:
        """``scan``, stopping once the entries read hold ``max_bytes``.
        Returns (entries, whether it stopped early)."""
    def get_many(
        self,
        tree: int,
        keys: list[bytes],
        ts: int | None = None,
        max_bytes: int | None = None,
    ) -> list[bytes | None]:
        """With ``max_bytes``, covers only the first keys once their values
        hold that much (at least one)."""
    def index_fetch(
        self,
        index: int,
        primary: int,
        ranges: list[tuple[bytes | None, bytes | None]],
        reverse: bool,
        dedupe: bool,
        limit: int | None = None,
        ts: int | None = None,
    ) -> tuple[list[tuple[bytes, bytes]], int]: ...
    def count(self, tree: int, ts: int | None = None) -> int: ...
    def count_from(
        self, tree: int, start: bytes | None, budget: int, ts: int | None = None
    ) -> tuple[int, bytes | None]:
        """Part of ``count``: (keys counted, key to go on from or None)."""
    def snapshot(self) -> tuple[int, int]:
        """Register a snapshot: returns (snapshot id, timestamp)."""
    def release(self, snapshot_id: int) -> bool: ...
    def commit(
        self,
        ops: list[tuple[int, int, bytes | None, bytes | None]],
        read_ts: int | None = None,
        durability: str | None = None,
    ) -> int:
        """Commit atomically; returns the commit timestamp. ``durability``
        ("group" or "relaxed") overrides the engine's mode for this commit."""
    def vacuum(self, budget: int = 10_000) -> dict[str, Any]: ...
    def checkpoint(self) -> None: ...
    def encryption(self) -> dict[str, Any] | None:
        """How the cluster is encrypted: ``cipher``, ``key_provider``,
        ``recovery_key``, ``data_key`` and ``rotating``; ``None`` if it is not."""
    def set_key_source(self, provider: str, secret: bytes | None) -> None: ...
    def create_recovery_key(self) -> str: ...
    def rotate_master_key(self, provider: str, secret: bytes | None) -> str | None: ...
    def rotate_data_key(self) -> None: ...
    def enable_encryption(self, provider: str, secret: bytes | None, cipher: str) -> None: ...
    def reencrypt_step(self, budget: int) -> tuple[int, int, bool]:
        """Returns (pages looked at, all pages, whether it is finished)."""
    def check(self) -> dict[int, int]: ...
    def stats(self) -> dict[str, Any]: ...
    def close(self) -> None: ...

class Regex:
    """A linear-time regular expression (Rust ``regex`` syntax; flags i, m, s, x)."""

    def __init__(self, pattern: str, flags: str = "", max_length: int = 4096) -> None: ...
    def is_match(self, text: str) -> bool: ...
    @property
    def pattern(self) -> str: ...
    @property
    def flags(self) -> str: ...
