"""The compiled extension, senorita._core."""

from __future__ import annotations

import threading

import pytest
from hypothesis import given
from hypothesis import strategies as st

import senorita
from senorita import _core

POLY = 0x82F63B78


def reference_crc32c(data: bytes) -> int:
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ POLY if crc & 1 else crc >> 1
    return crc ^ 0xFFFFFFFF


def test_version_matches_package() -> None:
    assert _core.__version__ == senorita.__version__


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        (b"", 0),
        (b"123456789", 0xE3069283),
        (bytes(32), 0x8A9136AA),
        (b"\xff" * 32, 0x62A8AB43),
        (bytes(range(32)), 0x46DD794E),
    ],
)
def test_known_vectors(data: bytes, expected: int) -> None:
    assert _core.crc32c(data) == expected


@given(st.binary(max_size=200))
def test_matches_reference(data: bytes) -> None:
    assert _core.crc32c(data) == reference_crc32c(data)


@given(st.binary(max_size=100), st.binary(max_size=100))
def test_incremental(a: bytes, b: bytes) -> None:
    assert _core.crc32c(b, _core.crc32c(a)) == _core.crc32c(a + b)


def test_accepts_bytearray() -> None:
    data = b"senorita"
    assert _core.crc32c(bytearray(data)) == _core.crc32c(data)


def test_large_input_releases_gil_and_stays_correct() -> None:
    data = bytes(range(256)) * 4096  # 1 MiB, above the GIL-release threshold
    expected = _core.crc32c(data)
    results: list[int] = []

    def work() -> None:
        results.append(_core.crc32c(data))

    threads = [threading.Thread(target=work) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results == [expected] * 4


def test_rejects_non_bytes() -> None:
    with pytest.raises(TypeError):
        _core.crc32c("text")  # type: ignore[arg-type]
