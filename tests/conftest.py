from __future__ import annotations

import inspect
import logging
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from hypothesis import HealthCheck, settings

import senorita

from ._async_bridge import Bridge, SyncCluster, assert_loop_never_blocked, run_in_debug_loop

settings.register_profile("default", deadline=None)
settings.register_profile(
    "ci", deadline=None, max_examples=500, suppress_health_check=[HealthCheck.too_slow]
)
#: The long fuzzing run of tests/test_fuzz.py (M7 design, step 6). Hypothesis keeps
#: every example it tried in memory, so for more of them, run it again with other
#: seeds (``--hypothesis-seed``): 100,000 at once take gigabytes.
settings.register_profile(
    "fuzz", deadline=None, max_examples=10_000, suppress_health_check=[HealthCheck.too_slow]
)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))

#: Small on-disk settings, so tests create clusters quickly.
DISK_CONFIG = senorita.Config().with_overrides(
    page_size=4096, cache_size="8MiB", wal_segment_size="1MiB", encryption="none"
)
#: The same, encrypted. The key is in the environment, also for child processes.
ENCRYPTED_CONFIG = DISK_CONFIG.with_overrides(encryption="auto", key_provider="env")
os.environ["SENORITA_MASTER_KEY"] = senorita.generate_key()


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers", "sync_only: run only through the sync API, not the async variants"
    )


class _Errors(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.ERROR)
        self.found: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.found.append(self.format(record))


@pytest.fixture(autouse=True)
def no_error_is_lost() -> Iterator[None]:
    """If nobody asks a task or a callback for its error, asyncio only logs it, once
    the task is collected. So that fails a test: this one, or one soon after it."""
    log, errors = logging.getLogger("asyncio"), _Errors()
    log.addHandler(errors)
    try:
        yield
    finally:
        log.removeHandler(errors)
    assert not errors.found, "\n".join(errors.found)


@pytest.hookimpl(tryfirst=True)
def pytest_pyfunc_call(pyfuncitem: pytest.Function) -> bool | None:
    """Run ``async def`` tests in a fresh event loop in debug mode. A storage
    engine call on the loop's thread, or a callback that blocks the loop,
    fails the test: the async API must never block its loop."""
    if not inspect.iscoroutinefunction(pyfuncitem.obj):
        return None
    names = inspect.signature(pyfuncitem.obj).parameters
    run_in_debug_loop(pyfuncitem.obj(**{name: pyfuncitem.funcargs[name] for name in names}))
    return True


@pytest.fixture(params=["memory", "btree", "encrypted", "memory-async", "btree-async"])
def cluster(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[senorita.Cluster]:
    """Every test using this fixture runs on both engines, on encrypted files,
    and through the async API too (driven by ``tests/_async_bridge.py``), so
    none of them can drift apart."""
    engine, _, api = request.param.partition("-")
    if api:
        if request.node.get_closest_marker("sync_only"):
            pytest.skip("tests the sync API only")
        with _async_cluster(engine, tmp_path) as bridged:
            yield bridged  # type: ignore[misc]
        return
    if engine == "memory":
        c = senorita.open_cluster(config=senorita.Config())
    else:
        config = ENCRYPTED_CONFIG if engine == "encrypted" else DISK_CONFIG
        c = senorita.open_cluster(tmp_path / "cluster", create=True, config=config)
    with c:
        yield c


@contextmanager
def _async_cluster(engine: str, tmp_path: Path) -> Iterator[SyncCluster]:
    """An async cluster behind the sync API, on a debug-mode loop of its own."""
    bridge = Bridge()
    try:
        if engine == "memory":
            opening = senorita.open_async(config=senorita.Config())
        else:
            opening = senorita.open_async(tmp_path / "cluster", create=True, config=DISK_CONFIG)
        with SyncCluster(bridge, bridge.run(opening)) as c:
            yield c
    finally:
        bridge.close()
    assert_loop_never_blocked(bridge.slow)


@pytest.fixture
def coll(cluster: senorita.Cluster) -> senorita.Collection:
    return cluster["shop"]["products"]
