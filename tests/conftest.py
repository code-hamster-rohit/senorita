from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pytest
from hypothesis import HealthCheck, settings

import senorita

settings.register_profile("default", deadline=None)
settings.register_profile(
    "ci", deadline=None, max_examples=500, suppress_health_check=[HealthCheck.too_slow]
)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))

#: Small on-disk settings, so tests create clusters quickly.
DISK_CONFIG = senorita.Config().with_overrides(
    page_size=4096, cache_size="8MiB", wal_segment_size="1MiB"
)


@pytest.fixture(params=["memory", "btree"])
def cluster(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[senorita.Cluster]:
    """Every test using this fixture runs on both engines."""
    if request.param == "memory":
        c = senorita.open(config=senorita.Config())
    else:
        c = senorita.open(tmp_path / "cluster", create=True, config=DISK_CONFIG)
    with c:
        yield c


@pytest.fixture
def coll(cluster: senorita.Cluster) -> senorita.Collection:
    return cluster["shop"]["products"]
