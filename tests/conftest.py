from __future__ import annotations

import os
from collections.abc import Iterator

import pytest
from hypothesis import HealthCheck, settings

import senorita

settings.register_profile("default", deadline=None)
settings.register_profile(
    "ci", deadline=None, max_examples=500, suppress_health_check=[HealthCheck.too_slow]
)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))


@pytest.fixture
def cluster() -> Iterator[senorita.Cluster]:
    with senorita.open(config=senorita.Config()) as c:
        yield c


@pytest.fixture
def coll(cluster: senorita.Cluster) -> senorita.Collection:
    return cluster["shop"]["products"]
