"""The tests find the setup file, wherever they are started."""

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def setup_file(monkeypatch):
    monkeypatch.setenv("SENORITA_CONFIG", str(Path(__file__).parent / "senorita.toml"))
