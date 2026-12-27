"""The metadata of the package: one version everywhere (M7 design, step 4;
docs/versioning.md), and the licenses (step 11)."""

from __future__ import annotations

import importlib.metadata
import re
import tomllib
from pathlib import Path

import senorita

ROOT = Path(__file__).resolve().parent.parent


def test_the_version_is_the_same_everywhere() -> None:
    version = senorita.__version__
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    lock = tomllib.loads((ROOT / "Cargo.lock").read_text(encoding="utf-8"))
    crates = {p["name"]: p["version"] for p in lock["package"] if p["name"].startswith("senorita")}
    assert pyproject["project"]["version"] == version
    assert cargo["workspace"]["package"]["version"] == version
    assert crates == {"senorita-core": version, "senorita-python": version}
    installed = importlib.metadata.version("senorita")
    assert installed == version, "the installed metadata is older: pip install -e ."
    changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    assert f"\n## [{version}]" in changelog, "the changelog has no entry for this version"


def test_the_package_brings_its_licenses() -> None:
    """The license, and the notices that those of the compiled-in crates ask for."""
    installed = importlib.metadata.distribution("senorita")
    names = installed.metadata.get_all("License-File")
    assert names == ["LICENSE", "THIRD-PARTY-NOTICES.txt"], "older metadata: pip install -e ."
    for name in names:
        text = (ROOT / name).read_text(encoding="utf-8")
        assert (installed.read_text(f"licenses/{name}") or "").splitlines() == text.splitlines()
        assert "Apache License" in text


def test_the_version_is_semantic() -> None:
    assert re.fullmatch(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)", senorita.__version__)
