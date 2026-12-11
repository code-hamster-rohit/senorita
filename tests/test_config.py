from __future__ import annotations

from pathlib import Path

import pytest

import senorita
from senorita.config import Config, parse_size
from senorita.errors import ConfigurationError


@pytest.mark.parametrize(
    ("text", "expected"),
    [("16MiB", 16 * 2**20), ("512KB", 512_000), ("1024", 1024), (" 2 gib ", 2 * 2**30), (7, 7)],
)
def test_parse_size(text: str | int, expected: int) -> None:
    assert parse_size(text) == expected


@pytest.mark.parametrize("bad", ["", "12 parsecs", "-1", -1, True, 1.5])
def test_parse_size_rejects(bad: object) -> None:
    with pytest.raises(ConfigurationError):
        parse_size(bad)  # type: ignore[arg-type]


def test_defaults() -> None:
    cfg = Config()
    assert cfg.engine == "memory"
    assert cfg.max_record_size == 16 * 2**20
    assert cfg.max_nesting_depth == 100
    assert cfg.naive_datetime == "reject"


def test_planned_engine_gives_a_clear_error() -> None:
    with pytest.raises(ConfigurationError, match="M1"):
        Config(engine="btree")


def test_precedence_code_over_env_over_file(tmp_path: Path) -> None:
    toml = tmp_path / "senorita.toml"
    toml.write_text(
        '[limits]\nmax_record_size = "1MiB"\nmax_nesting_depth = 50\n'
        '[data]\nnaive_datetime = "utc"\n',
        encoding="utf-8",
    )
    env = {"SENORITA_LIMITS__MAX_NESTING_DEPTH": "40", "SENORITA_ADMIN_PASSWORD": "ignored"}
    cfg = Config.load(toml, env=env, max_record_size="2MiB")
    assert cfg.max_record_size == 2 * 2**20  # code
    assert cfg.max_nesting_depth == 40  # env
    assert cfg.naive_datetime == "utc"  # file


def test_future_options_warn_but_load(tmp_path: Path) -> None:
    toml = tmp_path / "senorita.toml"
    toml.write_text('[durability]\nmode = "group"\n', encoding="utf-8")
    with pytest.warns(UserWarning, match="not supported"):
        cfg = Config.load(toml)
    assert cfg == Config()


def test_invalid_toml(tmp_path: Path) -> None:
    toml = tmp_path / "senorita.toml"
    toml.write_text("[limits\n", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="invalid TOML"):
        Config.load(toml)


def test_unknown_override() -> None:
    with pytest.raises(ConfigurationError, match="unknown configuration option"):
        Config.load(no_such_option=1)


@pytest.mark.parametrize("depth", [0, 501])
def test_depth_bounds(depth: int) -> None:
    with pytest.raises(ConfigurationError):
        Config(max_nesting_depth=depth)


def test_open_directory_is_refused_until_m1() -> None:
    with pytest.raises(ConfigurationError, match="M1"):
        senorita.open("./data", create=True)


def test_open_memory_with_overrides() -> None:
    with senorita.open(":memory:", config=Config(), max_nesting_depth=5) as cluster:
        assert cluster.config.max_nesting_depth == 5
