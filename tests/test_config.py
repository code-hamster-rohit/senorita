from __future__ import annotations

from pathlib import Path

import pytest

import senorita
from senorita._config import Config, parse_duration, parse_size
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
    assert cfg.engine == "auto"
    assert cfg.page_size == 16384
    assert cfg.cache_size == 64 * 2**20
    assert cfg.max_record_size == 16 * 2**20
    assert cfg.max_nesting_depth == 100
    assert cfg.naive_datetime == "reject"
    assert (cfg.strict_values, cfg.encryption, cfg.key_provider) == (True, "auto", None)


def test_encryption_settings(tmp_path: Path) -> None:
    toml = tmp_path / "senorita.toml"
    toml.write_text(
        '[security]\nencryption = "xchacha20-poly1305"\nkey_provider = "keyring"\n',
        encoding="utf-8",
    )
    cfg = Config.load(toml, env={"SENORITA_SECURITY__KEY_PROVIDER": "env"})
    assert (cfg.encryption, cfg.key_provider) == ("xchacha20-poly1305", "env")
    for bad in ({"encryption": "a passphrase"}, {"key_provider": "a passphrase"}):
        with pytest.raises(ConfigurationError, match="must be one of") as caught:
            Config().with_overrides(**bad)
        assert "a passphrase" not in str(caught.value)  # it may be a real one


def test_settings_for_operations(tmp_path: Path) -> None:
    cfg = Config()
    assert (cfg.checkpoint_interval, cfg.scrub_interval) == (300, 7 * 86400)
    assert (cfg.min_free_space, cfg.wal_archive) == (256 * 2**20, None)
    assert (cfg.slow_query_threshold, cfg.redact_literals) == (0.1, True)
    toml = tmp_path / "senorita.toml"
    toml.write_text(
        '[storage]\nmin_free_space = "1GiB"\nscrub_interval = "30d"\n'
        '[durability]\ncheckpoint_interval = "1m"\n'
        '[backup]\nwal_archive = "D:/archive"\n'
        '[observability]\nslow_query_threshold = "250ms"\nredact_literals = false\n',
        encoding="utf-8",
    )
    cfg = Config.load(toml)
    assert (cfg.min_free_space, cfg.scrub_interval) == (2**30, 30 * 86400)
    assert (cfg.checkpoint_interval, cfg.wal_archive) == (60, "D:/archive")
    assert (cfg.slow_query_threshold, cfg.redact_literals) == (0.25, False)
    assert Config.load(toml, env={"SENORITA_BACKUP__WAL_ARCHIVE": ""}).wal_archive is None
    wrong: list[dict[str, object]] = [
        {"redact_literals": "no"},
        {"wal_archive": Path("archive")},
        {"scrub_interval": 0},
        {"min_free_space": -1},
        {"checkpoint_interval": "often"},
    ]
    for bad in wrong:
        with pytest.raises(ConfigurationError):
            Config().with_overrides(**bad)


def test_an_unknown_engine_gives_a_clear_error() -> None:
    with pytest.raises(ConfigurationError, match=r"unknown engine 'lsm'.*btree"):
        Config(engine="lsm")


@pytest.mark.parametrize(
    "bad",
    [
        {"page_size": 1000},
        {"page_size": 2048},
        {"page_size": 131072},
        {"cache_size": 4096},
        {"wal_segment_size": 1000},
    ],
)
def test_storage_bounds(bad: dict[str, int]) -> None:
    with pytest.raises(ConfigurationError):
        Config(**bad)  # type: ignore[arg-type]


def test_size_strings_everywhere() -> None:
    cfg = Config().with_overrides(cache_size="128MiB", page_size="8KiB")
    assert (cfg.cache_size, cfg.page_size) == (128 * 2**20, 8192)


def test_precedence_code_over_env_over_file(tmp_path: Path) -> None:
    toml = tmp_path / "senorita.toml"
    toml.write_text(
        '[limits]\nmax_record_size = "1MiB"\nmax_nesting_depth = 50\n'
        '[data]\nnaive_datetime = "utc"\n',
        encoding="utf-8",
    )
    env = {"SENORITA_LIMITS__MAX_NESTING_DEPTH": "40", "SENORITA_APP_NAME": "ignored"}
    cfg = Config.load(toml, env=env, max_record_size="2MiB")
    assert cfg.max_record_size == 2 * 2**20  # code
    assert cfg.max_nesting_depth == 40  # env
    assert cfg.naive_datetime == "utc"  # file


def test_future_options_warn_but_load(tmp_path: Path) -> None:
    toml = tmp_path / "senorita.toml"
    toml.write_text("[server]\nport = 7700\n", encoding="utf-8")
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


def test_engine_and_path_must_agree(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="needs a folder"):
        senorita.open_cluster(engine="btree")
    with pytest.raises(ConfigurationError, match="nothing on disk"):
        senorita.open_cluster(tmp_path / "c", create=True, engine="memory")


def test_open_memory_with_overrides() -> None:
    with senorita.open_cluster(":memory:", config=Config(), max_nesting_depth=5) as cluster:
        assert cluster.config.max_nesting_depth == 5


@pytest.mark.parametrize(
    ("text", "expected"),
    [("60s", 60.0), ("5m", 300.0), ("500ms", 0.5), ("1h", 3600.0), (2, 2.0), ("1.5", 1.5)],
)
def test_parse_duration(text: str | float, expected: float) -> None:
    assert parse_duration(text) == expected


@pytest.mark.parametrize(
    "bad",
    [
        *("0s", "-1s", "soon", True, -3, float("nan")),
        pytest.param(10**5000, id="too large"),
        pytest.param(-(10**5000), id="too small"),
    ],
)
def test_parse_duration_rejects(bad: object) -> None:
    with pytest.raises(ConfigurationError):
        parse_duration(bad)  # type: ignore[arg-type]


def test_transaction_limits_from_a_file(tmp_path: Path) -> None:
    toml = tmp_path / "senorita.toml"
    toml.write_text(
        '[transactions]\nmax_txn_duration = "2m"\nmax_write_set = "1MiB"\n', encoding="utf-8"
    )
    config = Config.load(toml)
    assert (config.max_txn_duration, config.max_write_set) == (120.0, 2**20)


def test_cursor_idle_timeout(tmp_path: Path) -> None:
    assert Config().cursor_idle_timeout == 600.0  # 10 minutes, as in MongoDB
    toml = tmp_path / "senorita.toml"
    toml.write_text('[limits]\ncursor_idle_timeout = "15m"\n', encoding="utf-8")
    assert Config.load(toml).cursor_idle_timeout == 900.0
    env = {"SENORITA_LIMITS__CURSOR_IDLE_TIMEOUT": "30s"}
    assert Config.load(toml, env=env).cursor_idle_timeout == 30.0
    assert Config().with_overrides(cursor_idle_timeout="500ms").cursor_idle_timeout == 0.5


def test_durability_modes(tmp_path: Path) -> None:
    assert (Config().durability, Config().sync_interval) == ("group", 0.1)
    toml = tmp_path / "senorita.toml"
    toml.write_text('[durability]\nmode = "relaxed"\nsync_interval = "250ms"\n', encoding="utf-8")
    config = Config.load(toml)
    assert (config.durability, config.sync_interval) == ("relaxed", 0.25)
    assert Config.load(toml, env={"SENORITA_DURABILITY__MODE": "group"}).durability == "group"
    with pytest.raises(ConfigurationError, match="'strict' was dropped"):
        Config(durability="strict")  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="durability must be one of"):
        Config.load(durability="fast")


@pytest.mark.parametrize("name", ["max_txn_duration", "cursor_idle_timeout", "sync_interval"])
@pytest.mark.parametrize("bad", [0, -1.0, float("nan")])
def test_durations_must_be_positive(name: str, bad: float) -> None:
    with pytest.raises(ConfigurationError, match=name):
        Config(**{name: bad})  # type: ignore[arg-type]
