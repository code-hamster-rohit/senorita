"""Encryption at rest through the public API (M4 design, section 6).

What opens a cluster, the settings, the warnings, and changing keys while the
cluster is in use. The file formats, crashes at every moment and damage to
every byte are tested in Rust (``crates/senorita-core``).
"""

from __future__ import annotations

import asyncio
import base64
import ctypes
import re
import shutil
import subprocess
import threading
import time
import unicodedata
import warnings
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import (
    Config,
    ConfigurationError,
    Encryption,
    EncryptionKeyError,
    F,
    InvalidOperation,
    NoRecoveryKeyWarning,
    StorageError,
    UnencryptedClusterWarning,
)
from senorita._client.encryption import PAUSE, ClusterEncryption

from .conftest import DISK_CONFIG
from .test_redaction import MARKER, check, logged

#: As in an application that sets nothing about encryption.
CONFIG = DISK_CONFIG.with_overrides(encryption="auto")
PLAIN = DISK_CONFIG
ENV = Encryption("env")  # conftest puts a key into the environment
CIPHERS = ["aes-256-gcm", "xchacha20-poly1305"]


@pytest.fixture(autouse=True)
def warnings_are_errors() -> Any:
    """So every test shows which ones it expects."""
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        yield


def open_at(path: Path, encryption: Encryption | str | None = None, **more: Any) -> Any:
    return senorita.open_cluster(
        path, config=more.pop("config", CONFIG), encryption=encryption, **more
    )


def new(path: Path, encryption: Encryption | str | None = None, **more: Any) -> Any:
    return open_at(path, encryption, create=True, **more)


def fill(cluster: senorita.Cluster, n: int = 400) -> None:
    coll = cluster["db"][f"names-{MARKER}"]
    coll.insert_many([{"_id": i, MARKER: f"{MARKER} {i} " + "x" * 200} for i in range(n)])
    coll.insert_one({"_id": MARKER, "big": MARKER * 2_000})
    coll.create_index(MARKER)


def verify(cluster: senorita.Cluster, n: int = 400) -> None:
    coll = cluster["db"][f"names-{MARKER}"]
    assert coll.count() == n + 1
    assert coll.find_one(F[MARKER] == f"{MARKER} 7 " + "x" * 200, {"_id": 1}) == {"_id": 7}
    assert coll.find_one({"_id": MARKER}) == {"_id": MARKER, "big": MARKER * 2_000}
    assert cluster.check()["ok"]


def files_with(path: Path, text: str) -> list[str]:
    """The cluster's files that contain ``text``."""
    found = []
    for file in sorted(p for p in path.rglob("*") if p.is_file() and p.name != "LOCK"):
        if text.encode() in file.read_bytes():
            found.append(file.relative_to(path).as_posix())
    return found


# --- what opens which cluster (design 6.5) --------------------------------------------------


def test_a_new_cluster_is_encrypted_if_a_key_is_configured(tmp_path: Path) -> None:
    with new(tmp_path / "a", ENV) as cluster:
        assert cluster.encryption.enabled
        assert cluster.encryption.status() == {
            "enabled": True,
            "cipher": cluster.encryption.status()["cipher"],  # whichever this machine does best
            "key_provider": "env",
            "recovery_key": False,
            "data_key": 1,
            "rotating": False,
        }
        assert cluster.encryption.status()["cipher"] in CIPHERS
        assert repr(cluster.encryption) == "<ClusterEncryption enabled>"
        fill(cluster)
    assert repr(cluster.encryption) == "<ClusterEncryption closed>"
    with open_at(tmp_path / "a", ENV) as cluster:
        verify(cluster)
    assert {"KEYS", "KEYS.bak"} <= {p.name for p in (tmp_path / "a").iterdir()}


def test_without_a_key_it_is_not_and_warns_once(tmp_path: Path) -> None:
    path = tmp_path / "deep" / "c"
    with pytest.raises(UnencryptedClusterWarning, match="not encrypted"):
        new(path)
    assert not path.exists()  # a program that turns the warning into an error has no cluster
    with pytest.warns(UnencryptedClusterWarning):
        new(path).close()
    with open_at(path) as cluster:  # no warning: it exists
        assert not cluster.encryption.enabled
        assert cluster.encryption.status() == {"enabled": False}
        assert repr(cluster.encryption) == "<ClusterEncryption disabled>"
    with new(tmp_path / "none", "none") as cluster:  # no warning: the program said so
        assert not cluster.encryption.enabled


@pytest.mark.parametrize("cipher", CIPHERS)
def test_a_cipher_can_be_chosen(tmp_path: Path, cipher: Any) -> None:
    settings = CONFIG.with_overrides(encryption=cipher)
    with new(tmp_path / "a", ENV, config=settings) as cluster:  # by the setting
        assert cluster.encryption.status()["cipher"] == cipher
        fill(cluster)
    with open_at(tmp_path / "a", ENV) as cluster:  # the key file knows it
        assert cluster.encryption.status()["cipher"] == cipher
        verify(cluster)
    with new(tmp_path / "b", Encryption("env", cipher=cipher)) as cluster:  # in code
        assert cluster.encryption.status()["cipher"] == cipher
    with pytest.raises(ConfigurationError, match="needs a key provider"):
        new(tmp_path / "c", cipher)
    assert not (tmp_path / "c").exists()


def test_settings_that_contradict_each_other(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="contradicts"):
        new(tmp_path / "c", ENV, config=PLAIN)
    with pytest.raises(ConfigurationError, match="contradicts"):
        new(tmp_path / "c", config=PLAIN.with_overrides(key_provider="env"))
    with pytest.raises(ConfigurationError, match="from code"):
        new(tmp_path / "c", config=CONFIG.with_overrides(key_provider="passphrase"))
    assert not (tmp_path / "c").exists()


def test_an_encrypted_cluster_needs_its_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "c"
    with new(path, ENV) as cluster:
        fill(cluster)
    before = {p.name: p.read_bytes() for p in path.iterdir() if p.is_file()}
    for encryption in (None, "none"):
        with pytest.raises(EncryptionKeyError, match="is encrypted"):
            new(path, encryption)
    with pytest.raises(EncryptionKeyError, match="it was set up with: env"):
        open_at(path, Encryption("passphrase", passphrase=senorita.generate_key()))
    with pytest.raises(EncryptionKeyError, match="no recovery key"):
        open_at(path, Encryption("env", recovery_key="AAAA"))
    monkeypatch.setenv("ANOTHER_KEY", senorita.generate_key())
    with pytest.raises(EncryptionKeyError, match="the key does not open this cluster"):
        open_at(path, Encryption("env", variable="ANOTHER_KEY"))
    assert issubclass(EncryptionKeyError, ConfigurationError)
    after = {p.name: p.read_bytes() for p in path.iterdir() if p.is_file()}
    assert {n: b for n, b in after.items() if n != "LOCK.owner"} == {
        n: b for n, b in before.items() if n != "LOCK.owner"
    }
    with open_at(path, ENV) as cluster:
        verify(cluster)


def test_a_plain_cluster_is_never_opened_in_place_of_an_encrypted_one(tmp_path: Path) -> None:
    new(tmp_path / "c", "none").close()
    for config in (CONFIG, CONFIG.with_overrides(encryption="aes-256-gcm")):
        with pytest.raises(EncryptionKeyError, match="this cluster is not encrypted"):
            new(tmp_path / "c", ENV, config=config)
    open_at(tmp_path / "c").close()


def test_the_settings_can_come_from_the_file_or_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "c"
    path.mkdir()
    (path / "senorita.toml").write_text('[security]\nkey_provider = "env"\n', encoding="utf-8")
    with senorita.open_cluster(path, create=True) as cluster:
        assert cluster.encryption.enabled
    (path / "senorita.toml").unlink()
    with pytest.raises(EncryptionKeyError):
        senorita.open_cluster(path)
    monkeypatch.setenv("SENORITA_SECURITY__KEY_PROVIDER", "env")
    with senorita.open_cluster(path) as cluster:
        assert cluster.encryption.enabled
    with senorita.open_cluster() as cluster:  # nothing to encrypt in memory
        assert not cluster.encryption.enabled


def test_creating_a_cluster_that_was_interrupted_after_its_key_file(tmp_path: Path) -> None:
    path, other = tmp_path / "c", tmp_path / "other"
    new(other, ENV).close()
    path.mkdir()
    for name in ("KEYS", "KEYS.bak"):
        (path / name).write_bytes((other / name).read_bytes())
    (path / "KEYS.tmp").write_bytes(b"half")
    with pytest.raises(EncryptionKeyError, match="is encrypted"):
        new(path, "none")
    with new(path, ENV) as cluster:
        fill(cluster)
    with open_at(path, ENV) as cluster:
        verify(cluster)


def test_the_key_file_has_a_second_copy(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with new(path, ENV) as cluster:
        fill(cluster)
    (path / "KEYS").unlink()
    with open_at(path, ENV) as cluster:
        verify(cluster)
    (path / "KEYS.bak").write_bytes(b"damaged")  # and "KEYS" is back
    open_at(path, ENV).close()
    assert (path / "KEYS").read_bytes() == (path / "KEYS.bak").read_bytes()
    for name in ("KEYS", "KEYS.bak"):
        (path / name).unlink()
    for encryption in (None, ENV):
        with pytest.raises(senorita.SenoritaError, match="encrypted"):
            open_at(path, encryption)


def test_damage_is_found(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with new(path, ENV) as cluster:
        fill(cluster)
    data = bytearray((path / "data.sdb").read_bytes())
    for at in range(3 * CONFIG.page_size + 99, len(data), 7 * CONFIG.page_size):
        data[at] ^= 1
    (path / "data.sdb").write_bytes(data)
    with pytest.raises(senorita.CorruptionError), open_at(path, ENV) as cluster:
        cluster.check()


# --- providers ------------------------------------------------------------------------------


def test_passphrases(tmp_path: Path) -> None:
    path = tmp_path / "c"
    phrase = "café " + senorita.generate_key()
    asked = []

    def ask() -> str:
        asked.append(1)
        return phrase

    with new(path, Encryption("passphrase", passphrase=phrase)) as cluster:
        assert cluster.encryption.status()["key_provider"] == "passphrase"
        fill(cluster)
    same: list[Any] = [
        ask,
        unicodedata.normalize("NFD", phrase),  # as some keyboards write it
        phrase.encode("utf-8"),
        bytearray(phrase.encode("utf-8")),
    ]
    for passphrase in same:
        with open_at(path, Encryption("passphrase", passphrase=passphrase)) as cluster:
            verify(cluster)
    assert asked == [1]
    for wrong in (phrase + " ", phrase.upper(), phrase.encode("latin-1")):
        with pytest.raises(EncryptionKeyError, match="the passphrase does not open this cluster"):
            open_at(path, Encryption("passphrase", passphrase=wrong))
    nothing: list[Any] = ["", b"", lambda: "", lambda: None]
    for passphrase in nothing:
        with pytest.raises(EncryptionKeyError, match="not empty"):
            open_at(path, Encryption("passphrase", passphrase=passphrase))


def test_keys_in_the_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    raw = bytes(range(220, 252))
    key = base64.urlsafe_b64encode(raw).decode("ascii")
    assert "-" in key and "_" in key  # the characters that differ between the two ways
    monkeypatch.setenv("APP_KEY", f" {key}\n")
    encryption = Encryption("env", variable="APP_KEY")
    with new(tmp_path / "c", encryption) as cluster:
        fill(cluster)
    monkeypatch.setenv("APP_KEY", key.replace("-", "+").replace("_", "/"))
    with open_at(tmp_path / "c", encryption) as cluster:
        verify(cluster)
    assert encryption._secret() == raw
    for bad in ("", "x", MARKER, key[:-4], key + key, "é" * 44, "00" * 32):
        monkeypatch.setenv("APP_KEY", bad)
        check(lambda: open_at(tmp_path / "c", encryption))
        with pytest.raises(EncryptionKeyError, match="APP_KEY"):
            open_at(tmp_path / "c", encryption)
    monkeypatch.delenv("APP_KEY")
    with pytest.raises(EncryptionKeyError, match="APP_KEY does not hold"):
        open_at(tmp_path / "c", encryption)
    assert len({senorita.generate_key() for _ in range(100)}) == 100


def test_the_windows_account(tmp_path: Path) -> None:
    path, keyring = tmp_path / "c", Encryption("keyring")
    with pytest.warns(NoRecoveryKeyWarning, match="create_recovery_key"):
        cluster = new(path, keyring)
    with cluster:
        fill(cluster)
    with pytest.raises(NoRecoveryKeyWarning):  # again at every open, until there is one
        open_at(path, keyring)
    with pytest.warns(NoRecoveryKeyWarning):  # the error above left nothing open
        cluster = open_at(path, keyring)
    with cluster:
        cluster.encryption.create_recovery_key()
    with open_at(path, keyring) as cluster:
        assert cluster.encryption.status()["recovery_key"]
        verify(cluster)


def test_what_encryption_accepts() -> None:
    for bad in (
        lambda: Encryption("vault"),
        lambda: Encryption("passphrase"),
        lambda: Encryption("env", passphrase="x"),
        lambda: Encryption("keyring", cipher="rot13"),  # type: ignore[arg-type]
        lambda: Encryption("env", variable=""),
    ):
        with pytest.raises(ConfigurationError):
            bad()


def test_secrets_are_not_shown(tmp_path: Path) -> None:
    path = tmp_path / "c"
    new(path, ENV).close()
    for call in (
        lambda: Encryption(MARKER),  # the passphrase in the wrong place
        lambda: new(tmp_path / "x", MARKER),
        lambda: new(tmp_path / "x", ENV, config=CONFIG, key_provider=MARKER),
        lambda: Encryption("keyring", passphrase=MARKER),
        lambda: Encryption("env", cipher=MARKER),  # type: ignore[arg-type]
        lambda: Encryption("env", variable=f"{MARKER}="),  # the key instead of its name
        lambda: open_at(path, Encryption("passphrase", passphrase=MARKER)),
        lambda: open_at(path, Encryption("env", recovery_key=MARKER)),
    ):
        check(call)
    with open_at(path, ENV) as cluster:
        keys: Any = cluster.encryption
        for change in (keys.enable, keys.change_provider, keys.rotate_master_key):
            check(lambda change=change: change(MARKER))
        cluster.encryption.change_provider(Encryption("passphrase", passphrase=MARKER + "!"))
        key = cluster.encryption.create_recovery_key()
    check(lambda: open_at(path, Encryption("passphrase", passphrase=MARKER)))
    _, text = logged(lambda: open_at(path, Encryption("env", recovery_key=key[:-1])))
    assert key[:9] not in text and key[-9:-1] not in text


# --- the recovery key, and changing keys ----------------------------------------------------


def test_the_recovery_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "c"
    monkeypatch.setenv("OLD", senorita.generate_key())
    monkeypatch.setenv("NEW", senorita.generate_key())
    old, newer = Encryption("env", variable="OLD"), Encryption("env", variable="NEW")
    with new(path, old) as cluster:
        fill(cluster)
        first = cluster.encryption.create_recovery_key()
        key = cluster.encryption.create_recovery_key()
        assert re.fullmatch(r"([0-9A-Z]{4}-){6}[0-9A-Z]{4}", key) and key != first
        assert cluster.encryption.status()["recovery_key"]
    monkeypatch.delenv("OLD")

    def recover(text: str) -> Any:
        return open_at(path, Encryption("env", variable="NEW", recovery_key=text))

    with pytest.raises(EncryptionKeyError, match="a newer one replaced it"):
        recover(first)
    with pytest.raises(EncryptionKeyError, match="mistyped"):
        recover(key[:-1])
    with pytest.raises(EncryptionKeyError, match="does not open"):  # not before it was used
        open_at(path, newer)
    with recover(f" {key.lower().replace('-', ' ')} ") as cluster:  # however it was typed
        verify(cluster)
        assert cluster.encryption.status()["recovery_key"]
    with open_at(path, newer) as cluster:  # from now on
        verify(cluster)
        for call in (
            cluster.encryption.change_provider,
            cluster.encryption.rotate_master_key,
        ):
            with pytest.raises(ConfigurationError, match="only opens a cluster"):
                call(Encryption("env", recovery_key=key))
    with pytest.raises(EncryptionKeyError, match="there is none here"):
        new(tmp_path / "other", Encryption("env", recovery_key=key))


def test_changing_the_provider(tmp_path: Path) -> None:
    path = tmp_path / "c"
    phrase = senorita.generate_key()
    with new(path, ENV) as cluster:
        fill(cluster)
        key = cluster.encryption.create_recovery_key()
        cluster.encryption.change_provider(Encryption("passphrase", passphrase=phrase))
        status = cluster.encryption.status()
        assert (status["key_provider"], status["recovery_key"]) == ("passphrase", True)
        key = cluster.encryption.rotate_master_key()  # and it stays with the new one
        assert cluster.encryption.status()["key_provider"] == "passphrase"
        verify(cluster)
    with pytest.raises(EncryptionKeyError, match="set up with: passphrase"):
        open_at(path, ENV)
    with open_at(path, Encryption("passphrase", passphrase=phrase)) as cluster:
        verify(cluster)
    with open_at(path, Encryption("env", recovery_key=key)) as cluster:  # it still works
        verify(cluster)


def test_changing_the_master_key(tmp_path: Path) -> None:
    path = tmp_path / "c"
    phrase = Encryption("passphrase", passphrase=senorita.generate_key())
    with new(path, ENV) as cluster:
        fill(cluster)
        assert cluster.encryption.rotate_master_key() is None  # there was no recovery key
        old = cluster.encryption.create_recovery_key()
        key = cluster.encryption.rotate_master_key()
        assert key not in (None, old)
    with pytest.raises(EncryptionKeyError):
        open_at(path, Encryption("env", recovery_key=old))
    with open_at(path, Encryption("env", recovery_key=key)) as cluster:
        verify(cluster)
        assert cluster.encryption.rotate_master_key(phrase) not in (None, key)
        assert cluster.encryption.rotate_master_key() is not None  # with the passphrase again
        assert cluster.encryption.status()["key_provider"] == "passphrase"
    with open_at(path, phrase) as cluster:
        verify(cluster)


def test_changing_the_data_key_while_the_cluster_is_used(tmp_path: Path) -> None:
    path = tmp_path / "c"
    stop = threading.Event()
    errors: list[BaseException] = []
    written = 0

    def use(cluster: senorita.Cluster) -> None:
        nonlocal written
        coll = cluster["db"]["more"]
        try:
            while not stop.is_set():
                coll.insert_one({"_id": written, "text": MARKER})
                written += 1
                verify(cluster)
                assert coll.count() == written
        except BaseException as exc:
            errors.append(exc)

    with new(path, ENV) as cluster:
        fill(cluster)
        names = cluster["db"][f"names-{MARKER}"]
        cursor = iter(names.find({}, sort="_id"))
        next(cursor)
        worker = threading.Thread(target=use, args=(cluster,))
        worker.start()
        try:
            for n in range(5):
                cluster.encryption.rotate_data_key()
                status = cluster.encryption.status()
                assert (status["data_key"], status["rotating"]) == (n + 2, False)
        finally:
            stop.set()
            worker.join()
        assert errors == [] and written > 0
        assert len(list(cursor)) == 400  # a cursor from before the changes goes on
        verify(cluster)
    with open_at(path, ENV) as cluster:
        verify(cluster)
        assert cluster["db"]["more"].count() == written
    assert files_with(path, MARKER) == []


def wait_until(done: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 60
    while not done():
        assert time.monotonic() < deadline, "it never happened"
        time.sleep(0.02)


@pytest.mark.parametrize("enabling", [False, True])
def test_an_interrupted_change_goes_on_in_the_background(tmp_path: Path, enabling: bool) -> None:
    path = tmp_path / "c"
    with new(path, "none" if enabling else ENV) as cluster:
        fill(cluster, 3_000)
        cluster._maintenance.stop()
        if enabling:
            cluster.encryption._start_enabling(ENV)
        else:
            cluster.encryption._start_rotation()
        assert cluster.encryption._step() == PAUSE  # 64 pages, and there are more
        assert cluster.encryption.status()["rotating"]
    if enabling:
        with pytest.raises(EncryptionKeyError):  # it needs the key from the first moment on
            open_at(path)
    with open_at(path, ENV) as cluster:
        wait_until(lambda: not cluster.encryption.status()["rotating"])
        assert cluster.stats()["maintenance_error"] is None
        verify(cluster, 3_000)
    assert files_with(path, MARKER) == []


def test_a_change_of_keys_waits_until_the_archive_has_the_old_log(tmp_path: Path) -> None:
    path, archive = tmp_path / "c", tmp_path / "archive"
    config = PLAIN.with_overrides(wal_archive=str(archive))
    with new(path, "none", config=config) as cluster:
        fill(cluster)
        cluster.encryption.enable(ENV)
        # At once: neither a checkpoint nor closing the cluster has to come first.
        assert files_with(path, MARKER) == []
        assert files_with(archive, MARKER) != []  # what was copied before stays readable
        verify(cluster)

        # An archive that does not work would keep it waiting for ever.
        shutil.move(archive, tmp_path / "away")
        archive.write_text("a file in its place", encoding="utf-8")
        cluster["db"]["more"].insert_one({"_id": 1})
        wait_until(lambda: cluster.health()["archive_error"] is not None)
        with pytest.raises(StorageError, match="the archive does not have it yet"):
            cluster.encryption.rotate_data_key()
        assert cluster.encryption.status()["rotating"]
        cluster.encryption._go_on(0.1)  # in the background, waiting is no failure
        assert cluster.health()["maintenance_error"] is None
        verify(cluster)
        archive.unlink()
        shutil.move(tmp_path / "away", archive)
        wait_until(lambda: not cluster.encryption.status()["rotating"])
        assert cluster.health()["maintenance_error"] is None


def test_encrypting_an_existing_cluster(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with new(path, "none") as cluster:
        fill(cluster)
        cluster["db"]["dropped"].insert_many([{"t": MARKER * 50} for _ in range(300)])
        cluster["db"]["dropped"].drop()
        for call in (
            cluster.encryption.create_recovery_key,
            cluster.encryption.rotate_data_key,
            cluster.encryption.rotate_master_key,
            lambda: cluster.encryption.change_provider(ENV),
        ):
            with pytest.raises(InvalidOperation, match=r"use cluster\.encryption\.enable"):
                call()
    assert "data.sdb" in files_with(path, MARKER)  # the search finds what is there
    with open_at(path) as cluster:
        cluster["db"]["more"].insert_one({"_id": MARKER})
        with pytest.raises(ConfigurationError, match="only opens a cluster"):
            cluster.encryption.enable(Encryption("env", recovery_key="x"))
        cluster.encryption.enable(ENV)
        assert cluster.encryption.enabled and not cluster.encryption.status()["rotating"]
        with pytest.raises(InvalidOperation, match="already"):
            cluster.encryption.enable(ENV)
        assert files_with(path, MARKER) == []  # from now on, also while it is open
        cluster["db"]["more"].insert_one({"_id": MARKER + "2"})
        verify(cluster)
        assert files_with(path, MARKER) == []
    with pytest.raises(EncryptionKeyError, match="is encrypted"):
        open_at(path)
    with open_at(path, ENV) as cluster:
        verify(cluster)
        assert cluster["db"]["more"].count() == 2


def test_nothing_readable_reaches_the_disk(tmp_path: Path) -> None:
    for encryption, readable in (("none", True), (ENV, False)):
        path = tmp_path / str(readable)
        with new(path, encryption) as cluster:
            fill(cluster)
            assert bool(files_with(path, MARKER)) is readable  # in the log, at least
        assert bool(files_with(path, MARKER)) is readable


def test_clusters_in_memory() -> None:
    with pytest.raises(ConfigurationError, match="in memory"):
        senorita.open_cluster(config=Config(), encryption=ENV)
    with senorita.open_cluster(config=Config()) as cluster:
        assert not cluster.encryption.enabled
        for call in (cluster.encryption.status, lambda: cluster.encryption.enable(ENV)):
            with pytest.raises(InvalidOperation, match="in memory"):
                call()
    with pytest.raises(InvalidOperation, match="closed"):
        cluster.encryption.status()


# --- asyncio --------------------------------------------------------------------------------


async def test_the_async_api(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NEW", senorita.generate_key())
    newer = Encryption("env", variable="NEW")
    path = tmp_path / "c"
    async with senorita.open_async(path, create=True, config=PLAIN) as cluster:
        await cluster["db"]["c"].insert_many([{"_id": i, "t": MARKER * 20} for i in range(500)])
        keys = cluster.encryption
        assert not keys.enabled and repr(keys) == "<AsyncClusterEncryption disabled>"
        await keys.enable(ENV)
        assert keys.enabled and not (await keys.status())["rotating"]
        old = await keys.create_recovery_key()
        assert await keys.rotate_master_key() not in (None, old)
        await keys.change_provider(newer)
        await asyncio.gather(
            keys.rotate_data_key(),
            *(cluster["db"]["c"].find_one({"_id": i}) for i in range(50)),
        )
        assert (await keys.status())["data_key"] == 2
    async with senorita.open_async(path, config=CONFIG, encryption=newer) as cluster:
        assert await cluster["db"]["c"].count() == 500
    assert files_with(path, MARKER) == []


def _endless(step: Callable[..., float | None]) -> Callable[..., float | None]:
    """As ``step``, but whoever waits for the end takes an hour for a pause."""

    def slow(self: ClusterEncryption, *, awaited: bool = True) -> float | None:
        pause = step(self, awaited=awaited)
        return 3_600 if awaited else pause

    return slow


async def test_a_cancelled_change_goes_on_in_the_background(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # So it never ends by itself: a step in the background gets a pause, too.
    monkeypatch.setattr(ClusterEncryption, "_step", _endless(ClusterEncryption._step))
    opening = senorita.open_async(tmp_path / "c", create=True, config=CONFIG, encryption=ENV)
    async with opening as cluster:
        for start in range(0, 5_000, 1_000):
            rows = [{"_id": i, "t": MARKER * 20} for i in range(start, start + 1_000)]
            await cluster["db"]["c"].insert_many(rows)
        change = asyncio.create_task(cluster.encryption.rotate_data_key())
        while (await cluster.encryption.status())["data_key"] == 1:
            await asyncio.sleep(0)
        change.cancel()
        with pytest.raises(asyncio.CancelledError):
            await change
        deadline = time.monotonic() + 60
        while (await cluster.encryption.status())["rotating"]:
            assert time.monotonic() < deadline
            await asyncio.sleep(0.02)
        assert await cluster["db"]["c"].count() == 5_000


# --- the folder -----------------------------------------------------------------------------


def permissions(path: Path) -> str:
    """Who may access ``path``, in Windows' own notation (the same in every language)."""
    advapi, kernel = ctypes.WinDLL("advapi32"), ctypes.WinDLL("kernel32")
    a_file, access_list, version = 1, 4, 1
    found, text = ctypes.c_void_p(), ctypes.c_void_p()
    assert not advapi.GetNamedSecurityInfoW(
        str(path), a_file, access_list, None, None, None, None, ctypes.byref(found)
    )
    assert advapi.ConvertSecurityDescriptorToStringSecurityDescriptorW(
        found, version, access_list, ctypes.byref(text), None
    )
    assert text.value is not None
    result = ctypes.wstring_at(text.value)
    kernel.LocalFree(text)
    kernel.LocalFree(found)
    return result


def test_a_new_folder_is_private(tmp_path: Path) -> None:
    # A folder takes over what its parent allows: here, everyone may read.
    everyone = "*S-1-1-0:(OI)(CI)(RX)"
    subprocess.run(["icacls", str(tmp_path), "/grant", everyone], check=True, capture_output=True)
    path = tmp_path / "deep" / "c"
    new(path, ENV).close()
    for part in (path, path / "data.sdb", path / "KEYS", path / "wal"):
        granted = set(re.findall(r"\((\w+);[^)]*;([^;)]+)\)", permissions(part)))
        # Allowed: the system, administrators, and the owner. Nobody else.
        assert granted == {("A", "SY"), ("A", "BA"), ("A", "OW")}, part.name

    mine = tmp_path / "mine"
    mine.mkdir()
    before = permissions(mine)
    assert ";WD)" in before  # everyone, as intended
    new(mine, ENV).close()
    assert permissions(mine) == before
