"""Encryption at rest: what opens a cluster, and managing its keys
(plan 8.12; M4 design, section 6).

::

    cluster = senorita.open_cluster(
        "./data", create=True, encryption=senorita.Encryption("keyring")
    )
    print(cluster.encryption.create_recovery_key())  # once: write it down

Everything that the engine writes is encrypted: pages and the log. The key
comes from a *provider*:

* ``keyring``: the Windows account that runs the program, on this machine.
* ``passphrase``: a text. Guessing it is made slow, but a short one can still
  be guessed.
* ``env``: 32 random bytes, in base64, in an environment variable
  (:func:`generate_key` makes them).

The engine (Rust) does the encryption and holds the keys. Python passes the
passphrase or key on, and never sees the others.
"""

from __future__ import annotations

import base64
import os
import time
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Literal

from .._config import CIPHERS, KEY_PROVIDERS, Config
from ..errors import (
    ConfigurationError,
    EncryptionKeyError,
    InvalidOperation,
    StorageError,
    shown,
)

if TYPE_CHECKING:
    from .cluster import Cluster

__all__ = [
    "ClusterEncryption",
    "Encryption",
    "NoRecoveryKeyWarning",
    "UnencryptedClusterWarning",
    "generate_key",
]

KEY_VARIABLE = "SENORITA_MASTER_KEY"
_KEY_LENGTH = 32
#: Both ways to write base64 are accepted: one is safe in URLs and file names.
_URL_SAFE = str.maketrans("-_", "+/")
#: Pages written again per step, and the pause after it, in which reads and
#: commits get their turn.
_PAGES_PER_STEP = 64
PAUSE = 0.001
#: The pause if a backup that is being made, or the archive, needs the old log.
_WAIT = 0.05

Passphrase = str | bytes | bytearray
Cipher = Literal["auto", "aes-256-gcm", "xchacha20-poly1305"]


class UnencryptedClusterWarning(UserWarning):
    """A new cluster is not encrypted: whoever gets its files can read them."""


class NoRecoveryKeyWarning(UserWarning):
    """The cluster opens only for one Windows account on one machine, and has no
    recovery key: losing either loses the data."""


def generate_key() -> str:
    """A random key for the ``env`` provider, as text."""
    return base64.b64encode(os.urandom(_KEY_LENGTH)).decode("ascii")


@dataclass(frozen=True, slots=True)
class Encryption:
    """How a cluster is encrypted, and what opens it: its key provider.

    * ``"keyring"``: the Windows account that runs the program, on this machine.
    * ``"passphrase"``: a text. Guessing it is made slow, but a short one can
      still be guessed.
    * ``"env"``: a key in an environment variable. :func:`generate_key` makes one.

    ``recovery_key`` opens the cluster in place of its provider, for example on
    a new machine. From then on, the provider given here opens it.
    """

    #: ``"keyring"``, ``"passphrase"`` or ``"env"``.
    key_provider: str
    #: The passphrase, or a function that returns it, so that it need not stay in
    #: memory.
    passphrase: Passphrase | Callable[[], Passphrase] | None = field(default=None, repr=False)
    #: The environment variable that holds the key of ``env``.
    variable: str = KEY_VARIABLE
    #: What :meth:`ClusterEncryption.create_recovery_key` returned.
    recovery_key: str | None = field(default=None, repr=False)
    #: The cipher of a new cluster. ``"auto"``: AES-256-GCM if the processor has
    #: instructions for it, else XChaCha20-Poly1305.
    cipher: Cipher = "auto"

    def __post_init__(self) -> None:
        if self.key_provider not in KEY_PROVIDERS:
            # Without the value: it may be a passphrase in the wrong place.
            raise ConfigurationError(f"key_provider must be one of {', '.join(KEY_PROVIDERS)}")
        if self.cipher not in ("auto", *CIPHERS):
            raise ConfigurationError(f"cipher must be 'auto' or one of {', '.join(CIPHERS)}")
        if (self.key_provider == "passphrase") != (self.passphrase is not None):
            raise ConfigurationError(
                "the provider 'passphrase' needs passphrase=..., and no other one takes it"
            )
        if not self.variable.isidentifier():  # it may be the key itself
            raise ConfigurationError(
                f"variable is the name of an environment variable, such as {KEY_VARIABLE}"
            )

    def _raw(self) -> tuple[str, bytes | None, str | None, str]:
        """All that the engine wants to know."""
        return self.key_provider, self._secret(), self.recovery_key, self.cipher

    def _secret(self) -> bytes | None:
        """What the engine needs from here to find the key. Read when it is
        needed, so a function or a variable can change its answer."""
        if self.key_provider == "passphrase":
            given = self.passphrase
            text = given() if callable(given) else given
            if isinstance(text, str):
                # One way to write "é", whatever the keyboard produced.
                text = unicodedata.normalize("NFC", text).encode("utf-8")
            if not isinstance(text, (bytes, bytearray)) or not text:
                raise EncryptionKeyError("the passphrase must be a text that is not empty")
            return bytes(text)
        if self.key_provider == "env":
            text = os.environ.get(self.variable)
            if not text:
                raise EncryptionKeyError(
                    f"the environment variable {self.variable} does not hold the cluster's key"
                )
            try:
                key = base64.b64decode(text.strip().translate(_URL_SAFE), validate=True)
            except ValueError:
                key = b""
            if len(key) != _KEY_LENGTH:
                # Not a passphrase by mistake: one would be easy to guess here.
                raise EncryptionKeyError(
                    f"{self.variable} must hold {_KEY_LENGTH} random bytes in base64; "
                    "senorita.generate_key() makes one"
                )
            return key
        return None


def resolve(config: Config, given: Encryption | None) -> Encryption | None:
    """What the settings and ``encryption=`` ask for together; ``None``: no
    encryption."""
    mode = config.encryption
    if given is None and config.key_provider is not None:
        if config.key_provider == "passphrase":
            raise ConfigurationError(
                "key_provider = 'passphrase' needs the passphrase from code: "
                "encryption=senorita.Encryption('passphrase', passphrase=...)"
            )
        given = Encryption(config.key_provider)
    if mode == "none":
        if given is not None:
            raise ConfigurationError(
                "encryption = 'none' contradicts the key provider that is set: remove one"
            )
        return None
    if given is None:
        if mode != "auto":
            raise ConfigurationError(
                f"encryption = {shown(mode)} needs a key provider: "
                "encryption=senorita.Encryption('keyring'), or [security] key_provider"
            )
        return None
    if mode != "auto" and given.cipher == "auto":
        return replace(given, cipher=mode)  # type: ignore[arg-type]  # validated by Config
    return given


def opens_with(given: Encryption | str | None) -> Encryption | None:
    """What opens a cluster or a backup that is there already: ``encryption=`` as
    ``open_cluster()`` takes it, so ``"none"`` stands for nothing."""
    if given is None or isinstance(given, Encryption):
        return given
    if given == "none":
        return None
    raise ConfigurationError("encryption must be a senorita.Encryption, or 'none'")


class ClusterEncryption:
    """The encryption of an open cluster (``cluster.encryption``)."""

    def __init__(self, cluster: Cluster, given: Encryption | None) -> None:
        self._cluster = cluster
        # What opens the cluster from now on; a recovery key does so only once.
        self._given = given and replace(given, recovery_key=None)

    def _engine(self, encrypted: bool | None = None) -> Any:
        """The engine's own object. ``encrypted``: what the cluster must be."""
        self._cluster._check_open()
        core = getattr(self._cluster._engine, "core", None)
        if core is None:
            raise InvalidOperation("a cluster in memory has no files to encrypt")
        if encrypted is not None and encrypted != self.enabled:
            raise InvalidOperation(
                "the cluster is not encrypted: use cluster.encryption.enable()"
                if encrypted
                else "the cluster is encrypted already"
            )
        return core

    @property
    def enabled(self) -> bool:
        """Whether the cluster is encrypted."""
        self._cluster._check_open()
        return self._given is not None

    def status(self) -> dict[str, Any]:
        """``enabled`` and, if it is: ``cipher``, ``key_provider``,
        ``recovery_key`` (whether there is one), ``data_key`` (its number) and
        ``rotating`` (whether older keys still protect some of the data)."""
        info = self._engine().encryption()
        return {"enabled": False} if info is None else {"enabled": True, **info}

    def create_recovery_key(self) -> str:
        """Make a recovery key and return it, this once. It opens the cluster if
        its provider cannot any more, so keep it somewhere else, offline. It
        replaces an older one."""
        key: str = self._engine(encrypted=True).create_recovery_key()
        return key

    def change_provider(self, encryption: Encryption) -> None:
        """Open the cluster with another provider, passphrase or key from now on.

        The keys themselves stay, so it takes no time, and it does not keep out
        someone who has a copy of the files *and* what opened them: after such a
        leak, call :meth:`rotate_master_key` with the new provider, and then
        :meth:`rotate_data_key`.
        """
        self._no_recovery(encryption)
        core = self._engine(encrypted=True)
        core.set_key_source(encryption.key_provider, encryption._secret())
        self._given = encryption

    def rotate_master_key(self, encryption: Encryption | None = None) -> str | None:
        """Replace the key that protects the data keys. Takes no time.

        Returns a new recovery key if there was one: the old one no longer
        works. ``encryption`` opens the cluster from now on; without it, what
        opened it before does.
        """
        if encryption is not None:
            self._no_recovery(encryption)
        core = self._engine(encrypted=True)
        source = encryption or self._given
        assert source is not None
        key: str | None = core.rotate_master_key(source.key_provider, source._secret())
        self._given = source
        return key

    def rotate_data_key(self) -> None:
        """Encrypt everything again with a new key. Returns when it is done.

        Writes about twice the size of the data. Reads and writes go on
        meanwhile. The log from before goes last: a backup that is being made
        needs it until its end. If the program ends before it is done, the next
        one to open the cluster goes on with it, in the background.
        """
        self._start_rotation()
        self._finish()

    def enable(self, encryption: Encryption) -> None:
        """Encrypt a cluster that is not encrypted yet. Returns when it is done;
        otherwise as :meth:`rotate_data_key`.

        Copies made before stay readable. So may traces on the disk: an SSD
        keeps old blocks until it needs them.
        """
        self._start_enabling(encryption)
        self._finish()

    def _start_rotation(self) -> None:
        self._engine(encrypted=True).rotate_data_key()

    def _start_enabling(self, encryption: Encryption) -> None:
        self._no_recovery(encryption)
        self._engine(encrypted=False).enable_encryption(
            encryption.key_provider, encryption._secret(), encryption.cipher
        )
        self._given = encryption

    def _finish(self) -> None:
        while (pause := self._step()) is not None:
            time.sleep(pause)

    def _step(self, *, awaited: bool = True) -> float | None:
        """Some re-encrypting. Returns the pause until the next step, and
        ``None`` if it is done. ``awaited``: a caller waits for the end."""
        _, _, finished, waiting = self._engine().reencrypt_step(_PAGES_PER_STEP)
        if finished:
            return None
        if not waiting:
            return PAUSE
        why = self._cluster._maintenance.archive_error
        if awaited and why is not None:
            raise StorageError(
                "all data is encrypted with the new key, but the log from before is still on the "
                f"disk, because the archive does not have it yet, and does not work: {why}. Once "
                "it does, the rest happens in the background"
            )
        return _WAIT

    def _go_on(self, seconds: float) -> None:
        """Go on for a while with what an earlier program left unfinished."""
        if not self.enabled or not self.status()["rotating"]:
            return
        end = time.monotonic() + seconds
        while self._step(awaited=False) == PAUSE and time.monotonic() < end:
            time.sleep(PAUSE)

    @staticmethod
    def _no_recovery(encryption: Encryption) -> None:
        if not isinstance(encryption, Encryption):
            # Not what was given: it may be the passphrase.
            raise ConfigurationError(
                "this needs a senorita.Encryption, such as senorita.Encryption('keyring')"
            )
        if encryption.recovery_key is not None:
            raise ConfigurationError(
                "recovery_key only opens a cluster: senorita.open_cluster(..., encryption=...)"
            )

    def __repr__(self) -> str:
        if self._cluster.closed:
            return "<ClusterEncryption closed>"
        return f"<ClusterEncryption {'enabled' if self.enabled else 'disabled'}>"
