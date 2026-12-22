"""What differs between a laptop, the tests and the server."""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    #: The data folder, or ":memory:", which keeps nothing.
    data: str
    #: Where backups go: a folder on another disk. Without one, none are made.
    backups: Path | None = None
    #: A backup is made when the last one is this many seconds old.
    backup_every: float = 3600
    #: Who knows it may read /metrics. Without one, nobody may.
    metrics_token: str | None = None

    @classmethod
    def from_environment(cls) -> Settings:
        """SHOP_DATA must be there. If a mistyped name meant "in memory", the
        shop would run, and forget everything when it stops."""
        backups = os.environ.get("SHOP_BACKUPS")
        return cls(
            data=os.environ["SHOP_DATA"],
            backups=Path(backups) if backups else None,
            backup_every=float(os.environ.get("SHOP_BACKUP_EVERY", "3600")),
            metrics_token=os.environ.get("SHOP_METRICS_TOKEN") or None,
        )
