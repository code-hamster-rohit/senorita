"""What the shop needs in operation: health, metrics and backups."""

import asyncio
import logging
import secrets
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import PlainTextResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

import senorita

from .settings import Settings
from .store import Cluster

log = logging.getLogger("shop")
router = APIRouter(tags=["operations"])

#: Seconds until the next try after a backup that failed.
RETRY = 300


@router.get("/health")
async def health(cluster: Cluster, response: Response) -> dict[str, str]:
    """For a monitor. The rest of `health()` names folders, so it stays here."""
    status: str = (await cluster.health())["status"]
    if status == "read-only":
        response.status_code = 503
    return {"status": status}


@router.get("/metrics")
async def metrics(
    request: Request,
    cluster: Cluster,
    given: Annotated[HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))],
) -> PlainTextResponse:
    """For Prometheus, which sends the token."""
    settings: Settings = request.state.settings
    token = (settings.metrics_token or "").encode()
    if not token or given is None or not secrets.compare_digest(given.credentials.encode(), token):
        raise HTTPException(401, "a token is needed", {"WWW-Authenticate": "Bearer"})
    return PlainTextResponse(
        await cluster.metrics_text(), media_type="text/plain; version=0.0.4; charset=utf-8"
    )


async def keep_backups(cluster: senorita.AsyncCluster, folder: Path, every: float) -> None:
    """Runs as long as the shop does."""
    while True:
        try:
            wait = await back_up_if_due(cluster, folder, every)
        except Exception:
            log.exception("the backup failed")
            wait = RETRY
        await asyncio.sleep(wait)


async def back_up_if_due(cluster: senorita.AsyncCluster, folder: Path, every: float) -> float:
    """Returns how many seconds to wait for the next one. The age of the last
    backup decides, so that a shop that is restarted often still makes them."""
    now = datetime.now(UTC)
    backups = await asyncio.to_thread(senorita.list_backups, folder)
    if backups and 0 <= (age := (now - backups[-1].created).total_seconds()) < every:
        return every - age
    # A full one if there is none yet, and once a week; otherwise what changed.
    await cluster.backup(folder / f"{now:%Y-%m-%d-%H%M%S}", incremental=True)
    await asyncio.to_thread(senorita.prune_backups, folder, archive=cluster.config.wal_archive)
    return every
