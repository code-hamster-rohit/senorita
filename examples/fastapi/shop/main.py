"""Puts the shop together: ``uvicorn shop.main:create_app --factory``."""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any

from fastapi import FastAPI

from . import operations, orders, products, web
from .settings import Settings
from .store import MIGRATIONS, open_cluster


def create_app(settings: Settings | None = None) -> FastAPI:
    chosen = settings or Settings.from_environment()

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[dict[str, Any]]:
        async with open_cluster(chosen) as cluster:
            await cluster["shop"].migrate(MIGRATIONS)
            jobs = []
            if chosen.backups is not None:
                backups = operations.keep_backups(cluster, chosen.backups, chosen.backup_every)
                jobs.append(asyncio.create_task(backups))
            try:
                yield {"cluster": cluster, "settings": chosen}
            finally:
                for job in jobs:
                    job.cancel()
                # A backup that is under way needs the cluster until it has stopped.
                await asyncio.gather(*jobs, return_exceptions=True)

    app = FastAPI(title="Shop", lifespan=lifespan, max_body_size=100_000)
    web.add_to(app)
    app.include_router(products.router)
    app.include_router(orders.router)
    app.include_router(operations.router)
    return app
