"""The cluster with the shop's data, and how the endpoints get it."""

from contextlib import AbstractAsyncContextManager
from typing import Annotated

from fastapi import Depends, Request

import senorita

from .settings import Settings


def open_cluster(settings: Settings) -> AbstractAsyncContextManager[senorita.AsyncCluster]:
    """Without ``create=True``: a mistyped folder is an error, not a new shop."""
    in_memory = settings.data == ":memory:"
    key = None if in_memory else senorita.Encryption("keyring")
    return senorita.open_async(settings.data, encryption=key)


async def index_products(shop: senorita.AsyncDatabase) -> None:
    products = shop["products"]
    await products.create_index("number", unique=True)
    await products.create_index("name")
    await products.create_index("price")
    await products.create_index([("category", 1), ("price", 1)])


#: What was ever done to the data, in order. Changes go to the end of the list.
MIGRATIONS = [
    senorita.Migration(1, "the indexes of the products", index_products),
]


# These are `async def`, because FastAPI runs a plain function in a thread.
async def get_cluster(request: Request) -> senorita.AsyncCluster:
    cluster: senorita.AsyncCluster = request.state.cluster
    return cluster


Cluster = Annotated[senorita.AsyncCluster, Depends(get_cluster)]


async def get_shop(cluster: Cluster) -> senorita.AsyncDatabase:
    return cluster["shop"]


Shop = Annotated[senorita.AsyncDatabase, Depends(get_shop)]
