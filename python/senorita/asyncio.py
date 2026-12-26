"""Senorita for ``asyncio``: the same words, with ``await``::

    from senorita.asyncio import db


    async def main():
        await db.products.add(name="Desk lamp", price=35)
        async for product in db.products.where(t"price < 200").sort("-price"):
            print(product.name)

What happens on the disk happens in threads, so the event loop is never held up.
``db`` is the same database as ``senorita.db``: a program can use both.
"""

from ._client.main import async_db as db
from ._client.main import open_async_database

#: Not in ``__all__``: a star import would hide Python's own.
open = open_async_database

__all__ = ["db"]
