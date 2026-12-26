"""A small shop with FastAPI and Senorita. docs/fastapi.md builds it, step by step."""

import os
import secrets
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

import senorita
from senorita.asyncio import db


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with db:
        await db.migrate(MIGRATIONS)
        yield


app = FastAPI(lifespan=lifespan)


class Product(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    price: Decimal = Field(gt=0, decimal_places=2)
    stock: int = Field(default=0, ge=0)
    tags: list[str] = []


@app.post("/products", status_code=201, response_model=Product)
async def add_product(product: Product):
    return await db.products.add(product.model_dump())


@app.get("/products/{name}", response_model=Product)
async def get_product(name: str):
    product = await db.products.get(name)
    if product is None:
        raise HTTPException(404, "there is no such product")
    return product


@app.get("/products", response_model=list[Product])
async def find_products(
    text: str = "",
    max_price: Decimal | None = None,
    in_stock: bool = False,
    page: Annotated[int, Query(ge=1)] = 1,
):
    products = db.products.sort("name")
    if text:
        products = products.where(t"{text.lower()} in name.lower()")
    if max_price is not None:
        products = products.where(t"price <= {max_price}")
    if in_stock:
        products = products.where(t"stock > 0")
    return [product async for product in products.skip((page - 1) * 20).limit(20)]


class Changes(BaseModel):
    price: Decimal | None = Field(default=None, gt=0, decimal_places=2)
    tags: list[str] | None = None


@app.patch("/products/{name}", response_model=Product)
async def change_product(name: str, changes: Changes):
    await db.products.where(name=name).update(**changes.model_dump(exclude_none=True))
    return await get_product(name)


@app.post("/products/{name}/deliveries", response_model=Product)
async def receive_delivery(name: str, pieces: Annotated[int, Query(ge=1)]):
    await db.products.where(name=name).update(t"stock += {pieces}")
    return await get_product(name)


@app.delete("/products/{name}", status_code=204)
async def delete_product(name: str):
    if not await db.products.where(name=name).delete():
        raise HTTPException(404, "there is no such product")


class Line(BaseModel):
    product: str
    pieces: int = Field(ge=1)


class NewOrder(BaseModel):
    customer: str = Field(min_length=1, max_length=100)
    lines: list[Line] = Field(min_length=1, max_length=50)


class Order(NewOrder):
    id: str
    total: Decimal
    placed: datetime


@db.products.update
def take(product, pieces):
    if product.stock < pieces:
        raise HTTPException(409, f"only {product.stock} left of {product.name}")
    product.stock -= pieces
    return product.price * pieces


@db.transaction
async def place(order, key):
    if placed := await db.orders.get(key):
        return placed
    total = Decimal(0)
    for line in order.lines:
        total += await take(line.product, line.pieces)
    return await db.orders.add(id=key, **order.model_dump(), total=total, placed=datetime.now(UTC))


@app.post("/orders", status_code=201, response_model=Order)
async def place_order(order: NewOrder, idempotency_key: Annotated[UUID, Header()]):
    return await place(order, str(idempotency_key))


ANSWERS = {
    senorita.NotFound: (404, "there is no such record"),
    senorita.DuplicateKeyError: (409, "there is one already"),
    senorita.ValidationError: (422, "this cannot be stored"),
    senorita.WriteConflict: (503, "too many at once, please try again"),
    senorita.ResourceLimitExceeded: (503, "this took too long, please try again"),
    senorita.ReadOnlyError: (503, "nothing can be stored at the moment"),
}


async def answer(request: Request, error: Exception):
    status, text = next(ANSWERS[kind] for kind in type(error).__mro__ if kind in ANSWERS)
    return JSONResponse({"detail": text}, status)


for kind in ANSWERS:
    app.add_exception_handler(kind, answer)


@app.get("/orders/{key}/products", response_model=list[Product])
def products_of_order(key: str):
    order = senorita.db.orders.get(key)
    if order is None:
        raise HTTPException(404, "there is no such order")
    names = [line.product for line in order.lines]
    return list(senorita.db.products.where(t"name in {names}"))


@app.get("/health")
async def health():
    status = (await db.cluster.health())["status"]
    return JSONResponse({"status": status}, 503 if status == "read-only" else 200)


@app.get("/metrics")
async def metrics(given: Annotated[HTTPAuthorizationCredentials, Depends(HTTPBearer())]):
    token = os.environ.get("SHOP_METRICS_TOKEN", "")
    if not token or not secrets.compare_digest(given.credentials.encode(), token.encode()):
        raise HTTPException(401, "this is not the token")
    return PlainTextResponse(await db.cluster.metrics_text())


@app.middleware("http")
async def give_it_an_id(request: Request, call_next):
    senorita.request_id.set(uuid4().hex)
    response = await call_next(request)
    response.headers["X-Request-ID"] = senorita.request_id.get()
    return response


async def tags_for_all(shop):
    await shop.products.where(t"not tags.exists()").update(tags=[])


MIGRATIONS = [
    senorita.Migration(1, "every product has tags", tags_for_all, transaction=True),
]
