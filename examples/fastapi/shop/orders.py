"""An order takes its products from the stock: all of them, or none."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, Field

import senorita
from senorita import F

from .products import Pieces, Product, Text
from .store import Cluster, Shop

router = APIRouter(prefix="/orders", tags=["orders"])


class Line(BaseModel):
    product: UUID
    pieces: Pieces


class NewOrder(BaseModel):
    customer: Text
    lines: Annotated[list[Line], Field(min_length=1, max_length=100)]


class PricedLine(Line):
    price: Decimal


class Order(BaseModel):
    id: Annotated[UUID, Field(validation_alias="_id")]
    customer: str
    lines: list[PricedLine]
    total: Decimal
    placed: datetime


async def place(txn: senorita.AsyncTransaction, key: UUID, new: NewOrder) -> dict[str, Any]:
    """Runs again from the start if another order changed the same products first."""
    products, orders = txn["shop"]["products"], txn["shop"]["orders"]
    placed = await orders.find_one({"_id": key})
    if placed is not None:
        return placed
    lines = []
    for line in new.lines:
        product = await products.find_one_and_update(
            (F._id == line.product) & (F.stock >= line.pieces),
            {"$inc": {"stock": -line.pieces}},
        )
        if product is None:
            # Leaving the transaction this way puts back what it has taken.
            raise HTTPException(409, f"there are not {line.pieces} of {line.product}")
        lines.append({**line.model_dump(), "price": product["price"]})
    order = {
        "_id": key,
        "customer": new.customer,
        "lines": lines,
        "total": sum(line["price"] * line["pieces"] for line in lines),
        "placed": datetime.now(UTC),
    }
    await orders.insert_one(order)
    return order


@router.post("", status_code=201)
async def place_order(
    new: NewOrder, idempotency_key: Annotated[UUID, Header()], cluster: Cluster
) -> Order:
    """The client makes up the key, a new one for each order. If it gets no
    answer, it sends the same again, and the order is still placed only once."""
    order = Order.model_validate(await cluster.run_transaction(place, idempotency_key, new))
    asked = [(line.product, line.pieces) for line in new.lines]
    if (order.customer, [(line.product, line.pieces) for line in order.lines]) != (
        new.customer,
        asked,
    ):
        raise HTTPException(422, "another order has this Idempotency-Key")
    return order


@router.get("/{order}")
async def get_order(order: UUID, shop: Shop) -> Order:
    record = await shop["orders"].find_one({"_id": order})
    if record is None:
        raise HTTPException(404, "no such order")
    return Order.model_validate(record)


@router.get("/{order}/products")
def products_of_order(order: UUID, cluster: Cluster) -> list[Product]:
    """The products of an order, as they are now.

    A plain function with the sync API. FastAPI runs it in a thread, once, and
    each call costs only what it does. With several in a row, that is faster.
    """
    shop = cluster.sync["shop"]
    record = shop["orders"].find_one({"_id": order}, ["lines.product"])
    if record is None:
        raise HTTPException(404, "no such order")
    wanted = [line["product"] for line in record["lines"]]
    return [Product.model_validate(found) for found in shop["products"].find(F._id.in_(wanted))]
