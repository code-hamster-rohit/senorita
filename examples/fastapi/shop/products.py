"""The products. Their numbers are unique, and their list comes in pages."""

import re
from decimal import Decimal
from functools import reduce
from operator import and_
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field

import senorita
from senorita import F

from .store import Shop

router = APIRouter(prefix="/products", tags=["products"])

Text = Annotated[str, Field(min_length=1, max_length=200)]
Price = Annotated[Decimal, Field(gt=0, max_digits=10, decimal_places=2)]
Pieces = Annotated[int, Field(ge=1, le=100_000)]


class NewProduct(BaseModel):
    number: Annotated[str, Field(pattern=r"^[A-Z0-9-]{3,20}$")]
    name: Text
    category: Text
    price: Price
    stock: Annotated[int, Field(ge=0, le=100_000)] = 0


class Product(BaseModel):
    """What a client sees: these fields, and nothing else that a record may have.

    It has none of the rules above. If one becomes stricter, the records from
    before can still be read.
    """

    id: Annotated[UUID, Field(validation_alias="_id")]
    number: str
    name: str
    category: str
    price: Decimal
    stock: int


class Changes(BaseModel):
    """What is left out stays as it is."""

    model_config = ConfigDict(extra="forbid")

    name: Text | None = None
    category: Text | None = None
    price: Price | None = None


class Delivery(BaseModel):
    pieces: Pieces


class Search(BaseModel):
    model_config = ConfigDict(extra="forbid")

    category: Text | None = None
    name: Text | None = None
    max_price: Price | None = None
    in_stock: bool = False
    sort: Literal["name", "price", "-price"] = "name"
    limit: Annotated[int, Field(ge=1, le=100)] = 20
    after: Annotated[str, Field(max_length=2000)] | None = None

    def filter(self) -> senorita.Condition | None:
        conditions = []
        if self.category is not None:
            conditions.append(F.category == self.category)
        if self.name is not None:
            conditions.append(F.name.matches(re.escape(self.name), "i"))
        if self.max_price is not None:
            conditions.append(F.price <= self.max_price)
        if self.in_stock:
            conditions.append(F.stock > 0)
        return reduce(and_, conditions) if conditions else None


SORTS = {"name": F.name, "price": F.price, "-price": -F.price}


class Page(BaseModel):
    products: list[Product]
    next: str | None


def found(record: dict[str, Any] | None) -> Product:
    if record is None:
        raise HTTPException(404, "no such product")
    return Product.model_validate(record)


@router.get("")
async def list_products(search: Annotated[Search, Query()], shop: Shop) -> Page:
    """A page of the list. Its `next` is the `after` of the next page."""
    cursor = shop["products"].find(
        search.filter(), sort=SORTS[search.sort], limit=search.limit, after=search.after
    )
    try:
        records = await cursor.to_list()
    except senorita.ValidationError:
        raise HTTPException(422, "`after` is not from a page with this sort") from None
    full = len(records) == search.limit
    return Page(
        products=[Product.model_validate(record) for record in records],
        next=cursor.last_token if full else None,
    )


@router.post("", status_code=201)
async def add_product(new: NewProduct, shop: Shop) -> Product:
    """If the number exists, the answer is 409: see web.py."""
    record = new.model_dump()
    result = await shop["products"].insert_one(record)
    return Product.model_validate({**record, "_id": result.inserted_id})


@router.get("/{product}")
async def get_product(product: UUID, shop: Shop) -> Product:
    return found(await shop["products"].find_one({"_id": product}))


@router.patch("/{product}")
async def change_product(product: UUID, changes: Changes, shop: Shop) -> Product:
    given = changes.model_dump(exclude_none=True)
    if not given:
        raise HTTPException(422, "there is nothing to change")
    changed = await shop["products"].find_one_and_update(
        {"_id": product}, {"$set": given}, return_document=senorita.ReturnDocument.AFTER
    )
    return found(changed)


@router.post("/{product}/deliveries")
async def receive_delivery(product: UUID, delivery: Delivery, shop: Shop) -> Product:
    """Adds to the stock as it is at this moment. To read it, add and write the
    sum would undo an order that was placed in between."""
    changed = await shop["products"].find_one_and_update(
        {"_id": product},
        {"$inc": {"stock": delivery.pieces}},
        return_document=senorita.ReturnDocument.AFTER,
    )
    return found(changed)
