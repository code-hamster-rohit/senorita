# Senorita in a FastAPI application

How to connect Senorita to an application that is made with FastAPI, and how to use it there. We go one step at a time, and each step says what has just happened, what can go wrong, and what comes next.

This page does not explain FastAPI itself. Its own [tutorial](https://fastapi.tiangolo.com/tutorial/) does that, and it is very good. You should have made a small application with it before, with a path, a Pydantic model and an `HTTPException`. Of Senorita, you should have met the [five words](first-steps.md#3-the-five-words): `add`, `get`, `where`, `update` and `delete`.

**In a hurry?** Three things connect the two:

1. A setup file, `senorita.toml`, in the folder where you start the server.
2. `from senorita.asyncio import db` in your application.
3. `async with db:` in its lifespan.

Everything else is using it. If you have an application already, do steps 1 and 2, and then look for what you need.

- [Step 1: get everything ready](#step-1-get-everything-ready)
- [Step 2: connect](#step-2-connect)
- [Step 3: store something, and fetch it](#step-3-store-something-and-fetch-it)
- [Step 4: lists and searches](#step-4-lists-and-searches)
- [Step 5: change and delete](#step-5-change-and-delete)
- [Step 6: sell something](#step-6-sell-something)
- [Step 7: errors as answers](#step-7-errors-as-answers)
- [Step 8: test it](#step-8-test-it)

And after that:

- [`async def` or `def`?](#async-def-or-def)
- [One server, one process](#one-server-one-process)
- [Before others use it: backups and a lock](#before-others-use-it-backups-and-a-lock)
- [Is it well? Health, numbers and logs](#is-it-well-health-numbers-and-logs)
- [When your records have to change](#when-your-records-have-to-change)
- [On a server, as a Windows service](#on-a-server-as-a-windows-service)
- [When something goes wrong](#when-something-goes-wrong)
- [What this page leaves out](#what-this-page-leaves-out)

We build a small shop, all in one file, `main.py`. The finished one is in [examples/fastapi](../examples/fastapi/readme.md).

## Step 1: get everything ready

Make a folder for the application, with an environment of its own, and install what it needs:

```
mkdir shop
cd shop
python -m venv .venv
.venv\Scripts\activate
pip install fastapi uvicorn
pip install senorita-1.0.0-cp315-cp315-win_amd64.whl
```

The last line installs the file that you have [downloaded](../readme.md#installing). If it is in another folder, write its whole path. And don't make the folder `shop` inside OneDrive or Dropbox: they copy files while the database is writing in them, and that does not end well.

Then, in this folder, make a file `senorita.toml`:

```toml
[database]
folder = "data"

[collections.products]
key = "name"
index = ["price"]

[collections.orders]
index = ["customer"]

[security]
encryption = "none"
```

This is the whole setup of the database:

- **`folder = "data"`:** the records are kept in a folder `data`, next to this file. You don't have to make it.
- **`[collections.products]`:** what tells one product from another is its `name`, and searching by `price` should be fast.
- **`[collections.orders]`:** nothing is said about a key, so each order gets an `id` that is made for it. We want to search by `customer`.
- **`encryption = "none"`** is fine for trying things out. [Before others use the shop](#before-others-use-it-backups-and-a-lock), we change that line.

**Where does the file belong?** Into the folder where you start the server. That is normally the one with `main.py`. If you have to start it from somewhere else, put the path of the file into the environment variable `SENORITA_CONFIG`.

## Step 2: connect

Make a file `main.py`:

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from senorita.asyncio import db


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with db:
        yield


app = FastAPI(lifespan=lifespan)


@app.get("/products")
async def find_products():
    return [product async for product in db.products]
```

Start it, and leave it running:

```
uvicorn main:app --reload
```

Now open http://127.0.0.1:8000/products in your browser:

```http
GET /products

200 []
```

An empty list! That may not look like much, but it is the best thing that could happen. The question went to the database, and the answer came back: there are no products yet. You are connected.

### What has just happened?

1. **`from senorita.asyncio import db`** gives you the database. It is the same one, with the same words, as `from senorita import db`. The difference is that you *wait* for its answers with `await` or `async for`. FastAPI serves many visitors at once, and while one of them waits for the disk, it takes care of the others.
2. **`lifespan`** is where FastAPI lets you do something once, when the server starts and when it stops ([its documentation](https://fastapi.tiangolo.com/advanced/events/)). What stands before `yield` happens at the start, and what comes after it, at the end.
3. **`async with db:`** opens the database, and closes it when the server stops. You could even leave it out, because `db` opens itself when somebody needs it. But then a mistake in `senorita.toml` would be found by your first visitor. This way, the server does not start, and tells *you*.
4. **There is a folder `data` now,** next to `main.py`. That is your database.

### Where is the connection? And the session?

If you have used another database with FastAPI, you are probably looking for something: a connection string, a pool, a session for each request, a `Depends(get_db)` in every endpoint.

There is none of that, and you have not forgotten it. Those things are needed when the database is another program, somewhere else, and you have to call it. Senorita lives inside your own program. `db` is simply there. All endpoints can use it, also at the same moment, and nothing has to be given back. If your application has several files, write `from senorita.asyncio import db` in each one that needs it. It is the same database everywhere.

### If it doesn't work

| You see | It means |
|---|---|
| `ClusterLockedError: another program has ... open` | The server is running already in another window, or a Python prompt has the database open. Close it. [One at a time](#one-server-one-process) |
| `UnencryptedClusterWarning` | The setup file was not found. Start the server in the folder where `senorita.toml` is |
| `No module named 'senorita'` | This is another Python than the one you installed it for. Did you run `.venv\Scripts\activate` in this window? |

## Step 3: store something, and fetch it

Add this to `main.py`. (The imports go to the top of the file, as always. With `--reload`, the server notices that the file has changed, and starts again by itself.)

```python
from decimal import Decimal

from fastapi import HTTPException
from pydantic import BaseModel, Field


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
```

To try it, open http://127.0.0.1:8000/docs. FastAPI has made this page for you. Choose an endpoint, then "Try it out" and "Execute". On this page, a request looks like this, with the status and the answer below it:

```http
POST /products
{"name": "Desk lamp", "price": 35, "stock": 12, "tags": ["office", "light"]}

201 {"name": "Desk lamp", "price": "35", "stock": 12, "tags": ["office", "light"]}
```

```http
POST /products
{"name": "Mug", "price": 8.5, "stock": 30, "tags": ["kitchen"]}

201 {"name": "Mug", "price": "8.5", "stock": 30, "tags": ["kitchen"]}
```

And fetch the lamp again, and something that we don't have:

```http
GET /products/Desk lamp

200 {"name": "Desk lamp", "price": "35", "stock": 12, "tags": ["office", "light"]}
```

```http
GET /products/Spaceship

404 {"detail": "there is no such product"}
```

Now the test that matters. Stop the server with Ctrl+C, start it again, and fetch the lamp once more. It is still there.

### Line by line

- **`product.model_dump()`** turns the Pydantic model into a dict, and `add()` takes a dict. Think of Pydantic as the doorman: it looks at everything that comes from outside, and only lets in what has the right types and sizes. Whatever gets past it can be stored as it is.
- **`await db.products.add(...)`** comes back when the product is *on the disk*. So when the client reads "201", not even a power cut can take the product away any more.
- **`await db.products.get(name)`** gives you the record, or `None`. What to say when there is none is up to you, here it is a 404.
- **`response_model=Product`** decides what the client gets to see. Imagine that you also note in each record what you have paid for the product. Without this, that would be in every answer.
- **`Decimal`** is for money, because it is exact. The database keeps it as it is, and in the answer it is a text, `"35"`, so that no browser can round it.

### When do I need `await`?

> What *asks* the database needs `await`. What only *writes down* a question does not.

| With `await` | Without |
|---|---|
| `add()`, `get()`, `update()`, `delete()` | `where()`, `all()` |
| `count()`, `first()`, `sum()`, `average()`, `min()`, `max()`, `distinct()`, `show()` | `sort()`, `limit()`, `skip()`, `only()`, `group()` |
| your own functions below `@db.products.update` or `@db.transaction` | |

So a chain has one `await`, at the front, for the last word: `await db.products.where(t"stock == 0").count()`. A loop is an `async for`, and a list of all that match is `[product async for product in ...]`.

An `if` can't wait, so `if db.orders.where(...):` is an error here. Write `if await db.orders.where(...).first():`.

If you forget an `await`, you don't get the record but a *coroutine*, a promise that nobody has kept. FastAPI can't send that, so the client gets a 500, and the log of the server says `coroutine ... was never awaited`. Whenever you read the word "coroutine" in an error, look for a missing `await`.

## Step 4: lists and searches

At the moment, `/products` sends *everything*. With two products, that is fine. With a hundred thousand, it isn't. Delete the function `find_products`, and put this one at the end of the file:

```python
from typing import Annotated

from fastapi import Query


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
```

```http
GET /products?text=LAMP&max_price=50

200 [{"name": "Desk lamp", "price": "35", "stock": 12, "tags": ["office", "light"]}]
```

### What has just happened?

We have put a question together, piece by piece. `products` begins as "all products, by name". Each filter that the visitor uses makes it narrower. There is no `await` in these lines, because so far nobody has asked anything. The database gets to work once, in the last line, when the loop wants to have the first product.

- **What a visitor types goes in braces.** `{text.lower()}` and `{max_price}` are values, and `name`, `price` and `stock` are fields. In the braces, a value stays a value, whatever it says. Here is a visitor who tries to smuggle in a condition of their own, and is looking for a product with a very strange name:

  ```http
  GET /products?text=x' or name != '

  200 []
  ```

- **There is always a `limit`.** Otherwise one request can ask for the whole shop.
- **If visitors may choose the order,** let them choose from a few words that you have written down: `sort: Literal["name", "price", "-price"] = "name"`, and then `db.products.sort(sort)`. Names of fields should never come from outside.

### Is it fast?

`max_price` is: we have an index on `price`. The search in the middle of a name can't use one, so the database looks at every name. For some thousands of products, that takes a few milliseconds, and nobody will notice. If a search becomes too slow for what you have, the log names the line for `senorita.toml` that makes it fast, if there is one.

`skip` has to walk over all that it skips. The first pages are quick, but page 1,000 is not. For very long lists, there are [pages that begin where the last one ended](queries.md#sorting-and-paging).

## Step 5: change and delete

```python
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
```

```http
PATCH /products/Mug
{"price": 9}

200 {"name": "Mug", "price": "9", "stock": 30, "tags": ["kitchen"]}
```

```http
POST /products/Mug/deliveries?pieces=10

200 {"name": "Mug", "price": "9", "stock": 40, "tags": ["kitchen"]}
```

```http
DELETE /products/Spaceship

404 {"detail": "there is no such product"}
```

- **`update(**...)`** gets only what the client has sent, thanks to `exclude_none=True`. All else in the record stays as it is.
- **`update()` and `delete()` say how many records they found.** For a key, that is 1 or 0. We use the 0 for the 404. In the other two functions, `get_product()` does that for us.
- **You can call an endpoint like any other function.** `await get_product(name)` is one.

### Look closely at the delivery

You could also have written it like this:

```
product = await db.products.get(name)
await db.products.where(name=name).update(stock=product.stock + pieces)    # wrong!
```

It would work whenever you try it. But on a busy day, somebody buys a mug between these two lines. Then you write back a number that was calculated from the old one, and that sale has never happened. There is no error, and nobody notices until you count the mugs.

`update(t"stock += {pieces}")` does not carry a number out and back in. It says "ten more than there are", and the database calculates, at a moment when nobody else can touch the record. ([First steps](first-steps.md#8-two-customers-one-last-lamp) has the whole story, with a crowd of customers.)

## Step 6: sell something

An order can have several products. For each of them, we have to look whether there is enough, and take the pieces off the shelf. If one is missing, the customer may not want the others. So it is all or nothing, and this calls for the two decorators:

```python
from datetime import UTC, datetime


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
async def place(order):
    total = Decimal(0)
    for line in order.lines:
        total += await take(line.product, line.pieces)
    return await db.orders.add(**order.model_dump(), total=total, placed=datetime.now(UTC))


@app.post("/orders", status_code=201, response_model=Order)
async def place_order(order: NewOrder):
    return await place(order)
```

```http
POST /orders
{"customer": "Asha", "lines": [{"product": "Desk lamp", "pieces": 2}, {"product": "Mug", "pieces": 1}]}

201 {
  "customer": "Asha",
  "lines": [{"product": "Desk lamp", "pieces": 2}, {"product": "Mug", "pieces": 1}],
  "id": "Cotj423QNybu8z3q",
  "total": "79",
  "placed": "2026-12-24T17:31:41.859038Z"
}
```

Now Ben wants a mug, and 50 lamps:

```http
POST /orders
{"customer": "Ben", "lines": [{"product": "Mug", "pieces": 1}, {"product": "Desk lamp", "pieces": 50}]}

409 {"detail": "only 10 left of Desk lamp"}
```

The mug came first, and had been taken off the shelf before the lamps failed. So how many mugs are there? 30, and 10 from the delivery, and one was sold to Asha:

```http
GET /products/Mug

200 {"name": "Mug", "price": "9", "stock": 39, "tags": ["kitchen"]}
```

Still 39. Ben's mug went back.

### What has just happened?

- **`@db.products.update`** lets you call `take("Mug", 1)` with a *key*, and gives the function the *record*, which it may change. What it has changed is stored when it ends.
- **`@db.transaction`** makes one piece of everything that happens inside of `place()`: all the `take()`s, and the order.
- **An `HTTPException` in there does two jobs.** Every error that leaves a decorated function undoes what it did. And as this one is also the answer that FastAPI sends, the client reads why.
- **`take` is a plain `def`, and `place` is an `async def`.** If a function works only with the record that it was given, `def` is enough, and quicker. If it uses `db`, it has to be an `async def`, because it has to `await`. You call both with `await`.
- **Two orders at the same moment** are no problem. If somebody else was faster with the same product, the function runs again with the new numbers. Try to order the last lamp a hundred times at once: one order gets it, and 99 get a 409.

### E-mails, payments, and other things outside

Because `place()` may run more than once, nothing in it should reach the outside world. An e-mail that was sent can't be undone. Do it in the endpoint, when `place()` has returned. Then the order is certain:

```
@app.post("/orders", status_code=201, response_model=Order)
async def place_order(order: NewOrder, tasks: BackgroundTasks):
    placed = await place(order)
    tasks.add_task(send_confirmation, placed)      # once, and only if there is an order
    return placed
```

And inside of a decorated function, one thing happens after another. `asyncio.gather()` or a `TaskGroup` with calls to the database gets an error there, which tells you to use a loop.

### What if the answer gets lost?

Here is something that happens to every shop some day. Asha sits in a train and orders a lamp. The order arrives, the lamp is taken, the answer is sent, and the train goes into a tunnel. Asha's phone never gets the answer. So it tries again. Does she now get two lamps?

With the code above, yes. The cure is simple: the *client* makes up a key for each order, and sends it along. When it tries again, it sends the same key. And on our side, an order with this key exists either once or not at all. Replace the two functions:

```python
from uuid import UUID

from fastapi import Header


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
```

The key is the `id` of the order: if you give a record an `id`, the database takes yours. We send the same order twice:

```http
POST /orders
Idempotency-Key: 6e0c1f0a-3c1b-4b56-9a53-0a4c8f1f7d11
{"customer": "Asha", "lines": [{"product": "Desk lamp", "pieces": 1}]}

201 {
  "customer": "Asha",
  "lines": [{"product": "Desk lamp", "pieces": 1}],
  "id": "6e0c1f0a-3c1b-4b56-9a53-0a4c8f1f7d11",
  "total": "35",
  "placed": "2026-12-24T17:31:41.988394Z"
}
```

```http
POST /orders
Idempotency-Key: 6e0c1f0a-3c1b-4b56-9a53-0a4c8f1f7d11
{"customer": "Asha", "lines": [{"product": "Desk lamp", "pieces": 1}]}

201 {
  "customer": "Asha",
  "lines": [{"product": "Desk lamp", "pieces": 1}],
  "id": "6e0c1f0a-3c1b-4b56-9a53-0a4c8f1f7d11",
  "total": "35",
  "placed": "2026-12-24T17:31:41.988394Z"
}
```

```http
GET /products/Desk lamp

200 {"name": "Desk lamp", "price": "35", "stock": 9, "tags": ["office", "light"]}
```

The same answer both times, and only one lamp less. Even if the two arrive at the very same moment, they can't both store an order with this key. One of them is first, and the other one runs again, and finds it.

## Step 7: errors as answers

What happens if somebody adds a second "Desk lamp"? `add()` raises `DuplicateKeyError`, nobody catches it, and the client gets "500 Internal Server Error". That is not nice, because it isn't the server's fault. You could write `try` and `except` into every endpoint. Or you say it once, for all of them:

```python
import senorita
from fastapi import Request
from fastapi.responses import JSONResponse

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
```

```http
POST /products
{"name": "Desk lamp", "price": 99}

409 {"detail": "there is one already"}
```

```http
PATCH /products/Mug
{}

422 {"detail": "this cannot be stored"}
```

```http
POST /orders
Idempotency-Key: 0b9d6a52-7f0e-4c43-8d0c-5f8a2f6f4b22
{"customer": "Ben", "lines": [{"product": "Spaceship", "pieces": 1}]}

404 {"detail": "there is no such record"}
```

| Error | When it comes |
|---|---|
| `NotFound` | A decorated function was called with a key that no record has, such as the spaceship |
| `DuplicateKeyError` | A record with this key is there already, or with this value of a `unique` index |
| `ValidationError` | A [rule](first-steps.md#the-second-line-a-rule) has refused the record, or there was nothing to change |
| `WriteConflict` | Very many want to change the same record at once, and this one has lost too often. Trying again helps |
| `ResourceLimitExceeded` | A question took longer than `query_timeout`, which is 30 seconds |
| `ReadOnlyError` | The disk is full, for example. Reading still works |

Everything else is a mistake in the code, or a problem of the machine, and 500 is the right answer to that. The whole story is in the log.

**Why not send the text of the error?** It never contains what is in your records, but it can name collections, fields and folders, and that is nobody's business. It is written for you, not for your visitors.

## Step 8: test it

Testing an application with a database is usually a lot of work: start it, fill it, empty it again after each test. Here, a test gets a new and empty database in the memory, a real one, in a few milliseconds. Install `pytest` and what FastAPI's test client needs, with `pip install pytest httpx2`, and make a file `test_main.py`:

```python
# test_main.py
import pytest
from fastapi.testclient import TestClient

from main import app


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("SENORITA_DATABASE__FOLDER", ":memory:")
    with TestClient(app) as client:
        yield client


def test_a_product_is_stored(client):
    lamp = {"name": "Desk lamp", "price": "35", "stock": 12, "tags": ["office"]}
    assert client.post("/products", json=lamp).status_code == 201
    assert client.get("/products/Desk lamp").json() == lamp


def test_every_test_begins_with_an_empty_shop(client):
    assert client.get("/products").json() == []
```

Run it with `pytest`.

- **`SENORITA_DATABASE__FOLDER`** goes before what `senorita.toml` says. The rest of the file still holds: keys, indexes and all. Your real folder `data` is not touched.
- **The `with`** is important. It runs the lifespan, which opens a new database, and closes it at the end. When a database in the memory is closed, it is gone. Without the `with`, all tests would share one.
- **The server may go on running** meanwhile, because the tests use another database.

The [tests of the example](../examples/fastapi/test_main.py) have more ideas, such as thirty customers who want the last ten chairs.

That's it: the shop is finished. What follows is for later, when you have questions, or visitors.

## `async def` or `def`?

FastAPI takes both kinds of endpoints, and Senorita has a side for each:

| Your endpoint | The database | How it runs |
|---|---|---|
| `async def` | `from senorita.asyncio import db`, with `await` | On the event loop. A small read is done at once, and everything else is handed to a thread and back |
| `def` | `from senorita import db`, without `await` | FastAPI gives the whole endpoint a thread |

It is one database, with two doors. You can use both in the same application. **If you are not sure, take `async def`,** as we did.

Handing a call over and back costs a little, about 0.1 ms. So an endpoint that writes many times in a row, or reads a lot in many steps, can be faster as a plain `def`, because it is handed over only once. This one only reads a little, just to show how it looks:

```python
@app.get("/orders/{key}/products", response_model=list[Product])
def products_of_order(key: str):
    order = senorita.db.orders.get(key)
    if order is None:
        raise HTTPException(404, "there is no such order")
    names = [line.product for line in order.lines]
    return list(senorita.db.products.where(t"name in {names}"))
```

```http
GET /orders/6e0c1f0a-3c1b-4b56-9a53-0a4c8f1f7d11/products

200 [{"name": "Desk lamp", "price": "35", "stock": 9, "tags": ["office", "light"]}]
```

The one thing that you must not do is to mix them up: **never use `senorita.db` in an `async def`.** It works, but while it waits for the disk, the event loop stands still, and *all* visitors wait with it.

## One server, one process

Only one program at a time can have the database open. For a web application, this means:

- **One worker.** Don't start uvicorn with `--workers 4`, and don't set the variable `WEB_CONCURRENCY`. Each worker is a program of its own, so the first one gets the database, and the others stop with `ClusterLockedError`. You don't lose much by that: requests are still served at the same time, and the database reads and writes in several threads.
- **`--reload` is fine.** It stops the old process before it starts the new one.
- **To look into the data by hand,** stop the server first, then open a prompt and type `from senorita import db`. Or, better, make an endpoint for what you want to know.
- **Scripts,** such as one that imports a price list every night, run while the server is stopped, or they send requests to it like any other client.

## Before others use it: backups and a lock

As long as you are trying things out, nothing bad can happen. Before the first real customer comes, change three things in `senorita.toml`:

```
[database]
folder = "D:/data/shop"        # not next to the code
create = false                 # after the first start: never begin an empty shop by mistake

[backup]
folder = "E:/backups/shop"     # another disk
every = "1h"

[security]
key_provider = "keyring"       # in place of encryption = "none"
```

- **`[backup]`** makes backups while the server runs. Your customers notice nothing of it. The first one is made right at the start, and then one every hour. Old ones are deleted, so that all of the last day stay, and then one for each day, week and month. There is no line of code to write for it.
- **`key_provider = "keyring"`** encrypts everything. Windows keeps the key, so there is no password. But the database only opens for the Windows account that has made it, on this computer. It holds for *new* databases. How to encrypt one that has records already is in [chapter 11 of the first steps](first-steps.md#a-lock-on-the-door).
- **`create = false`** is for later. If somebody mistypes the folder, the shop does not start with empty shelves, but with an error.

**Get a recovery key,** once. If the computer breaks, or the Windows account, it is the only thing that opens your data and your backups. Stop the server, open a prompt, and type:

```
from senorita import db
print(db.cluster.encryption.create_recovery_key())
```

Write it on paper. It is shown this one time.

**Try a restore,** also once, before you need it. A backup that nobody has ever restored is only a hope. The [operations guide](operations.md) shows how.

## Is it well? Health, numbers and logs

**For a monitor** that asks every minute whether the shop is alive, there is `health()`:

```python
@app.get("/health")
async def health():
    status = (await db.cluster.health())["status"]
    return JSONResponse({"status": status}, 503 if status == "read-only" else 200)
```

```http
GET /health

200 {"status": "ok"}
```

(`db.cluster` is the whole database with all its tools: health, metrics, backups, keys, checks. The rest of what `health()` says names folders, so it stays inside.)

**For you,** there is the doctor. At a prompt, while the server is stopped, `senorita.db.cluster.doctor()` gives a list of everything that could be better: no backup yet, backups on the same disk, no recovery key.

**For Prometheus,** there are numbers. They show how much the shop sells, so they are only for those who know a token:

```python
import os
import secrets

from fastapi import Depends
from fastapi.responses import PlainTextResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer


@app.get("/metrics")
async def metrics(given: Annotated[HTTPAuthorizationCredentials, Depends(HTTPBearer())]):
    token = os.environ.get("SHOP_METRICS_TOKEN", "")
    if not token or not secrets.compare_digest(given.credentials.encode(), token.encode()):
        raise HTTPException(401, "this is not the token")
    return PlainTextResponse(await db.cluster.metrics_text())
```

The [operations guide](operations.md#5-watching-it) says which numbers to watch.

**In the log,** Senorita writes what was slow, and which index is missing. When a customer says "it was slow at three o'clock", you want to know what belonged to *their* request. So give each request an id, and tell Senorita:

```python
from uuid import uuid4


@app.middleware("http")
async def give_it_an_id(request: Request, call_next):
    senorita.request_id.set(uuid4().hex)
    response = await call_next(request)
    response.headers["X-Request-ID"] = senorita.request_id.get()
    return response
```

From now on, the client finds the id in each answer, and a [`JsonFormatter`](api.md#jsonformatter) writes it into each line of the log, those of Senorita as well as your own and uvicorn's. The example has a [logging.json](../examples/fastapi/logging.json) for that: `uvicorn main:app --log-config logging.json`.

## When your records have to change

Records in one collection can have different fields, so a new field needs no preparation. Give it a default in the Pydantic model, as `tags` has one, and the old products are fine.

But sometimes you want to change what is there already. Suppose that we want to be sure that every product has a list of tags, also those from the time before there were any. That's a *migration*: a change that is made once, at the next start. Replace the lifespan:

```python
async def tags_for_all(shop):
    await shop.products.where(t"not tags.exists()").update(tags=[])


MIGRATIONS = [
    senorita.Migration(1, "every product has tags", tags_for_all, transaction=True),
]


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with db:
        await db.migrate(MIGRATIONS)
        yield
```

The database remembers which numbers it has done, so you leave the list as it is, and write the next change to its end. With `transaction=True`, a change is done as a whole or not at all, even if the computer loses its power in the middle of it. And it is done before the first request comes in.

You don't need this for keys and indexes. Those are in `senorita.toml`, and a new index is built at the next start.

## On a server, as a Windows service

A window with uvicorn in it is closed some day by somebody. A *service* starts with Windows, and starts again if something happens to it. [WinSW](https://github.com/winsw/winsw) makes one of any program. The example has a file for it, [service.xml](../examples/fastapi/service.xml):

```xml
<service>
  <id>shop</id>
  <name>Shop</name>
  <description>The web application of the shop. Its data is in D:\data\shop.</description>
  <executable>D:\shop\.venv\Scripts\python.exe</executable>
  <arguments>-m uvicorn main:app --port 8000 --log-config logging.json --timeout-graceful-shutdown 10</arguments>
  <workingdirectory>D:\shop</workingdirectory>
  <stoptimeout>60 sec</stoptimeout>
  <onfailure action="restart" delay="10 sec"/>
  <logpath>D:\logs\shop</logpath>
  <log mode="roll-by-size">
    <sizeThreshold>51200</sizeThreshold>
    <keepFiles>10</keepFiles>
  </log>
</service>
```

In these steps, the application is in `D:\shop`, with its `.venv` and a `senorita.toml` like the one [above](#before-others-use-it-backups-and-a-lock), still without `create = false`. Change the paths to yours.

1. **Make an account for the service,** in a console with administrator rights. The first command asks for a password. Without the second one, the password expires some day, and the service does not start any more.

   ```
   net user shop * /add
   powershell Set-LocalUser shop -PasswordNeverExpires 1
   ```

   The account must be able to read `D:\shop`, and to write in `D:\data`, `D:\logs` and `E:\backups`.

2. **Make the database with this account,** because its key belongs to the account that makes it. In a console:

   ```
   runas /user:shop cmd
   ```

   In the window that opens:

   ```
   cd /d D:\shop
   .venv\Scripts\python -c "from senorita import db; print(db.cluster.encryption.create_recovery_key())"
   ```

   This opens the database for the first time, so it is made now, and prints the recovery key. Keep it somewhere else. It opens the data if the account is deleted, if an administrator resets its password, or on another machine. Then add `create = false` to `senorita.toml`.

3. **Install the service.** Save `WinSW-x64.exe` from its releases as `D:\shop\service.exe`, next to `service.xml`, and run `service install` in the console with administrator rights.

4. **Set the account.** In `services.msc`, open the service, choose "Log On", and enter the account and its password. (WinSW can also read them from its file, but there, others could read them, too.)

5. **Start it** with `service start`, and look at the log in `D:\logs\shop`.

**When the service stops,** WinSW sends Ctrl+C. Uvicorn then takes no more requests, gives those under way 10 seconds, and ends the application, which closes the database. If a backup is being made, it waits until that is complete. If all this takes longer than `stoptimeout`, WinSW ends the process by force. Even that loses nothing: what was stored is in the log, and is found there at the next start. Only the backup that was not complete is made again.

The tests of the example stop it with Ctrl+C in the same way. They do not install a service, so try these steps on a machine where nothing depends on them.

**In front of it** belongs a server that speaks HTTPS, such as IIS or Caddy. Uvicorn listens to this machine only, unless `--host` says otherwise.

## When something goes wrong

| You see | It means |
|---|---|
| `ClusterLockedError` at the start | Another program has the database open: a second server, another worker, or a prompt. The message says which one |
| `CollectionNotFound: ... Did you mean ...` | A typing mistake in `db.prodcuts`, or a new collection with a similar name that is not in `senorita.toml` yet |
| `coroutine ... was never awaited` | There is an `await` missing in front of a call to the database |
| `InvalidOperation: this task was started in ...` | `asyncio.gather()` inside a decorated function. Use a loop |
| An empty list where there should be something | A mistyped *field* is no error: `t"prise < 10"` matches nothing, because no record has a `prise` |
| The shop is empty after a restart | It was started in another folder, and has made a new database there. `create = false` prevents that |
| All requests hang while one is working | `senorita.db` in an `async def`, or something else that takes long there, such as `time.sleep()` |
| `EncryptionKeyError` | The server runs with another Windows account than the one that has made the database. The recovery key [opens it](security.md#the-recovery-key) |

## What this page leaves out

- **Who may do what.** Everybody who reaches this shop can change prices. FastAPI's documentation has a chapter on [security](https://fastapi.tiangolo.com/tutorial/security/). If you store passwords, store only their hashes, made with argon2 for example.
- **Limits.** FastAPI can refuse requests that are too big (`max_body_size`), and a proxy in front of it can refuse clients that send too many.
- **Old records.** Decide how long you keep them. `expire = { placed = "365d" }` under `[collections.orders]` deletes each order a year after it was placed, by itself.
- **All the rest of Senorita:** [first steps](first-steps.md), [queries](queries.md), [the setup file](api.md#the-setup-file), [security](security.md), [operations](operations.md).
