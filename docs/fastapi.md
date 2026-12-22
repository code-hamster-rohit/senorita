# FastAPI guide

How to build a web application with FastAPI on Senorita. The guide explains the example in [examples/fastapi](../examples/fastapi/readme.md): a small shop, with products in a list that has pages and filters, and orders that take from the stock. The code below is from the example, whose tests run with Senorita's own.

- [Opening the cluster](#opening-the-cluster)
- [Endpoints](#endpoints)
- [Input from requests](#input-from-requests)
- [Lists in pages](#lists-in-pages)
- [Transactions](#transactions)
- [Async or plain functions](#async-or-plain-functions)
- [Errors as answers](#errors-as-answers)
- [Request ids and logs](#request-ids-and-logs)
- [Health and metrics](#health-and-metrics)
- [Backups](#backups)
- [One process](#one-process)
- [Running it as a Windows service](#running-it-as-a-windows-service)
- [Tests](#tests)
- [What the example leaves out](#what-the-example-leaves-out)

## Opening the cluster

The application opens the cluster when it starts and closes it when it ends. FastAPI's lifespan is the place for that, in [shop/main.py](../examples/fastapi/shop/main.py):

```python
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
```

- **`migrate()`** makes of the data what this version of the code expects; here it creates indexes. It remembers what it has done, so the application passes the whole list at every start. A new change goes to the end of the list.
- **What the lifespan yields** is in `request.state` during every request.
- **After the `yield`,** the requests are over. The backups are stopped before the cluster is closed, because they use it.

The application does not pass `create=True`. With it, a mistyped folder would be a new and empty shop. Without it, that is an error at the start. The cluster is made once, by `python -m shop.setup`, which also prints the [recovery key](security.md#the-recovery-key).

## Endpoints

A dependency gives the endpoints the database, with a type that editors and mypy know, in [shop/store.py](../examples/fastapi/shop/store.py):

```python
async def get_shop(cluster: Cluster) -> senorita.AsyncDatabase:
    return cluster["shop"]


Shop = Annotated[senorita.AsyncDatabase, Depends(get_shop)]
```

It is an `async def` although it waits for nothing, because FastAPI runs a plain function in a thread, and that takes longer than all it does.

An endpoint awaits the methods of its collections, in [shop/products.py](../examples/fastapi/shop/products.py):

```python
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
```

- **When the call returns, the change is on the disk.** Each operation commits on its own, and requests that commit at the same moment share the waiting ([`durability`](api.md#durability-durability)).
- **The return type decides what the client sees.** `Product` lists its fields. If the records get another one later, such as what the shop paid for the product, it does not leave with them.
- **Prices are `Decimal`.** Senorita stores them exactly, and Pydantic sends them as text.

## Input from requests

Pydantic checks the types, and after that a value from a request can go into a record or on the right side of a comparison. This is the filter of the list, in [shop/products.py](../examples/fastapi/shop/products.py):

```python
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
```

- **Names of fields, operators and sorts never come from a request.** Its `sort` is one of three words, and a table in the code says what each means.
- **`re.escape`** makes ordinary text of what the client typed. Without it, `(` would be an error and `.*` would match everything.
- **`extra="forbid"`** in the model refuses what it does not know. So `?max_prise=10` is an error, and not a list with everything in it.
- **Sizes have limits:** of each text and list in the models, and of a whole request, with `max_body_size` of `FastAPI()`.

The [security guide](security.md#input-from-users) has the reasons.

## Lists in pages

In [shop/products.py](../examples/fastapi/shop/products.py):

```python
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
```

A page ends with a token, and the next one begins where it points to. That takes the same time for the first page and the thousandth, and a product that is added or sold in between makes no other one appear twice ([more on pages](queries.md#sorting-and-paging)).

- **The token goes to the client and comes back,** so it can be anything. One that Senorita did not make raises `ValidationError` when the first record is read. Here that is an error of the client.
- **Each sort has an index** (`index_products` in `store.py`). With it, a page reads about as many records as it shows, and without it, all of them. [`explain()`](queries.md#what-an-index-can-serve) tells.

## Transactions

An order takes several products from the stock and writes itself down: all of it, or nothing. In [shop/orders.py](../examples/fastapi/shop/orders.py):

```python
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
```

```python
@router.post("", status_code=201)
async def place_order(
    new: NewOrder, idempotency_key: Annotated[UUID, Header()], cluster: Cluster
) -> Order:
    """The client makes up the key, a new one for each order. If it gets no
    answer, it sends the same again, and the order is still placed only once."""
    order = Order.model_validate(await cluster.run_transaction(place, idempotency_key, new))
```

- **`run_transaction()`** commits when the function returns, and undoes everything if it raises.
- **It calls the function again** if somebody else changed the same records first. So the function does nothing but read and write in its transaction: an e-mail would be sent again each time.
- **An order can arrive twice,** when the answer to the first one was lost and the client tries again. The client makes up a key for each order, and it becomes the order's `_id`. The second time, the order is there already. If both arrive at the same moment, one of them commits, and the other one starts again and finds it.
- **When very many want the same product at once,** some orders are still too late after five more tries (`max_retries`). That raises `WriteConflict`, and the client gets the answer 503. It can send the order again without a risk, thanks to its key.

A change of a single record needs no transaction. `update_one()` and its relatives are atomic, and they repeat themselves until they succeed.

## Async or plain functions

Every call of the async API is handed over to one of the cluster's threads, so the event loop never waits for the disk. Handing it over and back takes about 0.13 ms when calls come one at a time, and about 0.03 ms each when 64 run at once. Reading a record by its `_id` takes 0.012 ms. (These are measurements on a laptop.)

So an endpoint that makes several calls in a row can be faster as a plain function with the sync API, as this one in [shop/orders.py](../examples/fastapi/shop/orders.py):

```python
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
```

FastAPI runs it in a thread of its own: one hand-over for the whole request. `cluster.sync` is the `Cluster` under the `AsyncCluster`. Never call it in an `async def`, where it would hold up all other requests.

## Errors as answers

In [shop/web.py](../examples/fastapi/shop/web.py):

```python
def add_to(app: FastAPI) -> None:
    app.add_middleware(RequestIds)
    app.add_exception_handler(senorita.DuplicateKeyError, exists_already)
    for error in (
        senorita.WriteConflict,
        senorita.ResourceLimitExceeded,
        senorita.ReadOnlyError,
        senorita.DiskFullError,
    ):
        app.add_exception_handler(error, not_now)
    app.add_exception_handler(Exception, failed)
```

| Error | Answer |
|---|---|
| `DuplicateKeyError`: a product with this number exists | 409 |
| `WriteConflict`: too many changes of the same record at once | 503 with `Retry-After` |
| `ResourceLimitExceeded`: a query took too long, for example | 503 with `Retry-After` |
| `ReadOnlyError`, `DiskFullError`: reading still works, writing does not | 503 with `Retry-After` |
| Everything else is a fault of the code or the machine | 500 |

No answer has the text of an error. It never shows what a record holds, but it can name collections, fields and folders. That is for the log.

## Request ids and logs

`RequestIds` in [shop/web.py](../examples/fastapi/shop/web.py) gives every request an id, or keeps the one that a proxy has sent. It tells Senorita:

```python
        given = Headers(scope=scope).get("x-request-id", "")
        request_id = given if self.ALLOWED.fullmatch(given) else uuid.uuid4().hex
        senorita.request_id.set(request_id)
```

From then on, every line that is logged for this request has the id, if a [`JsonFormatter`](api.md#jsonformatter) writes it: Senorita's [slow queries](operations.md#logs), the application's own lines, and the requests that uvicorn logs. The client finds the id in the answer, as `X-Request-ID`. So one search in the log shows what happened to a request that somebody complains about.

[logging.json](../examples/fastapi/logging.json) sets it up. Pass it to uvicorn with `--log-config logging.json`.

## Health and metrics

In [shop/operations.py](../examples/fastapi/shop/operations.py):

```python
@router.get("/health")
async def health(cluster: Cluster, response: Response) -> dict[str, str]:
    """For a monitor. The rest of `health()` names folders, so it stays here."""
    status: str = (await cluster.health())["status"]
    if status == "read-only":
        response.status_code = 503
    return {"status": status}
```

`/metrics` has the text for Prometheus, for those who know its token. It shows how much the shop sells, so it is not for everybody. The [operations guide](operations.md#5-watching-it) says which numbers to watch.

## Backups

Only one process can have the cluster open, so the application makes its own backups. A task does it as long as the application runs, in [shop/operations.py](../examples/fastapi/shop/operations.py):

```python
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
```

- **The age of the last backup decides,** not the time since the start. Otherwise, a shop that is restarted every 50 minutes would never have one.
- **Requests go on** while a backup is made.
- **A backup that fails** is logged, and tried again after five minutes.
- **When the application ends** during a backup, the backup is given up. It has no `BACKUP.json` then, so nobody takes it for a whole one, and it is deleted after a day.

`check()`, `compact()` and `rotate_data_key()` can run the same way. The [operations guide](operations.md) says when they are worth it, how to restore a backup, and how to find out whether one is any good.

## One process

One process has the cluster open, and a second one gets `ClusterLockedError`. So:

- **One worker.** Do not pass `--workers` to uvicorn, and do not set the variable `WEB_CONCURRENCY`. Requests still run at the same time: Senorita reads and writes in several threads.
- **Scripts** that work on the data run while the application is stopped, or they are endpoints of it.
- **`--reload`** is fine for development. It ends the old process before it starts the new one.

## Running it as a Windows service

[WinSW](https://github.com/winsw/winsw) makes a service of any program. The example has a configuration for it, [service.xml](../examples/fastapi/service.xml):

```xml
<service>
  <id>shop</id>
  <name>Shop</name>
  <description>The web application of the shop. Its data is in D:\data\shop.</description>
  <executable>D:\shop\.venv\Scripts\python.exe</executable>
  <arguments>-m uvicorn shop.main:create_app --factory --port 8000 --log-config logging.json --timeout-graceful-shutdown 10</arguments>
  <workingdirectory>D:\shop</workingdirectory>
  <env name="SHOP_DATA" value="D:\data\shop"/>
  <env name="SHOP_BACKUPS" value="E:\backups\shop"/>
  <stoptimeout>60 sec</stoptimeout>
  <onfailure action="restart" delay="10 sec"/>
  <logpath>D:\logs\shop</logpath>
  <log mode="roll-by-size">
    <sizeThreshold>51200</sizeThreshold>
    <keepFiles>10</keepFiles>
  </log>
</service>
```

In these steps, the application is in `D:\shop`, with a virtual environment that has the packages. Change the paths in the file to yours.

1. **Make an account for the service,** in a console with administrator rights. The first command asks for a password. Without the second one, the password expires some day, and the service does not start any more.

   ```
   net user shop * /add
   powershell Set-LocalUser shop -PasswordNeverExpires 1
   ```

   The account must be able to read `D:\shop`, and to write in `D:\data`, `D:\logs` and `E:\backups`.

2. **Make the cluster with this account,** because its key belongs to the account that makes it:

   ```
   runas /user:shop cmd
   ```

   In the window that opens:

   ```
   cd /d D:\shop
   set SHOP_DATA=D:\data\shop
   .venv\Scripts\python -m shop.setup
   ```

   Keep the recovery key somewhere else. It opens the data if the account is deleted, if an administrator resets its password, or on another machine.

3. **Install the service.** Save `WinSW-x64.exe` from its releases as `D:\shop\service.exe`, next to `service.xml`, and run `service install` in the console with administrator rights.

4. **Set the account.** In `services.msc`, open the service, choose "Log On", and enter the account and its password. (WinSW can also read them from its file, but there, others could read them, too.)

5. **Start it** with `service start`, and look at the log in `D:\logs\shop`.

**When the service stops,** WinSW sends Ctrl+C. Uvicorn then takes no more requests, gives those under way 10 seconds, and ends the application, which closes the cluster. If all this takes longer than `stoptimeout`, WinSW ends the process by force. Even that loses nothing that was committed: the next start reads it from the log.

The tests of the example stop it with Ctrl+C in the same way. They do not install a service, so try these steps on a machine where nothing depends on them.

**In front of it** belongs a server that speaks HTTPS, such as IIS or Caddy. Uvicorn listens to this machine only (`127.0.0.1`), unless `--host` says otherwise.

## Tests

`create_app()` takes the settings, so a test needs no variables and no files. In [test_shop.py](../examples/fastapi/test_shop.py):

```python
@pytest.fixture
def client() -> Iterator[TestClient]:
    with TestClient(create_app(Settings(data=":memory:", metrics_token="let-me-in"))) as client:
        yield client
```

Every test gets a cluster of its own. In memory it takes a few milliseconds, and it is a real one: the same queries, transactions, indexes and errors. Only what concerns the disk is missing, such as backups. A test of that opens a cluster in `tmp_path`, with `encryption="none"`.

## What the example leaves out

- **Who may do what.** Everybody who reaches the shop can change prices and read orders. FastAPI's documentation has a chapter on [security](https://fastapi.tiangolo.com/tutorial/security/). Keep passwords only as hashes, made with argon2 for example.
- **Limits per client.** One client can use up the whole server. Proxies can limit that.
- **Old orders and personal data.** Decide how long to keep them. An index with [`expire_after`](api.md#collectioncreate_index) deletes records by itself.
