# The shop

A small web application with FastAPI and Senorita: products with a unique number, in a list with pages and filters, and orders that take from the stock. The [FastAPI guide](../../docs/fastapi.md) explains it.

It has no sign-in: everybody who reaches it can do everything. See [what it leaves out](../../docs/fastapi.md#what-the-example-leaves-out).

## Trying it

With Senorita installed, in this folder:

```
pip install -r requirements.txt
set SHOP_DATA=:memory:
python -m uvicorn shop.main:create_app --factory
```

(In PowerShell, the second line is `$env:SHOP_DATA = ":memory:"`.) Then open http://127.0.0.1:8000/docs, where every endpoint can be called.

To keep the data, name a folder that does not exist yet, on a local disk that no cloud service syncs, and make the cluster once:

```
set SHOP_DATA=C:\data\shop
python -m shop.setup
python -m uvicorn shop.main:create_app --factory
```

| Variable | |
|---|---|
| `SHOP_DATA` | The data folder, or `:memory:` |
| `SHOP_BACKUPS` | The folder for backups. Without it, none are made |
| `SHOP_BACKUP_EVERY` | How old the last backup may get, in seconds: 3600 by default |
| `SHOP_METRICS_TOKEN` | The token that opens `/metrics`. Without it, nobody can read them |

## What is where

| File | |
|---|---|
| `shop/main.py` | Puts everything together, opens the cluster and closes it |
| `shop/settings.py` | The variables above |
| `shop/setup.py` | Makes the cluster and its recovery key, once |
| `shop/store.py` | The cluster, its indexes, and how the endpoints get it |
| `shop/products.py` | The products, their list and its filters |
| `shop/orders.py` | The orders, each in one transaction |
| `shop/operations.py` | Health, metrics and backups |
| `shop/web.py` | Request ids, and errors as answers |
| `logging.json` | Logs as one JSON object per line |
| `service.xml` | The shop as a Windows service |
| `test_shop.py` | The tests. They need `pytest` and `httpx2` as well |
