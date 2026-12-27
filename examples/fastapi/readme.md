# The shop

The application that the guide [Senorita in a FastAPI application](../../docs/fastapi.md) builds, step by step: products, a search, orders that take from the stock, and what comes later, such as health and metrics. All of it is in `main.py`.

It has no sign-in: everybody who reaches it can do everything. See [what the guide leaves out](../../docs/fastapi.md#what-this-page-leaves-out).

## Trying it

Copy this folder to a place that OneDrive or Dropbox does not sync. With Senorita installed, in the copy:

```
pip install -r requirements.txt
uvicorn main:app --reload
```

Then open http://127.0.0.1:8000/docs, where every endpoint can be called. The data is in the folder `data`, next to `main.py`. To start over, stop the server and delete it.

## What is where

| File | |
|---|---|
| `main.py` | The whole application |
| `senorita.toml` | The setup of its database |
| `logging.json` | Logs as one JSON object per line: `uvicorn main:app --log-config logging.json` |
| `service.xml` | The shop [as a Windows service](../../docs/fastapi.md#on-a-server-as-a-windows-service) |
| `test_main.py`, `conftest.py` | The tests. They need `pytest` and `httpx2` as well |
