"""Tests of the shop. Most use a database in the memory, a new one for each test."""

import asyncio
import ctypes
import json
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import httpx2 as httpx
import pytest
from fastapi.testclient import TestClient

import main
import senorita
from main import app

HERE = Path(__file__).parent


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


def add(client, name="Chair", **fields):
    product = {"name": name, "price": "12.50", "stock": 10, **fields}
    assert client.post("/products", json=product).status_code == 201


def order(client, *lines, key=None):
    wanted = [{"product": product, "pieces": pieces} for product, pieces in lines]
    return client.post(
        "/orders",
        json={"customer": "Asha", "lines": wanted},
        headers={"Idempotency-Key": str(key or uuid4())},
    )


def stock(client, name="Chair"):
    return client.get(f"/products/{name}").json()["stock"]


# -- products


def test_a_product_is_changed_delivered_and_deleted(client):
    add(client)
    changed = client.patch("/products/Chair", json={"price": "9.99", "tags": None})
    assert changed.json() == {"name": "Chair", "price": "9.99", "stock": 10, "tags": []}
    assert client.post("/products/Chair/deliveries?pieces=5").json()["stock"] == 15
    assert client.delete("/products/Chair").status_code == 204
    assert client.get("/products/Chair").status_code == 404


def test_a_name_exists_once(client):
    add(client)
    again = client.post("/products", json={"name": "Chair", "price": 1})
    assert (again.status_code, again.json()) == (409, {"detail": "there is one already"})


def test_a_product_that_does_not_exist(client):
    assert client.get("/products/Nothing").status_code == 404
    assert client.patch("/products/Nothing", json={"price": 1}).status_code == 404
    assert client.post("/products/Nothing/deliveries?pieces=1").status_code == 404
    assert client.delete("/products/Nothing").status_code == 404


def test_input_that_is_not_valid(client):
    add(client)
    for change in ({}, {"price": 0}, {"price": "0.001"}, {"tags": {"$ne": ""}}, {"stock": 1}):
        assert client.patch("/products/Chair", json=change).status_code == 422
    for query in ("page=0", "max_price=cheap", "in_stock=perhaps"):
        assert client.get(f"/products?{query}").status_code == 422
    assert client.post("/products/Chair/deliveries?pieces=-1").status_code == 422
    assert client.get("/products/Chair").json()["price"] == "12.50"


def test_searching(client):
    add(client, "Desk lamp (small)", price="20", stock=0)
    add(client, "Desk lamp (large)", price="35")
    add(client, "Sofa", price="400")

    def names(**query):
        return [product["name"] for product in client.get("/products", params=query).json()]

    assert names(text="LAMP (") == ["Desk lamp (large)", "Desk lamp (small)"]
    assert names(max_price="35.00", in_stock=True) == ["Desk lamp (large)"]
    for typed in (".*", "x' or name != '", "{name}", "$ne"):
        assert names(text=typed) == []


def test_the_list_has_pages(client):
    for number in range(45):
        add(client, f"Chair {number:02}")
    pages = [client.get(f"/products?page={page}").json() for page in (1, 2, 3, 4)]
    assert [len(page) for page in pages] == [20, 20, 5, 0]
    names = [product["name"] for page in pages for product in page]
    assert names == sorted(set(names))


# -- orders


def test_an_order_takes_from_the_stock(client):
    add(client, "Chair", price="120.10")
    add(client, "Desk lamp", price="35")
    placed = order(client, ("Chair", 2), ("Desk lamp", 10))
    assert placed.status_code == 201
    assert placed.json()["total"] == "590.20"
    assert (stock(client), stock(client, "Desk lamp")) == (8, 0)
    products = client.get(f"/orders/{placed.json()['id']}/products").json()
    assert {product["name"] for product in products} == {"Chair", "Desk lamp"}
    assert client.get("/orders/nothing/products").status_code == 404


def test_an_order_that_cannot_be_filled_takes_nothing(client):
    add(client, "Chair")
    add(client, "Desk lamp", stock=1)
    refused = order(client, ("Chair", 2), ("Desk lamp", 2))
    assert (refused.status_code, refused.json()["detail"]) == (409, "only 1 left of Desk lamp")
    assert order(client, ("Chair", 2), ("Spaceship", 1)).status_code == 404
    assert (stock(client), stock(client, "Desk lamp")) == (10, 1)


def test_an_order_that_is_sent_again_is_placed_once(client):
    add(client, stock=2)
    key = uuid4()
    first, again = order(client, ("Chair", 2), key=key), order(client, ("Chair", 2), key=key)
    assert (again.status_code, again.json()) == (201, first.json())
    assert stock(client) == 0


def test_thirty_customers_and_ten_chairs(client):
    """Each order is sent twice at the same time, and no chair is sold twice."""
    add(client, stock=10)
    keys = [uuid4() for _ in range(30)]
    with ThreadPoolExecutor(12) as crowd:
        answers = list(crowd.map(lambda key: order(client, ("Chair", 1), key=key), keys * 2))
    placed = {answer.json()["id"] for answer in answers if answer.status_code == 201}
    assert {answer.status_code for answer in answers} == {201, 409}
    assert (len(placed), stock(client)) == (10, 0)


# -- what every answer has, and what comes later


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (senorita.CollectionNotFound("secret"), 404),
        (senorita.DuplicateKeyError("secret", key=1), 409),
        (senorita.ValidationError("secret"), 422),
        (senorita.WriteConflict("secret"), 503),
        (senorita.ResourceLimitExceeded("secret"), 503),
        (senorita.DiskFullError("secret"), 500),
    ],
)
def test_errors_as_answers(client, monkeypatch, error, code):
    async def fails(order, key):
        raise error

    monkeypatch.setattr(main, "place", fails)
    quiet = TestClient(app, raise_server_exceptions=False)
    answer = order(quiet, ("Chair", 1))
    assert answer.status_code == code
    assert "secret" not in answer.text, "what went wrong stays in the log"


def test_every_answer_has_an_id(client):
    ids = {client.get(path).headers["X-Request-ID"] for path in ("/products", "/health", "/no")}
    assert len(ids) == 3


def test_health(client, monkeypatch):
    assert client.get("/health").json() == {"status": "ok"}

    async def broken(cluster):
        return {"status": "read-only", "reason": "D:/data/shop is full"}

    monkeypatch.setattr(senorita.AsyncCluster, "health", broken)
    answer = client.get("/health")
    assert (answer.status_code, answer.json()) == (503, {"status": "read-only"})


def test_the_numbers_need_a_token(client, monkeypatch):
    def asked(token):
        return client.get("/metrics", headers={"Authorization": f"Bearer {token}"})

    assert asked("").status_code == asked("let-me-in").status_code == 401, "nobody has set one"
    monkeypatch.setenv("SHOP_METRICS_TOKEN", "let-me-in")
    assert client.get("/metrics").status_code in (401, 403)
    assert asked("wrong").status_code == 401
    assert "senorita_commits_total" in asked("let-me-in").text


def test_old_products_get_their_tags(monkeypatch):
    monkeypatch.setenv("SENORITA_DATABASE__FOLDER", ":memory:")
    senorita.db.products.add(name="From before", price=5, stock=1)
    with TestClient(app) as client:
        assert client.get("/products/From before").json()["tags"] == []


# -- on a server

#: Like the setup in "Before others use it".
SETUP = """
[database]
folder = "data"

[collections.products]
key = "name"

[backup]
folder = "backups"
every = "1h"

[security]
key_provider = "keyring"
"""

#: Sends Ctrl+C to the console of a process, as a service manager does.
STOP = """
import ctypes, sys, time
console = ctypes.WinDLL("kernel32")
console.FreeConsole()
if not console.AttachConsole(int(sys.argv[1])):
    sys.exit("there is no console")
console.SetConsoleCtrlHandler(None, True)
console.GenerateConsoleCtrlEvent(0, 0)
time.sleep(0.5)
"""

KEY = "from senorita import db; print(db.cluster.encryption.create_recovery_key())"


def test_the_shop_as_a_service(tmp_path):
    setup, output = tmp_path / "senorita.toml", tmp_path / "shop.out.log"
    env = {**os.environ, "SENORITA_CONFIG": str(setup)}
    here = {"cwd": HERE, "env": env, "creationflags": subprocess.CREATE_NO_WINDOW}
    # Whoever runs the tests may ignore Ctrl+C, and a process inherits that.
    ctypes.WinDLL("kernel32").SetConsoleCtrlHandler(None, False)

    def python(*arguments):
        command = [sys.executable, *arguments]
        return subprocess.run(command, timeout=60, text=True, capture_output=True, **here)

    command = ["-m", "uvicorn", "main:app", "--port", "0"]
    command += ["--log-config", "logging.json", "--timeout-graceful-shutdown", "10"]
    setup.write_text(SETUP.replace("[database]", "[database]\ncreate = false"), "utf-8")
    assert "there is no database in" in python(*command).stdout, "a wrong folder is an error"
    setup.write_text(SETUP, "utf-8")
    made = python("-W", "ignore", "-c", KEY)
    assert re.fullmatch(r"[0-9A-Z-]{28,}\n", made.stdout), made.stderr
    setup.write_text(SETUP.replace("[database]", "[database]\ncreate = false"), "utf-8")

    with output.open("wb") as file:
        shop = subprocess.Popen([sys.executable, *command], stdout=file, **here)
    try:
        deadline = time.monotonic() + 30
        while not (running := re.search(r"running on (http://[\d.:]+)", output.read_text("utf-8"))):
            assert shop.poll() is None, output.read_text("utf-8")
            assert time.monotonic() < deadline, output.read_text("utf-8")
            time.sleep(0.05)
        answer = httpx.post(f"{running[1]}/products", json={"name": "Chair", "price": 1})
        assert answer.status_code == 201
        assert "ClusterLockedError" in python(*command).stdout, "a second process"
        assert python("-c", STOP, str(shop.pid)).returncode == 0
        shop.wait(timeout=30)
    finally:
        shop.kill()

    lines = [json.loads(line) for line in output.read_text("utf-8").splitlines()]
    request = answer.headers["X-Request-ID"]
    assert any(line.get("request_id") == request and "201" in line["message"] for line in lines)
    assert "Application shutdown complete." in [line["message"] for line in lines]
    [backup] = senorita.list_backups(tmp_path / "backups")
    assert backup.encrypted
    key = senorita.Encryption("keyring")
    with senorita.open_cluster(tmp_path / "data", encryption=key) as cluster:
        assert cluster["main"]["products"].count() == 1


def test_the_lifespan_can_be_run_again():
    """As `--reload` and tests do."""

    async def runs():
        async with main.lifespan(app):
            return await main.db.products.count()

    os.environ["SENORITA_DATABASE__FOLDER"] = ":memory:"
    try:
        assert [asyncio.run(runs()) for _ in range(3)] == [0, 0, 0]
    finally:
        del os.environ["SENORITA_DATABASE__FOLDER"]
