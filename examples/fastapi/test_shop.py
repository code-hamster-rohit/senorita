"""Tests of the shop. Most use a cluster in memory, a new one for each test."""

import asyncio
import ctypes
import json
import os
import re
import subprocess
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx2 as httpx
import pytest
from fastapi.testclient import TestClient

import senorita
from shop.main import create_app
from shop.operations import back_up_if_due
from shop.settings import Settings
from shop.store import get_cluster

HERE = Path(__file__).parent


@pytest.fixture
def client() -> Iterator[TestClient]:
    with TestClient(create_app(Settings(data=":memory:", metrics_token="let-me-in"))) as client:
        yield client


def add(client: TestClient, number: str = "CHAIR-1", **fields: Any) -> str:
    product = {"number": number, "name": number.lower(), "category": "office", "price": "12.50"}
    answer = client.post("/products", json={**product, "stock": 10, **fields})
    assert answer.status_code == 201, answer.text
    return answer.json()["id"]


def order(client: TestClient, *lines: tuple[str, int], key: Any = None) -> httpx.Response:
    wanted = [{"product": product, "pieces": pieces} for product, pieces in lines]
    return client.post(
        "/orders",
        json={"customer": "Ana", "lines": wanted},
        headers={"Idempotency-Key": str(key or uuid4())},
    )


def stock(client: TestClient, product: str) -> int:
    return client.get(f"/products/{product}").json()["stock"]


# -- products


def test_a_product_is_added_changed_and_delivered(client: TestClient) -> None:
    product = add(client, name="Office chair")
    expected = {
        "id": product,
        "number": "CHAIR-1",
        "name": "Office chair",
        "category": "office",
        "price": "12.50",
        "stock": 10,
    }
    assert client.get(f"/products/{product}").json() == expected
    changed = client.patch(f"/products/{product}", json={"price": "9.99", "name": None})
    assert changed.json() == expected | {"price": "9.99"}
    assert client.post(f"/products/{product}/deliveries", json={"pieces": 5}).json()["stock"] == 15


def test_a_number_exists_once(client: TestClient) -> None:
    add(client)
    product = {"number": "CHAIR-1", "name": "Another", "category": "office", "price": 1}
    again = client.post("/products", json=product)
    assert (again.status_code, again.json()) == (409, {"detail": "there is one already"})


def test_a_product_that_does_not_exist(client: TestClient) -> None:
    url = f"/products/{uuid4()}"
    assert client.get(url).status_code == 404
    assert client.patch(url, json={"name": "New"}).status_code == 404
    assert client.post(f"{url}/deliveries", json={"pieces": 1}).status_code == 404


@pytest.mark.parametrize(
    "query",
    [
        "limit=0",
        "limit=101",
        "sort=stock",
        "max_price=cheap",
        "category[$ne]=office",
        "after=nonsense",
        "after=" + "A" * 2001,
    ],
)
def test_a_search_that_is_not_valid(client: TestClient, query: str) -> None:
    assert client.get(f"/products?{query}").status_code == 422


def test_input_that_is_not_valid(client: TestClient) -> None:
    product = add(client)
    url = f"/products/{product}"
    assert client.patch(url, json={"stock": 1}).status_code == 422, "only by a delivery"
    assert client.patch(url, json={}).status_code == 422
    assert client.patch(url, json={"name": {"$ne": ""}}).status_code == 422
    assert client.patch(url, json={"price": "0.001"}).status_code == 422
    assert client.patch(url, json={"name": "x" * 200_000}).status_code == 413
    assert client.get(url).json()["name"] == "chair-1"


def test_the_list_comes_in_pages(client: TestClient) -> None:
    for n in range(25):
        add(client, f"P-{n:03}", price=str(1 + n % 7), category=("office", "home")[n % 2])
    for query, wanted in (("sort=name", 25), ("sort=-price", 25), ("category=home&sort=price", 12)):
        page = client.get(f"/products?{query}&limit=10").json()
        products = page["products"]
        while page["next"] is not None:
            assert len(page["products"]) == 10
            page = client.get(f"/products?{query}&limit=10&after={page['next']}").json()
            products += page["products"]
        assert len({product["id"] for product in products}) == len(products) == wanted
        prices = [float(product["price"]) for product in products]
        if "price" in query:
            assert prices == sorted(prices, reverse="-price" in query)


def test_filters(client: TestClient) -> None:
    add(client, "LAMP-1", name="Desk lamp (small)", price="20", stock=0)
    add(client, "LAMP-2", name="Desk lamp (large)", price="35")
    add(client, "SOFA-1", name="Sofa", price="400", category="home")

    def numbers(**query: Any) -> list[str]:
        return [p["number"] for p in client.get("/products", params=query).json()["products"]]

    assert numbers(name="LAMP (") == ["LAMP-2", "LAMP-1"]
    assert numbers(name=".*") == []
    assert numbers(category="home") == ["SOFA-1"]
    assert numbers(max_price="35.00", sort="-price") == ["LAMP-2", "LAMP-1"]
    assert numbers(name="lamp", max_price=100, in_stock=True) == ["LAMP-2"]


# -- orders


def test_an_order_takes_from_the_stock(client: TestClient) -> None:
    chair, lamp = add(client, "CHAIR-1", price="120.10"), add(client, "LAMP-1", price="35")
    placed = order(client, (chair, 2), (lamp, 10))
    assert placed.status_code == 201
    assert placed.json()["total"] == "590.20"
    assert (stock(client, chair), stock(client, lamp)) == (8, 0)
    url = f"/orders/{placed.json()['id']}"
    assert client.get(url).json() == placed.json()
    products = client.get(f"{url}/products").json()
    assert {product["number"] for product in products} == {"CHAIR-1", "LAMP-1"}
    assert client.get(f"/orders/{uuid4()}").status_code == 404
    assert client.get(f"/orders/{uuid4()}/products").status_code == 404


def test_an_order_that_cannot_be_filled_takes_nothing(client: TestClient) -> None:
    chair, lamp = add(client, "CHAIR-1"), add(client, "LAMP-1", stock=1)
    assert order(client, (chair, 2), (lamp, 2)).status_code == 409
    assert (stock(client, chair), stock(client, lamp)) == (10, 1)


def test_an_order_that_is_sent_again_is_placed_once(client: TestClient) -> None:
    chair, key = add(client, stock=2), uuid4()
    first = order(client, (chair, 2), key=key)
    again = order(client, (chair, 2), key=key)
    assert (again.status_code, again.json()) == (201, first.json())
    assert stock(client, chair) == 0
    assert order(client, (chair, 1), key=key).status_code == 422, "another order"


def test_many_orders_at_once(client: TestClient) -> None:
    """Each is placed or refused, and no piece is sold twice. Every order is
    sent twice at the same time, and again if the answer says so."""
    chair, keys = add(client, stock=10), [uuid4() for _ in range(15)]

    def send(key: Any) -> int:
        while (answer := order(client, (chair, 1), key=key)).status_code == 503:
            assert answer.headers["Retry-After"]
        return answer.status_code

    with ThreadPoolExecutor(8) as threads:
        codes = list(threads.map(send, keys + keys))
    assert stock(client, chair) == 0
    assert codes.count(201) >= 10
    assert set(codes) == {201, 409}


# -- what every answer has


def test_request_ids(client: TestClient) -> None:
    def given(request_id: str) -> str:
        return client.get("/health", headers={"X-Request-ID": request_id}).headers["X-Request-ID"]

    assert given("abc-123") == "abc-123"
    for bad in ("", 'a"b', "a" * 65):
        assert re.fullmatch("[0-9a-f]{32}", given(bad))
    assert client.get("/nowhere").headers["X-Request-ID"]


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (senorita.DuplicateKeyError("detail", key=1), 409),
        (senorita.WriteConflict("detail"), 503),
        (senorita.ResourceLimitExceeded("detail"), 503),
        (senorita.ReadOnlyError("detail"), 503),
        (senorita.CorruptionError("detail"), 500),
        (KeyError("detail"), 500),
    ],
)
def test_errors(error: Exception, code: int) -> None:
    app = create_app(Settings(data=":memory:"))

    @app.get("/fails")
    async def fails() -> None:
        raise error

    with TestClient(app, raise_server_exceptions=False) as client:
        answer = client.get("/fails", headers={"X-Request-ID": "abc"})
    assert answer.status_code == code
    assert "detail" not in answer.json()["detail"], "what went wrong stays in the log"
    assert answer.headers["X-Request-ID"] == "abc"


# -- operation


def test_health(client: TestClient) -> None:
    assert client.get("/health").json() == {"status": "ok"}

    class Broken:
        async def health(self) -> dict[str, str]:
            return {"status": "read-only", "reason": "D:/data/shop is full"}

    client.app.dependency_overrides[get_cluster] = Broken  # type: ignore[attr-defined]
    answer = client.get("/health")
    assert (answer.status_code, answer.json()) == (503, {"status": "read-only"})


def test_metrics_need_the_token(client: TestClient) -> None:
    for headers in ({}, {"Authorization": "Bearer wrong"}, {"Authorization": "Basic let-me-in"}):
        assert client.get("/metrics", headers=headers).status_code == 401
    answer = client.get("/metrics", headers={"Authorization": "Bearer let-me-in"})
    assert "senorita_commits_total" in answer.text
    with TestClient(create_app(Settings(data=":memory:"))) as other:
        assert other.get("/metrics", headers={"Authorization": "Bearer "}).status_code == 401


def test_a_backup_is_due_by_the_age_of_the_last_one(tmp_path: Path) -> None:
    async def run() -> None:
        data, folder = tmp_path / "data", tmp_path / "backups"
        async with senorita.open_async(data, create=True, encryption="none") as cluster:
            await cluster["shop"]["products"].insert_one({"name": "Chair"})
            assert await back_up_if_due(cluster, folder, 60) == 60
            assert 50 < await back_up_if_due(cluster, folder, 60) < 60
            await asyncio.sleep(1)
            assert await back_up_if_due(cluster, folder, 0.5) == 0.5
        kinds = [backup.kind for backup in senorita.list_backups(folder)]
        assert kinds == ["full", "incremental"]

    asyncio.run(run())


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


def test_the_shop_as_a_service(tmp_path: Path) -> None:
    data, backups, output = tmp_path / "data", tmp_path / "backups", tmp_path / "shop.out.log"
    env = {**os.environ, "SHOP_DATA": str(data), "SHOP_BACKUPS": str(backups)}
    here: dict[str, Any] = {"cwd": HERE, "env": env, "creationflags": subprocess.CREATE_NO_WINDOW}
    # Whoever runs the tests may ignore Ctrl+C, and a process inherits that.
    ctypes.WinDLL("kernel32").SetConsoleCtrlHandler(None, False)

    def python(*arguments: str) -> subprocess.CompletedProcess[str]:
        command = [sys.executable, *arguments]
        return subprocess.run(command, timeout=60, text=True, capture_output=True, **here)

    command = ["-m", "uvicorn", "shop.main:create_app", "--factory", "--port", "0"]
    command += ["--log-config", "logging.json", "--timeout-graceful-shutdown", "10"]
    assert "no Senorita cluster" in python(*command).stdout, "a wrong folder is an error"
    setup = python("-m", "shop.setup")
    assert re.search(r"^[0-9A-Z-]{28,}$", setup.stdout, re.MULTILINE), setup.stderr
    assert "set up already" in python("-m", "shop.setup").stderr

    with output.open("wb") as file:
        shop = subprocess.Popen([sys.executable, *command], stdout=file, **here)
    try:
        deadline = time.monotonic() + 30
        while not (running := re.search(r"running on (http://[\d.:]+)", output.read_text("utf-8"))):
            assert shop.poll() is None, output.read_text("utf-8")
            assert time.monotonic() < deadline, output.read_text("utf-8")
            time.sleep(0.05)
        product = {"number": "CHAIR-1", "name": "Chair", "category": "office", "price": 1}
        answer = httpx.post(
            f"{running[1]}/products", json=product, headers={"X-Request-ID": "the-first"}
        )
        assert answer.status_code == 201
        assert "ClusterLockedError" in python(*command).stdout, "a second process"
        assert python("-c", STOP, str(shop.pid)).returncode == 0
        shop.wait(timeout=30)
    finally:
        shop.kill()

    lines = [json.loads(line) for line in output.read_text("utf-8").splitlines()]
    assert any(line.get("request_id") == "the-first" and "201" in line["message"] for line in lines)
    assert "Application shutdown complete." in [line["message"] for line in lines]
    assert len(senorita.list_backups(backups)) == 1
    with senorita.open_cluster(data, encryption=senorita.Encryption("keyring")) as cluster:
        assert cluster["shop"]["products"].count() == 1
