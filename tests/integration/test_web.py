"""Web front end with a fake service client (real Postgres for the timeline, real RabbitMQ)."""

import asyncio
import re
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from orderflow.web.app import create_app
from orderflow.web.clients import ServiceError, Services
from orderflow.web.settings import WebSettings
from tests.conftest import Infra

pytestmark = pytest.mark.integration

PRODUCTS = [
    {
        "sku": "KB-75",
        "name": "Klawiatura",
        "description": "",
        "category": "Peryferia",
        "emoji": "⌨️",
        "price_minor": 44900,
        "stock": 40,
    },
    {
        "sku": "LTD-DESK",
        "name": "Biurko",
        "description": "",
        "category": "Biuro",
        "emoji": "🪑",
        "price_minor": 249900,
        "stock": 3,
    },
]


class FakeServices(Services):
    def __init__(self) -> None:
        super().__init__({"orders": "http://o", "inventory": "http://i"})
        self.placed: list[tuple[dict[str, Any], str]] = []
        self.orders: dict[str, dict[str, Any]] = {}
        self.down = False

    async def products(self) -> list[dict[str, Any]]:
        if self.down:
            raise ServiceError("inventory down")
        return PRODUCTS

    async def place_order(self, body: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        self.placed.append((body, idempotency_key))
        oid = str(uuid4())
        order = {
            "id": oid,
            "customer_id": body["customer_id"],
            "status": "pending",
            "total_minor": sum(i["quantity"] * i["unit_price_minor"] for i in body["items"]),
            "currency": "PLN",
            "cancel_reason": None,
            "cancel_detail": None,
            "simulation": ",".join(k for k, v in body["simulation"].items() if v),
            "created_at": "2026-12-12T10:00:00Z",
            "updated_at": "2026-12-12T10:00:00Z",
            "items": body["items"],
        }
        self.orders[oid] = order
        return order

    async def order(self, order_id: str) -> dict[str, Any] | None:
        return self.orders.get(order_id)

    async def orders_of(self, customer_id: str) -> list[dict[str, Any]]:
        return [o for o in self.orders.values() if o["customer_id"] == customer_id]

    async def payment(self, order_id: str) -> dict[str, Any] | None:
        return None

    async def notifications(self, order_id: str) -> list[dict[str, Any]]:
        return []


@pytest.fixture
def web(
    infra: Infra, databases: object, vhost: str
) -> Iterator[tuple[TestClient, FakeServices, str]]:
    db_url = infra.db_url("web")
    settings = WebSettings(
        database_url=db_url,
        rabbitmq_url=SecretStr(infra.amqp_url(vhost)),
        rate_orders=3,
        admin_token=SecretStr("admin"),
        log_json=False,
    )
    fake = FakeServices()
    with TestClient(create_app(settings, services=fake)) as client:
        yield client, fake, db_url


def csrf(client: TestClient, path: str = "/") -> str:
    match = re.search(r'name="csrf_token" value="([^"]+)"', client.get(path).text)
    assert match
    return match.group(1)


def test_shop_lists_products_with_security_headers(
    web: tuple[TestClient, FakeServices, str],
) -> None:
    client, _, _ = web
    response = client.get("/")
    assert response.status_code == 200
    assert "Klawiatura" in response.text and "zostały 3 szt." in response.text
    assert "default-src 'self'" in response.headers["content-security-policy"]
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers["x-correlation-id"]


def test_shop_survives_inventory_outage(web: tuple[TestClient, FakeServices, str]) -> None:
    client, fake, _ = web
    fake.down = True
    response = client.get("/")
    assert response.status_code == 200
    assert "chwilowo niedostępny" in response.text


def test_post_without_csrf_is_rejected(web: tuple[TestClient, FakeServices, str]) -> None:
    client, _, _ = web
    client.get("/")
    assert client.post("/koszyk/dodaj", data={"sku": "KB-75"}).status_code == 403


def test_cart_checkout_and_order_page(web: tuple[TestClient, FakeServices, str]) -> None:
    client, fake, _ = web
    token = csrf(client)
    added = client.post(
        "/koszyk/dodaj", data={"sku": "KB-75", "csrf_token": token}, headers={"HX-Request": "true"}
    )
    assert "dodano do koszyka" in added.text and 'id="cart-badge"' in added.text
    cart = client.get("/koszyk")
    key = re.search(r'name="idempotency_key" value="([^"]+)"', cart.text)
    assert key
    response = client.post(
        "/zamow",
        data={
            "csrf_token": token,
            "idempotency_key": key.group(1),
            "payment": "decline",
            "duplicate": "true",
        },
        follow_redirects=False,
    )
    assert response.status_code == 303
    body, idem = fake.placed[0]
    assert idem == key.group(1)
    assert body["simulation"]["payment"] == "decline" and body["simulation"]["duplicate"] is True
    assert body["items"] == [
        {"sku": "KB-75", "name": "Klawiatura", "quantity": 1, "unit_price_minor": 44900}
    ]
    assert body["customer_id"].startswith("demo-")

    page = client.get(response.headers["location"])
    assert page.status_code == 200 and "Przepływ zdarzeń" in page.text
    assert "Czeka na magazyn" in client.get(response.headers["location"] + "/stan").text

    # Another guest cannot open it.
    with TestClient(client.app) as other:
        assert other.get(response.headers["location"]).status_code == 404


def test_scenario_and_guest_rate_limit(web: tuple[TestClient, FakeServices, str]) -> None:
    client, fake, _ = web
    token = csrf(client, "/na-zywo")
    for _ in range(3):
        assert (
            client.post(
                "/scenariusz/broker-outage", data={"csrf_token": token}, follow_redirects=False
            ).status_code
            == 303
        )
    assert fake.placed[0][0]["simulation"] == {"broker_outage": 12}
    limited = client.post("/scenariusz/happy", data={"csrf_token": token}, follow_redirects=False)
    assert limited.status_code == 429
    assert "Limit zamówień" in limited.text
    assert client.post("/scenariusz/nope", data={"csrf_token": token}).status_code == 404


def test_order_stream_replays_history(web: tuple[TestClient, FakeServices, str]) -> None:
    client, _fake, db_url = web
    token = csrf(client)
    location = client.post(
        "/scenariusz/happy", data={"csrf_token": token}, follow_redirects=False
    ).headers["location"]
    order_id = location.rsplit("/", 1)[1]

    async def insert() -> None:
        eng = create_async_engine(db_url)
        async with eng.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO timeline (trace_id, at, correlation_id, service, kind, "
                    "event_type, message, data) VALUES "
                    "(:id, :at, :cid, 'orders', 'published', 'order.placed', '', '{}')"
                ),
                {"id": uuid4(), "at": datetime.now(UTC), "cid": order_id.replace("-", "")},
            )
        await eng.dispose()

    asyncio.run(insert())
    with client.stream("GET", location + "/strumien") as stream:
        lines = []
        for line in stream.iter_lines():
            lines.append(line)
            if line.startswith("event: ready"):
                break
    data = next(line for line in lines if line.startswith("data:"))
    assert '"label": "Zamówienie złożone"' in data and '"history": true' in data


def test_pages_render(web: tuple[TestClient, FakeServices, str]) -> None:
    client, _, _ = web
    for path in ("/na-zywo", "/jak-to-dziala", "/koszyk", "/zamowienia"):
        assert client.get(path).status_code == 200, path
    assert client.get("/nie-ma").status_code == 404
    assert client.get("/health").json()["service"] == "web"
    assert client.get("/ready").status_code == 200


def test_internal_reset_needs_token(web: tuple[TestClient, FakeServices, str]) -> None:
    client, _, _ = web
    assert client.post("/internal/reset").status_code == 403
    ok = client.post("/internal/reset", headers={"Authorization": "Bearer admin"})
    assert ok.status_code == 200
