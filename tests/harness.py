"""Run the four services in-process against the test containers (end-to-end saga tests)."""

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import aio_pika
import httpx
from sqlalchemy.ext.asyncio import AsyncEngine

from orderflow.contracts import TraceRecord
from orderflow.services.inventory.service import DEFINITION as INVENTORY
from orderflow.services.notifications.service import DEFINITION as NOTIFICATIONS
from orderflow.services.orders.service import DEFINITION as ORDERS
from orderflow.services.payments.providers.fake import FakeProvider
from orderflow.services.payments.service import definition as payments_definition
from orderflow.services.payments.settings import PaymentSettings
from orderflow.shared.broker import TRACE_EXCHANGE
from orderflow.shared.runtime import ServiceDefinition, ServiceRuntime, create_service_app
from orderflow.shared.settings import Settings

FAST: dict[str, Any] = {
    "relay_poll_interval": 0.05,
    "retry_delays_ms": [150, 300, 450],
    "slow_service_delay": 0.5,
    "publish_timeout": 2.0,
    "log_json": False,
}

KEYBOARD = {"sku": "KB-75", "name": "Klawiatura", "quantity": 1, "unit_price_minor": 44900}
DESK = {"sku": "LTD-DESK", "name": "Biurko", "quantity": 1, "unit_price_minor": 249900}


async def wait_for[T](
    probe: Callable[[], Awaitable[T | None]], timeout: float = 20.0, what: str = "condition"
) -> T:
    deadline = time.monotonic() + timeout
    while True:
        value = await probe()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.05)


class TraceCollector:
    def __init__(self, amqp_url: str) -> None:
        self.amqp_url = amqp_url
        self.records: list[TraceRecord] = []
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None

    async def start(self) -> None:
        self._connection = await aio_pika.connect_robust(self.amqp_url)
        channel = await self._connection.channel()
        exchange = await channel.declare_exchange(
            TRACE_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
        )
        queue = await channel.declare_queue(exclusive=True)
        await queue.bind(exchange, routing_key="#")

        async def collect(message: aio_pika.abc.AbstractIncomingMessage) -> None:
            async with message.process():
                self.records.append(TraceRecord.model_validate_json(message.body))

        await queue.consume(collect)

    async def stop(self) -> None:
        if self._connection is not None:
            await self._connection.close()

    def of(self, correlation_id: str, kind: str | None = None) -> list[TraceRecord]:
        return [
            r
            for r in self.records
            if r.correlation_id == correlation_id and (kind is None or r.kind == kind)
        ]


@dataclass
class System:
    runtimes: dict[str, ServiceRuntime]
    orders: httpx.AsyncClient
    inventory: httpx.AsyncClient
    traces: TraceCollector
    clients: list[httpx.AsyncClient] = field(default_factory=list)

    async def place_order(
        self, items: list[dict[str, Any]] | None = None, **simulation: Any
    ) -> dict[str, Any]:
        response = await self.orders.post(
            "/orders",
            json={
                "customer_id": "demo-test",
                "customer_email": "demo@orderflow.test",
                "items": items or [KEYBOARD],
                "simulation": simulation,
            },
        )
        assert response.status_code == 201, response.text
        data: dict[str, Any] = response.json()
        return data

    async def order(self, order_id: str) -> dict[str, Any]:
        data: dict[str, Any] = (await self.orders.get(f"/orders/{order_id}")).json()
        return data

    async def wait_status(self, order_id: str, status: str, timeout: float = 20) -> dict[str, Any]:
        async def probe() -> dict[str, Any] | None:
            order = await self.order(order_id)
            return order if order["status"] == status else None

        return await wait_for(probe, timeout, f"order {order_id} -> {status}")

    async def stock(self, sku: str) -> int:
        stock: int = (await self.inventory.get(f"/products/{sku}")).json()["stock"]
        return stock


def client_for(definition: ServiceDefinition, runtime: ServiceRuntime) -> httpx.AsyncClient:
    app = create_service_app(definition, runtime.settings)
    app.state.runtime = runtime
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


@asynccontextmanager
async def running_system(
    engines: dict[str, AsyncEngine], amqp_url: str, **overrides: Any
) -> AsyncIterator[System]:
    base = {**FAST, "rabbitmq_url": amqp_url, **overrides}
    payment_settings = PaymentSettings(**base, fake_latency_ms=0)
    definitions: dict[str, tuple[ServiceDefinition, Settings]] = {
        "orders": (ORDERS, Settings(**base)),
        "inventory": (INVENTORY, Settings(**base)),
        "payments": (
            payments_definition(payment_settings, FakeProvider(latency_ms=0)),
            payment_settings,
        ),
        "notifications": (NOTIFICATIONS, Settings(**base)),
    }
    traces = TraceCollector(amqp_url)
    await traces.start()
    runtimes = {
        name: ServiceRuntime(d, s, engine=engines[name]) for name, (d, s) in definitions.items()
    }
    for runtime in runtimes.values():
        await runtime.start()
    # Wait until every consumer has declared and bound its queue before the first order.
    for runtime in runtimes.values():
        await asyncio.wait_for(runtime.messaging_ready.wait(), 30)
    system = System(
        runtimes=runtimes,
        orders=client_for(ORDERS, runtimes["orders"]),
        inventory=client_for(INVENTORY, runtimes["inventory"]),
        traces=traces,
    )
    try:
        yield system
    finally:
        await system.orders.aclose()
        await system.inventory.aclose()
        for runtime in runtimes.values():
            await runtime.stop()
        await traces.stop()
