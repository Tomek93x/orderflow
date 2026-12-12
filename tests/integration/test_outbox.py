"""Transactional outbox and relay, including a broker outage."""

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from uuid import uuid4

import aio_pika
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine

from orderflow.contracts import OrderConfirmed
from orderflow.services.orders.models import messaging
from orderflow.shared import context
from orderflow.shared.broker import EVENTS_EXCHANGE, Broker
from orderflow.shared.db import make_session_factory
from orderflow.shared.outbox import add_event
from orderflow.shared.relay import OutboxRelay
from orderflow.shared.trace import Tracer
from tests.conftest import Infra
from tests.harness import KEYBOARD, running_system, wait_for

pytestmark = pytest.mark.integration


@pytest.fixture
async def orders_db(clean_db: dict[str, AsyncEngine]) -> AsyncEngine:
    return clean_db["orders"]


@pytest.fixture
async def broker(amqp_url: str) -> AsyncIterator[Broker]:
    b = Broker(amqp_url, publish_timeout=2)
    await b.connect(retry_forever=False)
    yield b
    await b.close()


@pytest.fixture
async def sink(amqp_url: str) -> AsyncIterator[aio_pika.abc.AbstractQueue]:
    """A queue receiving every domain event."""
    connection = await aio_pika.connect_robust(amqp_url)
    channel = await connection.channel()
    exchange = await channel.declare_exchange(
        EVENTS_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
    )
    queue = await channel.declare_queue(exclusive=True)
    await queue.bind(exchange, routing_key="#")
    yield queue
    await connection.close()


async def pending(engine: AsyncEngine) -> list[object]:
    async with make_session_factory(engine)() as session:
        rows = await session.execute(
            select(messaging.outbox.c.event_id).where(messaging.outbox.c.published_at.is_(None))
        )
        return list(rows.scalars())


def relay_for(engine: AsyncEngine, broker: Broker) -> OutboxRelay:
    return OutboxRelay(
        "orders", make_session_factory(engine), messaging, broker, Tracer("orders", broker)
    )


async def test_event_is_written_only_when_the_transaction_commits(orders_db: AsyncEngine) -> None:
    factory = make_session_factory(orders_db)
    with context.bound(correlation="c-rollback"):
        async with factory() as session:
            await add_event(session, messaging, OrderConfirmed(order_id=uuid4()), producer="orders")
            await session.rollback()
    assert await pending(orders_db) == []

    with context.bound(correlation="c-commit", sim_headers={"x-sim-payment": "decline"}):
        async with factory() as session, session.begin():
            env = await add_event(
                session, messaging, OrderConfirmed(order_id=uuid4()), producer="orders"
            )
    assert await pending(orders_db) == [env.event_id]
    async with factory() as session:
        row = (await session.execute(select(messaging.outbox))).one()
    assert row.correlation_id == "c-commit"
    assert row.headers == {"x-sim-payment": "decline"}


async def test_relay_publishes_and_marks_rows(
    orders_db: AsyncEngine, broker: Broker, sink: aio_pika.abc.AbstractQueue
) -> None:
    factory = make_session_factory(orders_db)
    ids = []
    async with factory() as session, session.begin():
        for _ in range(3):
            with context.bound(correlation="c1", sim_headers={"x-sim-slow": "inventory"}):
                env = await add_event(
                    session, messaging, OrderConfirmed(order_id=uuid4()), producer="orders"
                )
                ids.append(str(env.event_id))

    sent, held = await relay_for(orders_db, broker).run_once()
    assert (sent, held) == (3, 0)
    assert await pending(orders_db) == []

    received = []
    for _ in range(3):
        message = await sink.get(timeout=5)
        await message.ack()
        received.append(message)
    assert [m.message_id for m in received] == ids  # oldest first
    assert received[0].headers["x-sim-slow"] == "inventory"
    assert json.loads(received[0].body)["event_type"] == "order.confirmed"


async def test_relay_keeps_events_when_broker_is_unreachable(
    orders_db: AsyncEngine, broker: Broker
) -> None:
    factory = make_session_factory(orders_db)
    async with factory() as session, session.begin():
        env = await add_event(
            session, messaging, OrderConfirmed(order_id=uuid4()), producer="orders"
        )

    down = Broker("amqp://guest:guest@127.0.0.1:1/", publish_timeout=1)  # never connected
    relay = relay_for(orders_db, down)
    with pytest.raises(ConnectionError):
        await relay.run_once()
    assert await pending(orders_db) == [env.event_id]
    async with factory() as session:
        row = (await session.execute(select(messaging.outbox))).one()
    assert row.attempts == 1 and "not connected" in row.last_error

    sent, _ = await relay_for(orders_db, broker).run_once()  # broker back
    assert sent == 1
    assert await pending(orders_db) == []


async def test_simulated_outage_holds_back_only_that_order(
    orders_db: AsyncEngine, broker: Broker
) -> None:
    factory = make_session_factory(orders_db)
    async with factory() as session, session.begin():
        with context.bound(correlation="down", sim_headers={"x-sim-broker-outage": "1"}):
            held = await add_event(
                session, messaging, OrderConfirmed(order_id=uuid4()), producer="orders"
            )
        with context.bound(correlation="fine"):
            await add_event(session, messaging, OrderConfirmed(order_id=uuid4()), producer="orders")

    relay = relay_for(orders_db, broker)
    assert await relay.run_once() == (1, 1)
    assert await pending(orders_db) == [held.event_id]
    await asyncio.sleep(1.1)
    assert await relay.run_once() == (1, 0)


async def test_orders_accepted_during_real_broker_outage(
    clean_db: dict[str, AsyncEngine], amqp_url: str, infra: Infra
) -> None:
    """RabbitMQ container paused: orders still get 201, events wait in the outbox, then flow."""
    container = infra.rabbit_container.get_wrapped_container()  # type: ignore[attr-defined]
    async with running_system(clean_db, amqp_url, publish_timeout=1.0) as system:
        container.pause()
        try:
            order = await system.place_order([KEYBOARD])
            await asyncio.sleep(2.5)  # the relay tries, times out, backs off
            assert order["id"] in {str(i) for i in await _pending_order_ids(clean_db["orders"])}
            assert (await system.order(order["id"]))["status"] == "pending"
        finally:
            container.unpause()
        await system.wait_status(order["id"], "confirmed", timeout=60)

        async def outbox_drained() -> bool:
            return await pending(clean_db["orders"]) == []

        await wait_for(outbox_drained, what="orders outbox drained")


async def _pending_order_ids(engine: AsyncEngine) -> list[str]:
    async with make_session_factory(engine)() as session:
        rows = await session.execute(
            select(messaging.outbox.c.envelope).where(messaging.outbox.c.published_at.is_(None))
        )
        return [env["payload"]["order_id"] for env in rows.scalars()]


async def test_relay_wakes_up_on_notify(orders_db: AsyncEngine, broker: Broker) -> None:
    """With LISTEN/NOTIFY the relay publishes at once although its fallback poll is 30 s."""
    dsn = orders_db.url.set(drivername="postgresql").render_as_string(hide_password=False)
    relay = OutboxRelay(
        "orders",
        make_session_factory(orders_db),
        messaging,
        broker,
        Tracer("orders", broker),
        listen_dsn=dsn,
        idle_interval=30,
    )
    task = asyncio.create_task(relay.run_forever())
    try:
        await asyncio.sleep(1.0)  # relay idle, listening
        factory = make_session_factory(orders_db)
        async with factory() as session, session.begin():
            await add_event(session, messaging, OrderConfirmed(order_id=uuid4()), producer="orders")

        async def drained() -> bool:
            return await pending(orders_db) == []

        await wait_for(drained, timeout=3, what="published after NOTIFY")
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
