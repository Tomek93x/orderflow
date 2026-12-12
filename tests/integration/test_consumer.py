"""Idempotent consumer: the same event twice, retries with backoff, dead-letter queue."""

import json
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import aio_pika
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from orderflow.contracts import EventEnvelope, OrderConfirmed
from orderflow.services.notifications.models import messaging
from orderflow.shared.broker import Broker, dlq_name
from orderflow.shared.consumer import Consumer
from orderflow.shared.db import make_session_factory
from orderflow.shared.trace import Tracer
from tests.harness import wait_for

pytestmark = pytest.mark.integration


class Recorder:
    def __init__(self, fail_times: int = 0) -> None:
        self.calls: list[str] = []
        self.fail_times = fail_times

    async def __call__(self, session: AsyncSession, event: Any, envelope: EventEnvelope) -> None:
        self.calls.append(str(envelope.event_id))
        if len(self.calls) <= self.fail_times:
            raise RuntimeError(f"boom {len(self.calls)}")


@pytest.fixture
async def broker(amqp_url: str) -> AsyncIterator[Broker]:
    b = Broker(amqp_url, publish_timeout=2)
    await b.connect(retry_forever=False)
    yield b
    await b.close()


async def start_consumer(engine: AsyncEngine, broker: Broker, handler: Recorder) -> Consumer:
    consumer = Consumer(
        "notifications",
        make_session_factory(engine),
        messaging,
        {"order.confirmed": handler},
        broker,
        Tracer("notifications", broker),
        retry_delays_ms=[100, 200, 300],
    )
    await consumer.start()
    return consumer


def confirmed_envelope() -> EventEnvelope:
    return EventEnvelope(
        event_type="order.confirmed",
        version=1,
        producer="test",
        correlation_id="c",
        payload=OrderConfirmed(order_id=uuid4()).model_dump(mode="json"),
    )


async def publish(broker: Broker, body: bytes, routing_key: str = "order.confirmed") -> None:
    await broker.publish_event(routing_key, body, message_id="m", correlation_id="c")


async def processed_count(engine: AsyncEngine) -> int:
    async with make_session_factory(engine)() as session:
        return int(
            await session.scalar(select(func.count()).select_from(messaging.processed_events)) or 0
        )


async def dlq_messages(amqp_url: str, service: str) -> list[aio_pika.abc.AbstractIncomingMessage]:
    connection = await aio_pika.connect_robust(amqp_url)
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue(dlq_name(service), durable=True)
        out = []
        while (message := await queue.get(no_ack=True, fail=False)) is not None:
            out.append(message)
        return out


async def test_same_event_twice_is_handled_once(
    clean_db: dict[str, AsyncEngine], broker: Broker
) -> None:
    engine = clean_db["notifications"]
    handler = Recorder()
    await start_consumer(engine, broker, handler)
    body = confirmed_envelope().model_dump_json().encode()
    await publish(broker, body)
    await publish(broker, body)

    async def two_deliveries_settled() -> bool:
        return len(handler.calls) == 1 and await processed_count(engine) == 1

    await wait_for(two_deliveries_settled, what="first delivery processed")
    # Give the duplicate time to arrive: it must not reach the handler.
    import asyncio

    await asyncio.sleep(0.5)
    assert len(handler.calls) == 1
    assert await processed_count(engine) == 1


async def test_failed_handler_is_retried_then_succeeds(
    clean_db: dict[str, AsyncEngine], broker: Broker
) -> None:
    handler = Recorder(fail_times=2)
    await start_consumer(clean_db["notifications"], broker, handler)
    await publish(broker, confirmed_envelope().model_dump_json().encode())

    async def done() -> bool:
        return len(handler.calls) == 3 and await processed_count(clean_db["notifications"]) == 1

    await wait_for(done, what="third attempt succeeded")


async def test_exhausted_retries_go_to_dlq(
    clean_db: dict[str, AsyncEngine], broker: Broker, amqp_url: str
) -> None:
    handler = Recorder(fail_times=99)
    await start_consumer(clean_db["notifications"], broker, handler)
    env = confirmed_envelope()
    await publish(broker, env.model_dump_json().encode())

    async def in_dlq() -> list[aio_pika.abc.AbstractIncomingMessage]:
        return await dlq_messages(amqp_url, "notifications")

    [dead] = await wait_for(in_dlq, what="message in DLQ")
    assert len(handler.calls) == 4  # first delivery + three retries
    assert json.loads(dead.body)["event_id"] == str(env.event_id)
    assert "boom 4" in str(dead.headers["x-last-error"])
    assert await processed_count(clean_db["notifications"]) == 0  # nothing half-done


async def test_unreadable_message_is_dead_lettered(
    clean_db: dict[str, AsyncEngine], broker: Broker, amqp_url: str
) -> None:
    handler = Recorder()
    await start_consumer(clean_db["notifications"], broker, handler)
    await publish(broker, b"{not json")

    async def in_dlq() -> list[aio_pika.abc.AbstractIncomingMessage]:
        return await dlq_messages(amqp_url, "notifications")

    await wait_for(in_dlq, what="poison message in DLQ")
    assert handler.calls == []


async def test_dlq_replay_moves_messages_back(
    clean_db: dict[str, AsyncEngine], broker: Broker, amqp_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from orderflow.cli import _dlq_replay

    handler = Recorder(fail_times=4)  # fails the first delivery and all three retries
    await start_consumer(clean_db["notifications"], broker, handler)
    await publish(broker, confirmed_envelope().model_dump_json().encode())

    async def failed_four_times() -> bool:
        return len(handler.calls) == 4

    await wait_for(failed_four_times, what="retries exhausted")
    import asyncio

    await asyncio.sleep(0.3)
    monkeypatch.setenv("ORDERFLOW_RABBITMQ_URL", amqp_url)
    assert await _dlq_replay("notifications", 10) == 1

    async def processed() -> bool:
        return await processed_count(clean_db["notifications"]) == 1

    await wait_for(processed, what="replayed message processed")
    assert len(handler.calls) == 5
