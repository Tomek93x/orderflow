"""RabbitMQ connection, topology and publishing (aio-pika, publisher confirms).

Topology:

* ``orderflow.events`` (topic): domain events, routing key = event type (``order.placed``).
* ``orderflow.trace`` (topic): best-effort trace records for the demo panel.
* per consuming service ``<service>.events``: durable queue bound to the event types it handles;
  rejected messages dead-letter to ``<service>.events.dlq``.
* ``<service>.events.retry.<n>``: delay queues (message TTL) that dead-letter back into the
  main queue; the consumer republishes a failed message into retry ``n`` (backoff), and into the
  DLQ when retries are exhausted.
"""

import asyncio
import logging
from collections.abc import Mapping, Sequence
from typing import Any

import aio_pika
from aio_pika.abc import (
    AbstractChannel,
    AbstractExchange,
    AbstractQueue,
    AbstractRobustConnection,
)

log = logging.getLogger(__name__)

EVENTS_EXCHANGE = "orderflow.events"
TRACE_EXCHANGE = "orderflow.trace"


class BrokerUnavailableError(ConnectionError):
    """No connection to RabbitMQ right now (the outbox keeps the events meanwhile)."""


def queue_name(service: str) -> str:
    return f"{service}.events"


def retry_queue_name(service: str, attempt: int) -> str:
    return f"{queue_name(service)}.retry.{attempt}"


def dlq_name(service: str) -> str:
    return f"{queue_name(service)}.dlq"


class Broker:
    def __init__(self, url: str, *, publish_timeout: float = 5.0, prefetch: int = 16) -> None:
        self._url = url
        self._publish_timeout = publish_timeout
        self._prefetch = prefetch
        self._connection: AbstractRobustConnection | None = None
        self._pub_channel: AbstractChannel | None = None
        self._events: AbstractExchange | None = None
        self._trace: AbstractExchange | None = None
        self._connected = asyncio.Event()

    @property
    def connected(self) -> bool:
        return (
            self._connection is not None
            and not self._connection.is_closed
            and self._pub_channel is not None
            and not self._pub_channel.is_closed
        )

    async def connect(self, *, retry_forever: bool = True, retry_delay: float = 2.0) -> None:
        """Connect (robust: aio-pika reconnects by itself later) and declare exchanges.

        A service starts even when RabbitMQ is down: HTTP keeps working and events wait in the
        outbox until this returns. With ``retry_forever=False`` it gives up after 3 attempts.
        """
        attempt = 0
        while True:
            attempt += 1
            try:
                self._connection = await aio_pika.connect_robust(self._url, timeout=10)
                break
            except (OSError, aio_pika.exceptions.AMQPError) as exc:
                if not retry_forever and attempt >= 3:
                    raise BrokerUnavailableError(str(exc)) from exc
                log.warning("rabbitmq not reachable, retrying", extra={"error": str(exc)})
                await asyncio.sleep(retry_delay if retry_forever else 0.5)
        self._pub_channel = await self._connection.channel(publisher_confirms=True)
        self._events = await self._pub_channel.declare_exchange(
            EVENTS_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
        )
        self._trace = await self._pub_channel.declare_exchange(
            TRACE_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
        )
        self._connected.set()
        log.info("connected to rabbitmq")

    async def wait_connected(self) -> None:
        await self._connected.wait()

    async def close(self) -> None:
        # Bounded: closing a connection cancelled half-way through its handshake can hang, and
        # a stuck close would stall the pod's graceful shutdown.
        if self._connection is not None:
            try:
                await asyncio.wait_for(self._connection.close(), timeout=5)
            except (TimeoutError, aio_pika.exceptions.AMQPError, OSError, RuntimeError) as exc:
                log.warning("rabbitmq connection not closed cleanly", extra={"error": repr(exc)})
        self._connection = None
        self._pub_channel = None
        self._connected.clear()

    def _channel(self) -> AbstractChannel:
        if self._pub_channel is None or not self.connected:
            raise BrokerUnavailableError("not connected to rabbitmq")
        return self._pub_channel

    async def _publish(
        self,
        exchange: AbstractExchange,
        routing_key: str,
        body: bytes,
        *,
        headers: Mapping[str, Any] | None,
        message_id: str | None,
        correlation_id: str | None,
        persistent: bool = True,
        confirm_timeout: float | None = None,
    ) -> None:
        self._channel()
        message = aio_pika.Message(
            body,
            content_type="application/json",
            headers=dict(headers or {}),
            message_id=message_id,
            correlation_id=correlation_id,
            delivery_mode=(
                aio_pika.DeliveryMode.PERSISTENT
                if persistent
                else aio_pika.DeliveryMode.NOT_PERSISTENT
            ),
        )
        try:
            # With publisher confirms this returns once RabbitMQ has taken responsibility.
            await exchange.publish(
                message, routing_key=routing_key, timeout=confirm_timeout or self._publish_timeout
            )
        except (TimeoutError, aio_pika.exceptions.AMQPError, RuntimeError, OSError) as exc:
            raise BrokerUnavailableError(f"publish failed: {exc!r}") from exc

    async def publish_event(
        self,
        routing_key: str,
        body: bytes,
        *,
        message_id: str,
        correlation_id: str,
        headers: Mapping[str, Any] | None = None,
    ) -> None:
        if self._events is None:
            raise BrokerUnavailableError("not connected to rabbitmq")
        await self._publish(
            self._events,
            routing_key,
            body,
            headers=headers,
            message_id=message_id,
            correlation_id=correlation_id,
        )

    async def publish_to_queue(
        self,
        queue: str,
        body: bytes,
        *,
        headers: Mapping[str, Any],
        message_id: str | None,
        correlation_id: str | None,
    ) -> None:
        """Publish through the default exchange straight into one queue (retry, DLQ)."""
        channel = self._channel()
        await self._publish(
            channel.default_exchange,
            queue,
            body,
            headers=headers,
            message_id=message_id,
            correlation_id=correlation_id,
        )

    async def publish_trace(self, routing_key: str, body: bytes) -> None:
        if self._trace is None:
            raise BrokerUnavailableError("not connected to rabbitmq")
        await self._publish(
            self._trace,
            routing_key,
            body,
            headers=None,
            message_id=None,
            correlation_id=None,
            persistent=False,
            confirm_timeout=1.0,
        )

    async def declare_service_queue(
        self, service: str, routing_keys: Sequence[str], retry_delays_ms: Sequence[int]
    ) -> tuple[AbstractChannel, AbstractQueue]:
        """Declare the main queue, its retry queues and DLQ; return a consuming channel."""
        if self._connection is None:
            raise BrokerUnavailableError("not connected to rabbitmq")
        channel = await self._connection.channel()
        await channel.set_qos(prefetch_count=self._prefetch)
        events = await channel.declare_exchange(
            EVENTS_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
        )
        main, dlq = queue_name(service), dlq_name(service)
        await channel.declare_queue(dlq, durable=True)
        queue = await channel.declare_queue(
            main,
            durable=True,
            arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": dlq},
        )
        for key in routing_keys:
            await queue.bind(events, routing_key=key)
        for attempt, delay in enumerate(retry_delays_ms, start=1):
            await channel.declare_queue(
                retry_queue_name(service, attempt),
                durable=True,
                arguments={
                    "x-message-ttl": delay,
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": main,
                },
            )
        return channel, queue

    async def declare_trace_queue(self, name: str) -> tuple[AbstractChannel, AbstractQueue]:
        """A queue receiving every trace record (used by the web panel)."""
        if self._connection is None:
            raise BrokerUnavailableError("not connected to rabbitmq")
        channel = await self._connection.channel()
        await channel.set_qos(prefetch_count=100)
        trace = await channel.declare_exchange(
            TRACE_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
        )
        queue = await channel.declare_queue(
            name, durable=True, arguments={"x-message-ttl": 600_000, "x-max-length": 10_000}
        )
        await queue.bind(trace, routing_key="#")
        return channel, queue
