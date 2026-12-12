"""Idempotent event consumer with retry (delay queues, backoff) and a dead-letter queue.

For every message:

1. Parse the envelope; an unreadable message is rejected and RabbitMQ dead-letters it.
2. In ONE database transaction: insert ``(event_id, consumer)`` into ``processed_events``
   (``ON CONFLICT DO NOTHING``) and run the handler. If the row already existed, the event was
   handled before (redelivery, duplicate publish): nothing happens. Handler effects, the
   processed marker and any new outbox events commit together or not at all.
3. Ack after the commit. A crash in between means redelivery, which step 2 makes harmless.
4. On a handler error the transaction rolls back and the message is republished into retry
   queue ``n`` (TTL = backoff), which dead-letters it back into the main queue. After the last
   retry it goes to the DLQ with the error in its headers.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from aio_pika.abc import AbstractIncomingMessage
from pydantic import ValidationError
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orderflow.contracts import Event, EventEnvelope, UnknownEventError, parse_event
from orderflow.shared import context, metrics
from orderflow.shared.broker import Broker, dlq_name, retry_queue_name
from orderflow.shared.db import MessagingTables
from orderflow.shared.trace import Tracer

log = logging.getLogger(__name__)

Handler = Callable[[AsyncSession, Any, EventEnvelope], Awaitable[None]]
ATTEMPT_HEADER = "x-attempt"


class Consumer:
    def __init__(
        self,
        service: str,
        session_factory: async_sessionmaker[AsyncSession],
        tables: MessagingTables,
        handlers: Mapping[str, Handler],
        broker: Broker,
        tracer: Tracer,
        *,
        retry_delays_ms: list[int],
        slow_delay: float = 4.0,
    ) -> None:
        self.service = service
        self.session_factory = session_factory
        self.tables = tables
        self.handlers = dict(handlers)
        self.broker = broker
        self.tracer = tracer
        self.retry_delays_ms = retry_delays_ms
        self.slow_delay = slow_delay

    @property
    def routing_keys(self) -> list[str]:
        return sorted(self.handlers)

    async def start(self) -> None:
        await self.broker.wait_connected()
        _, queue = await self.broker.declare_service_queue(
            self.service, self.routing_keys, self.retry_delays_ms
        )
        await queue.consume(self.on_message)
        log.info("consuming", extra={"queue": queue.name, "routing_keys": self.routing_keys})

    async def on_message(self, message: AbstractIncomingMessage) -> None:
        try:
            envelope = EventEnvelope.model_validate_json(message.body)
            if envelope.event_type not in self.handlers:
                raise UnknownEventError(f"{self.service} has no handler for {envelope.event_type}")
        except (ValidationError, ValueError) as exc:
            log.error("unreadable message, dead-lettering", extra={"error": str(exc)[:300]})
            metrics.EVENTS_CONSUMED.labels(self.service, "unknown", "dead_letter").inc()
            await self.tracer.emit(
                "dead_lettered",
                f"unreadable message: {str(exc)[:200]}",
                correlation_id=message.correlation_id,
            )
            await message.reject(requeue=False)
            return

        headers: dict[str, Any] = dict(message.headers or {})
        attempt = int(str(headers.get(ATTEMPT_HEADER, 0)))
        with context.bound(
            correlation=envelope.correlation_id,
            causation=envelope.event_id,
            sim_headers=context.only_sim_headers(headers),
            attempt=attempt,
            event_id=envelope.event_id,
        ):
            await self._handle(message, envelope, headers, attempt)

    async def _handle(
        self,
        message: AbstractIncomingMessage,
        envelope: EventEnvelope,
        headers: dict[str, Any],
        attempt: int,
    ) -> None:
        etype = envelope.event_type
        started = time.perf_counter()
        if context.sim("slow") == self.service:
            await self.tracer.emit(
                "note", f"slow service (demo): +{self.slow_delay:.0f}s", event_type=etype
            )
            await asyncio.sleep(self.slow_delay)
        try:
            outcome = await self.process(envelope)
        except Exception as exc:
            await self._retry_or_dead_letter(message, envelope, headers, attempt, exc)
            return
        metrics.HANDLE_SECONDS.labels(self.service, etype).observe(time.perf_counter() - started)
        metrics.EVENTS_CONSUMED.labels(self.service, etype, outcome).inc()
        if outcome == "duplicate":
            log.info("duplicate event ignored", extra={"event_type": etype})
            await self.tracer.emit(
                "duplicate_ignored",
                "event id already in processed_events",
                event_type=etype,
            )
        else:
            log.info("event processed", extra={"event_type": etype, "attempt": attempt})
            await self.tracer.emit(
                "processed",
                event_type=etype,
                attempt=attempt,
                ms=int((time.perf_counter() - started) * 1000),
            )
        await message.ack()

    async def process(self, envelope: EventEnvelope) -> str:
        """Run the handler exactly once per (event_id, consumer). Returns the outcome."""
        processed = self.tables.processed_events
        async with self.session_factory() as session, session.begin():
            inserted = await session.scalar(
                insert(processed)
                .values(
                    event_id=envelope.event_id,
                    consumer=self.service,
                    event_type=envelope.event_type,
                )
                .on_conflict_do_nothing()
                .returning(processed.c.event_id)
            )
            if inserted is None:
                return "duplicate"
            event: Event = parse_event(envelope)
            await self.handlers[envelope.event_type](session, event, envelope)
        return "processed"

    async def _retry_or_dead_letter(
        self,
        message: AbstractIncomingMessage,
        envelope: EventEnvelope,
        headers: dict[str, Any],
        attempt: int,
        exc: Exception,
    ) -> None:
        etype = envelope.event_type
        error = f"{type(exc).__name__}: {exc}"[:500]
        next_attempt = attempt + 1
        try:
            if next_attempt <= len(self.retry_delays_ms):
                delay = self.retry_delays_ms[attempt]
                await self.broker.publish_to_queue(
                    retry_queue_name(self.service, next_attempt),
                    message.body,
                    headers={**headers, ATTEMPT_HEADER: next_attempt, "x-last-error": error},
                    message_id=message.message_id,
                    correlation_id=message.correlation_id,
                )
                log.warning(
                    "handler failed, retry scheduled",
                    extra={
                        "event_type": etype,
                        "attempt": next_attempt,
                        "delay_ms": delay,
                        "error": error,
                    },
                )
                metrics.EVENTS_CONSUMED.labels(self.service, etype, "retry").inc()
                await self.tracer.emit(
                    "retry_scheduled",
                    error,
                    event_type=etype,
                    attempt=next_attempt,
                    max_attempts=len(self.retry_delays_ms),
                    delay_ms=delay,
                )
            else:
                await self.broker.publish_to_queue(
                    dlq_name(self.service),
                    message.body,
                    headers={**headers, "x-last-error": error, "x-failed-by": self.service},
                    message_id=message.message_id,
                    correlation_id=message.correlation_id,
                )
                log.error(
                    "retries exhausted, dead-lettered", extra={"event_type": etype, "error": error}
                )
                metrics.EVENTS_CONSUMED.labels(self.service, etype, "dead_letter").inc()
                await self.tracer.emit("dead_lettered", error, event_type=etype, attempts=attempt)
        except Exception:
            # Could not move the message: give it back to the queue rather than lose it.
            log.exception("could not schedule retry, requeueing")
            await message.nack(requeue=True)
            return
        await message.ack()
