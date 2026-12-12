"""Live timeline: trace records from RabbitMQ -> web database -> SSE subscribers.

The web keeps its own read model (table ``timeline``) of the ``orderflow.trace`` exchange, so a
page opened after the fact still shows the whole history of an order, and an in-process hub
pushes new records to the open event streams.
"""

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from aio_pika.abc import AbstractIncomingMessage
from pydantic import ValidationError
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orderflow.contracts import TraceRecord
from orderflow.shared.broker import Broker
from orderflow.web.models import TimelineEntry

log = logging.getLogger(__name__)

SERVICES = ("orders", "inventory", "payments", "notifications")

EVENT_LABELS: dict[str, str] = {
    "order.placed": "Zamówienie złożone",
    "inventory.stock_reserved": "Towar zarezerwowany",
    "inventory.stock_reservation_failed": "Brak towaru",
    "inventory.stock_released": "Rezerwacja zwolniona (kompensacja)",
    "payment.succeeded": "Płatność przyjęta",
    "payment.failed": "Płatność odrzucona",
    "order.confirmed": "Zamówienie potwierdzone",
    "order.cancelled": "Zamówienie anulowane",
    "notification.sent": "E-mail wysłany",
}

# Who consumes which event (drives the animation). A test checks it against the services.
CONSUMERS: dict[str, tuple[str, ...]] = {
    "order.placed": ("inventory", "payments", "notifications"),
    "inventory.stock_reserved": ("orders", "payments"),
    "inventory.stock_reservation_failed": ("orders", "payments"),
    "inventory.stock_released": (),
    "payment.succeeded": ("orders",),
    "payment.failed": ("orders", "inventory"),
    "order.confirmed": ("inventory", "notifications"),
    "order.cancelled": ("inventory", "notifications"),
    "notification.sent": (),
}

KIND_LABELS: dict[str, str] = {
    "published": "opublikowano",
    "publish_failed": "broker niedostępny",
    "processed": "przetworzono",
    "duplicate_ignored": "duplikat pominięty",
    "retry_scheduled": "ponowienie",
    "dead_lettered": "dead-letter queue",
    "note": "uwaga",
}

PRIVATE_KEYS = frozenset({"customer_email", "customer_id"})
FINAL_EVENTS = frozenset({"order.confirmed", "order.cancelled"})


def sanitize(data: dict[str, Any]) -> dict[str, Any]:
    """Drop personal data (e-mail, customer id) from a trace before storing or showing it."""
    clean = {k: v for k, v in data.items() if k not in PRIVATE_KEYS}
    payload = clean.get("payload")
    if isinstance(payload, dict):
        clean["payload"] = {k: v for k, v in payload.items() if k not in PRIVATE_KEYS}
    return clean


def present(
    *,
    trace_id: str,
    at: datetime,
    service: str,
    kind: str,
    correlation_id: str | None,
    event_type: str | None,
    message: str,
    data: dict[str, Any],
) -> dict[str, Any]:
    """The JSON the browser gets for one timeline line."""
    label = EVENT_LABELS.get(event_type or "", event_type or "")
    return {
        "id": trace_id,
        "t": int(at.timestamp() * 1000),
        "at": at.isoformat(),
        "service": service,
        "kind": kind,
        "kind_label": KIND_LABELS.get(kind, kind),
        "event_type": event_type,
        "label": label,
        "message": message,
        "correlation_id": correlation_id,
        "consumers": list(CONSUMERS.get(event_type or "", ())) if kind == "published" else [],
        "final": kind == "published" and event_type in FINAL_EVENTS,
        "data": {k: v for k, v in data.items() if k != "payload"},
    }


def present_entry(entry: TimelineEntry) -> dict[str, Any]:
    return present(
        trace_id=str(entry.trace_id),
        at=entry.at,
        service=entry.service,
        kind=entry.kind,
        correlation_id=entry.correlation_id,
        event_type=entry.event_type,
        message=entry.message,
        data=entry.data,
    )


def present_record(record: TraceRecord) -> dict[str, Any]:
    return present(
        trace_id=str(record.trace_id),
        at=record.at,
        service=record.service,
        kind=record.kind,
        correlation_id=record.correlation_id,
        event_type=record.event_type,
        message=record.message,
        data=sanitize(record.data),
    )


class Hub:
    """In-process fan-out to the open SSE streams (one web replica)."""

    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=500)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        self._subscribers.discard(queue)

    def publish(self, item: dict[str, Any]) -> None:
        for queue in list(self._subscribers):
            if queue.full():  # a stalled client loses lines rather than blocking everyone
                continue
            queue.put_nowait(item)

    @property
    def subscribers(self) -> int:
        return len(self._subscribers)


class TimelineStore:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self.session_factory = session_factory

    async def add(self, record: TraceRecord) -> None:
        async with self.session_factory() as session, session.begin():
            await session.execute(
                insert(TimelineEntry)
                .values(
                    trace_id=record.trace_id,
                    at=record.at,
                    correlation_id=record.correlation_id,
                    service=record.service,
                    kind=record.kind,
                    event_type=record.event_type,
                    event_id=record.event_id,
                    message=record.message[:2000],
                    data=sanitize(record.data),
                )
                .on_conflict_do_nothing()
            )

    async def for_correlation(self, correlation_id: str) -> list[dict[str, Any]]:
        async with self.session_factory() as session:
            rows = await session.scalars(
                select(TimelineEntry)
                .where(TimelineEntry.correlation_id == correlation_id)
                .order_by(TimelineEntry.at)
                .limit(500)
            )
            return [present_entry(r) for r in rows]

    async def recent(self, limit: int = 60) -> list[dict[str, Any]]:
        async with self.session_factory() as session:
            rows = await session.scalars(
                select(TimelineEntry).order_by(TimelineEntry.at.desc()).limit(limit)
            )
            return [present_entry(r) for r in reversed(list(rows))]

    async def purge(self, older_than: timedelta) -> int:
        async with self.session_factory() as session, session.begin():
            result = await session.execute(
                delete(TimelineEntry).where(TimelineEntry.at < datetime.now(UTC) - older_than)
            )
        return int(getattr(result, "rowcount", 0) or 0)


class TraceIngest:
    """Consumes the trace exchange into the store and the hub."""

    def __init__(self, broker: Broker, store: TimelineStore, hub: Hub, queue_name: str) -> None:
        self.broker = broker
        self.store = store
        self.hub = hub
        self.queue_name = queue_name

    async def start(self) -> None:
        await self.broker.wait_connected()
        _, queue = await self.broker.declare_trace_queue(self.queue_name)
        await queue.consume(self.on_message)
        log.info("consuming trace records", extra={"queue": self.queue_name})

    async def on_message(self, message: AbstractIncomingMessage) -> None:
        try:
            record = TraceRecord.model_validate_json(message.body)
        except ValidationError:
            await message.reject(requeue=False)
            return
        try:
            await self.store.add(record)
        except Exception:
            log.exception("timeline insert failed")
            await message.nack(requeue=True)
            await asyncio.sleep(1)
            return
        self.hub.publish(present_record(record))
        await message.ack()
