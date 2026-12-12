"""Writing events to the outbox, inside the caller's transaction."""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from orderflow.contracts import Event, EventEnvelope
from orderflow.shared import context
from orderflow.shared.db import MessagingTables

NOTIFY_CHANNEL = "orderflow_outbox"


async def add_event(
    session: AsyncSession, tables: MessagingTables, event: Event, *, producer: str
) -> EventEnvelope:
    """Store ``event`` in the outbox of the current transaction.

    The event exists if and only if the business change commits: there is no moment where
    the order is saved but the event lost (or the event sent but the order rolled back).
    Correlation id, causation id and demo switches come from the current context.
    """
    envelope = EventEnvelope(
        event_type=event.event_type,
        version=event.version,
        producer=producer,
        correlation_id=context.correlation_id() or context.new_correlation_id(),
        causation_id=context.causation_id(),
        payload=event.model_dump(mode="json"),
    )
    await session.execute(
        tables.outbox.insert().values(
            event_id=envelope.event_id,
            event_type=envelope.event_type,
            routing_key=envelope.event_type,
            correlation_id=envelope.correlation_id,
            envelope=envelope.model_dump(mode="json"),
            headers=dict(context.simulation()),
        )
    )
    # Wakes the relay (LISTEN orderflow_outbox). Postgres delivers it only if, and when, the
    # transaction commits, so the relay never looks for a row that is not visible yet.
    await session.execute(text("SELECT pg_notify(:channel, '')"), {"channel": NOTIFY_CHANNEL})
    return envelope
