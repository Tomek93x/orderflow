"""Trace records: what happened to an event inside a service (for the live demo panel).

Unlike domain events they are best-effort telemetry, published straight to the
``orderflow.trace`` exchange (not through the outbox): losing one costs a line in the demo
timeline, never business state.
"""

from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field

TraceKind = Literal[
    "published",  # the relay handed an outbox event to RabbitMQ (confirmed)
    "publish_failed",  # broker unavailable: the event stays in the outbox, relay retries
    "processed",  # a consumer handled an event (and committed its effects)
    "duplicate_ignored",  # the event id was already in processed_events
    "retry_scheduled",  # the handler failed; the message waits in a delay queue
    "dead_lettered",  # retries exhausted (or the message is unreadable): moved to the DLQ
    "note",  # anything else worth showing (slow handler, provider response)
]


class TraceRecord(BaseModel):
    trace_id: UUID = Field(default_factory=uuid4)
    at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    service: str
    kind: TraceKind
    correlation_id: str | None = None
    event_id: UUID | None = None
    event_type: str | None = None
    message: str = ""
    data: dict[str, Any] = Field(default_factory=dict)
