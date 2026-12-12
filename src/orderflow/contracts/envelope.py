"""The envelope every event travels in: identity, type and version, tracing, payload."""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


class EventEnvelope(BaseModel):
    """Transport wrapper. ``payload`` is validated against ``(event_type, version)`` on read.

    ``event_id`` is the idempotency key for consumers; ``correlation_id`` follows one business
    flow (an order) through every service; ``causation_id`` is the event that caused this one.
    """

    model_config = ConfigDict(frozen=True)

    event_id: UUID = Field(default_factory=uuid4)
    event_type: str
    version: int = Field(ge=1)
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    producer: str
    correlation_id: str
    causation_id: UUID | None = None
    payload: dict[str, Any]
