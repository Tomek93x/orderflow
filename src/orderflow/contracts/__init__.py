"""Event contracts shared by every service: versioned Pydantic schemas and the envelope.

Services depend on this package only, never on each other. A schema version is immutable once
released: a change means a new version plus an upcaster from the previous one.
"""

from orderflow.contracts.envelope import EventEnvelope
from orderflow.contracts.events import (
    LineItem,
    NotificationSent,
    OrderCancelled,
    OrderConfirmed,
    OrderPlaced,
    OrderPlacedV1,
    PaymentFailed,
    PaymentSucceeded,
    ReservedItem,
    StockReleased,
    StockReservationFailed,
    StockReserved,
)
from orderflow.contracts.registry import (
    Event,
    UnknownEventError,
    all_versions,
    latest,
    parse_event,
)
from orderflow.contracts.trace import TraceKind, TraceRecord

__all__ = [
    "Event",
    "EventEnvelope",
    "LineItem",
    "NotificationSent",
    "OrderCancelled",
    "OrderConfirmed",
    "OrderPlaced",
    "OrderPlacedV1",
    "PaymentFailed",
    "PaymentSucceeded",
    "ReservedItem",
    "StockReleased",
    "StockReservationFailed",
    "StockReserved",
    "TraceKind",
    "TraceRecord",
    "UnknownEventError",
    "all_versions",
    "latest",
    "parse_event",
]
