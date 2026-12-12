r"""Event schemas of the order saga. Money is always an integer amount in minor units (grosze).

Saga (choreography, nobody orchestrates):

    order.placed -> inventory.stock_reserved -> payment.succeeded -> order.confirmed
                 \-> inventory.stock_reservation_failed -> order.cancelled
                                             payment.failed -> inventory.stock_released
                                                            -> order.cancelled
"""

from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from orderflow.contracts.registry import Event, register, upcaster


class LineItem(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    sku: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=200)
    quantity: int = Field(ge=1, le=100)
    unit_price_minor: int = Field(ge=0)


class ReservedItem(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    sku: str
    quantity: int = Field(ge=1)


# --- orders ---------------------------------------------------------------------------------


@register
class OrderPlacedV1(Event):
    """First version, kept so that old messages (and the DLQ) can still be read."""

    event_type = "order.placed"
    version = 1

    order_id: UUID
    customer_id: str
    items: list[LineItem] = Field(min_length=1)
    total_minor: int = Field(ge=0)
    currency: str = Field(pattern=r"^[A-Z]{3}$")


@register
class OrderPlaced(Event):
    """v2 adds ``customer_email`` (notifications need a recipient)."""

    event_type = "order.placed"
    version = 2

    order_id: UUID
    customer_id: str
    customer_email: str | None
    items: list[LineItem] = Field(min_length=1)
    total_minor: int = Field(ge=0)
    currency: str = Field(pattern=r"^[A-Z]{3}$")


@upcaster("order.placed", from_version=1)
def _order_placed_v1_to_v2(payload: dict[str, Any]) -> dict[str, Any]:
    return {**payload, "customer_email": None}


@register
class OrderConfirmed(Event):
    event_type = "order.confirmed"
    version = 1

    order_id: UUID


CancelReason = Literal["out_of_stock", "payment_failed"]


@register
class OrderCancelled(Event):
    event_type = "order.cancelled"
    version = 1

    order_id: UUID
    reason: CancelReason
    detail: str = ""


# --- inventory ------------------------------------------------------------------------------


@register
class StockReserved(Event):
    event_type = "inventory.stock_reserved"
    version = 1

    order_id: UUID
    items: list[ReservedItem]


@register
class StockReservationFailed(Event):
    event_type = "inventory.stock_reservation_failed"
    version = 1

    order_id: UUID
    missing_skus: list[str]
    reason: str


@register
class StockReleased(Event):
    """Compensation: the reservation of a failed order went back to stock."""

    event_type = "inventory.stock_released"
    version = 1

    order_id: UUID
    reason: str


# --- payments -------------------------------------------------------------------------------


@register
class PaymentSucceeded(Event):
    event_type = "payment.succeeded"
    version = 1

    order_id: UUID
    payment_id: UUID
    amount_minor: int
    currency: str
    provider: str


@register
class PaymentFailed(Event):
    event_type = "payment.failed"
    version = 1

    order_id: UUID
    reason: str
    provider: str


# --- notifications --------------------------------------------------------------------------


@register
class NotificationSent(Event):
    event_type = "notification.sent"
    version = 1

    order_id: UUID
    channel: Literal["email"]
    template: str
    recipient: str  # masked, e.g. d***@orderflow.test
