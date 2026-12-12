"""Orders side of the saga: follow the reservation and the payment, confirm or cancel."""

import logging
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from orderflow.contracts import (
    EventEnvelope,
    OrderCancelled,
    OrderConfirmed,
    PaymentFailed,
    PaymentSucceeded,
    StockReservationFailed,
    StockReserved,
)
from orderflow.contracts.events import CancelReason
from orderflow.services.orders.models import Order, OrderStatus, messaging
from orderflow.shared.consumer import Handler
from orderflow.shared.outbox import add_event

SERVICE = "orders"
log = logging.getLogger(__name__)


class OrderNotFoundError(LookupError):
    pass


async def _load(session: AsyncSession, order_id: UUID) -> Order:
    order = await session.get(Order, order_id, with_for_update=True)
    if order is None:
        # The event can only exist after the order committed: retry instead of dropping it.
        raise OrderNotFoundError(f"order {order_id} not found")
    return order


async def _cancel(session: AsyncSession, order: Order, reason: CancelReason, detail: str) -> None:
    if order.status in OrderStatus.TERMINAL:
        log.info("order already final, cancel ignored", extra={"status": order.status})
        return
    order.status = OrderStatus.CANCELLED
    order.cancel_reason = reason
    order.cancel_detail = detail[:300]
    await add_event(
        session,
        messaging,
        OrderCancelled(order_id=order.id, reason=reason, detail=detail),
        producer=SERVICE,
    )


async def on_stock_reserved(session: AsyncSession, event: StockReserved, _: EventEnvelope) -> None:
    order = await _load(session, event.order_id)
    if order.status == OrderStatus.PENDING:
        order.status = OrderStatus.AWAITING_PAYMENT


async def on_reservation_failed(
    session: AsyncSession, event: StockReservationFailed, _: EventEnvelope
) -> None:
    order = await _load(session, event.order_id)
    await _cancel(
        session, order, "out_of_stock", f"{event.reason}: {', '.join(event.missing_skus)}"
    )


async def on_payment_succeeded(
    session: AsyncSession, event: PaymentSucceeded, _: EventEnvelope
) -> None:
    order = await _load(session, event.order_id)
    if order.status in OrderStatus.TERMINAL:
        return
    order.status = OrderStatus.CONFIRMED
    await add_event(session, messaging, OrderConfirmed(order_id=order.id), producer=SERVICE)


async def on_payment_failed(session: AsyncSession, event: PaymentFailed, _: EventEnvelope) -> None:
    order = await _load(session, event.order_id)
    await _cancel(session, order, "payment_failed", event.reason)


HANDLERS: dict[str, Handler] = {
    "inventory.stock_reserved": on_stock_reserved,
    "inventory.stock_reservation_failed": on_reservation_failed,
    "payment.succeeded": on_payment_succeeded,
    "payment.failed": on_payment_failed,
}
