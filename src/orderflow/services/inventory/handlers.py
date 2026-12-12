"""Inventory side of the saga: reserve on order.placed, release on failure, commit on success."""

import logging

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from orderflow.contracts import (
    EventEnvelope,
    OrderCancelled,
    OrderConfirmed,
    OrderPlaced,
    PaymentFailed,
    ReservedItem,
    StockReleased,
    StockReservationFailed,
    StockReserved,
)
from orderflow.services.inventory.models import Product, Reservation, ReservationStatus, messaging
from orderflow.shared import context
from orderflow.shared.consumer import Handler
from orderflow.shared.outbox import add_event

SERVICE = "inventory"
log = logging.getLogger(__name__)


async def on_order_placed(session: AsyncSession, event: OrderPlaced, _: EventEnvelope) -> None:
    if await session.get(Reservation, event.order_id) is not None:
        return  # already decided for this order (a different event id carrying the same order)
    wanted: dict[str, int] = {}
    for item in event.items:
        wanted[item.sku] = wanted.get(item.sku, 0) + item.quantity

    # Lock the rows in a fixed order (sku) so concurrent orders cannot deadlock.
    products = {
        p.sku: p
        for p in (
            await session.scalars(
                select(Product)
                .where(Product.sku.in_(wanted))
                .order_by(Product.sku)
                .with_for_update()
            )
        )
    }
    if context.sim("out-of-stock"):
        missing = sorted(wanted)
        reason = "brak towaru (symulacja)"
    else:
        missing = sorted(s for s, q in wanted.items() if s not in products or products[s].stock < q)
        reason = "niewystarczający stan magazynowy"
    if missing:
        await add_event(
            session,
            messaging,
            StockReservationFailed(order_id=event.order_id, missing_skus=missing, reason=reason),
            producer=SERVICE,
        )
        return

    for sku, qty in wanted.items():
        products[sku].stock -= qty
    items = [ReservedItem(sku=s, quantity=q) for s, q in sorted(wanted.items())]
    session.add(
        Reservation(
            order_id=event.order_id,
            status=ReservationStatus.RESERVED,
            items=[i.model_dump() for i in items],
        )
    )
    await add_event(
        session, messaging, StockReserved(order_id=event.order_id, items=items), producer=SERVICE
    )


async def _release(session: AsyncSession, order_id: object, reason: str) -> bool:
    reservation = await session.get(Reservation, order_id, with_for_update=True)
    if reservation is None or reservation.status != ReservationStatus.RESERVED:
        return False
    skus = sorted(i["sku"] for i in reservation.items)
    products = {
        p.sku: p
        for p in await session.scalars(
            select(Product).where(Product.sku.in_(skus)).order_by(Product.sku).with_for_update()
        )
    }
    for item in reservation.items:
        products[item["sku"]].stock += int(item["quantity"])
    reservation.status = ReservationStatus.RELEASED
    await add_event(
        session,
        messaging,
        StockReleased(order_id=reservation.order_id, reason=reason),
        producer=SERVICE,
    )
    return True


async def on_payment_failed(session: AsyncSession, event: PaymentFailed, _: EventEnvelope) -> None:
    """Compensation: the payment failed, so the reserved items go back to stock."""
    await _release(session, event.order_id, f"płatność odrzucona: {event.reason}")


async def on_order_cancelled(
    session: AsyncSession, event: OrderCancelled, _: EventEnvelope
) -> None:
    # Safety net: normally payment.failed released it already, then this is a no-op.
    await _release(session, event.order_id, f"zamówienie anulowane: {event.reason}")


async def on_order_confirmed(
    session: AsyncSession, event: OrderConfirmed, _: EventEnvelope
) -> None:
    reservation = await session.get(Reservation, event.order_id, with_for_update=True)
    if reservation is not None and reservation.status == ReservationStatus.RESERVED:
        reservation.status = ReservationStatus.COMMITTED


HANDLERS: dict[str, Handler] = {
    "order.placed": on_order_placed,
    "payment.failed": on_payment_failed,
    "order.cancelled": on_order_cancelled,
    "order.confirmed": on_order_confirmed,
}
