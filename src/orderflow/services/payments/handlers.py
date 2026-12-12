"""Payments side of the saga.

``order.placed`` records the amount (a local projection: payments never asks the orders service);
``inventory.stock_reserved`` triggers the charge. If the reservation arrives first (possible
after a retry), the handler raises and the message comes back after the backoff.
"""

import logging
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from orderflow.contracts import (
    EventEnvelope,
    OrderPlaced,
    PaymentFailed,
    PaymentSucceeded,
    StockReservationFailed,
    StockReserved,
)
from orderflow.services.payments.models import Payment, PaymentStatus, messaging
from orderflow.services.payments.providers import (
    ChargeDeclined,
    ChargeRequest,
    PaymentProvider,
)
from orderflow.shared import context
from orderflow.shared.consumer import Handler
from orderflow.shared.outbox import add_event
from orderflow.shared.trace import Tracer

SERVICE = "payments"
log = logging.getLogger(__name__)


class PaymentNotReadyError(LookupError):
    """stock_reserved came before order.placed was handled here: retry later."""


def build_handlers(provider: PaymentProvider, tracer: Tracer | None = None) -> dict[str, Handler]:
    async def on_order_placed(session: AsyncSession, event: OrderPlaced, _: EventEnvelope) -> None:
        await session.execute(
            insert(Payment)
            .values(
                order_id=event.order_id,
                amount_minor=event.total_minor,
                currency=event.currency,
                status=PaymentStatus.PENDING,
            )
            .on_conflict_do_nothing()
        )

    async def on_stock_reserved(
        session: AsyncSession, event: StockReserved, _: EventEnvelope
    ) -> None:
        payment = await session.get(Payment, event.order_id, with_for_update=True)
        if payment is None:
            raise PaymentNotReadyError(f"no payment record for order {event.order_id} yet")
        if payment.status != PaymentStatus.PENDING:
            return
        request = ChargeRequest(
            order_id=payment.order_id,
            amount_minor=payment.amount_minor,
            currency=payment.currency,
            idempotency_key=f"order-{payment.order_id}",
            simulate_decline=context.sim("payment") == "decline",
        )
        payment.provider = provider.name
        try:
            # ProviderUnavailable propagates: rollback, retry with backoff, DLQ at the end.
            result = await provider.charge(request)
        except ChargeDeclined as declined:
            payment.status = PaymentStatus.FAILED
            payment.failure_reason = declined.reason[:300]
            await add_event(
                session,
                messaging,
                PaymentFailed(
                    order_id=payment.order_id, reason=declined.reason, provider=provider.name
                ),
                producer=SERVICE,
            )
            return
        payment.status = PaymentStatus.SUCCEEDED
        payment.provider_ref = result.provider_ref
        await add_event(
            session,
            messaging,
            PaymentSucceeded(
                order_id=payment.order_id,
                payment_id=payment.payment_id,
                amount_minor=payment.amount_minor,
                currency=payment.currency,
                provider=provider.name,
            ),
            producer=SERVICE,
        )

    async def on_reservation_failed(
        session: AsyncSession, event: StockReservationFailed, _: EventEnvelope
    ) -> None:
        payment = await session.get(Payment, event.order_id, with_for_update=True)
        if payment is not None and payment.status == PaymentStatus.PENDING:
            payment.status = PaymentStatus.CANCELLED

    return {
        "order.placed": on_order_placed,
        "inventory.stock_reserved": on_stock_reserved,
        "inventory.stock_reservation_failed": on_reservation_failed,
    }


async def payment_for(session: AsyncSession, order_id: UUID) -> Payment | None:
    return await session.get(Payment, order_id)
