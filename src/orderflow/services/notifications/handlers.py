"""Notifications: "sends" e-mails (stored, never delivered) and publishes notification.sent."""

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from orderflow.contracts import (
    EventEnvelope,
    NotificationSent,
    OrderCancelled,
    OrderConfirmed,
    OrderPlaced,
)
from orderflow.services.notifications.models import Notification, Recipient, messaging
from orderflow.shared import context
from orderflow.shared.consumer import Handler
from orderflow.shared.outbox import add_event

SERVICE = "notifications"

REASONS = {
    "out_of_stock": "zabrakło towaru",
    "payment_failed": "płatność została odrzucona",
}


class SmtpUnavailableError(ConnectionError):
    """Demo switch: the mail server keeps failing, so the event ends up in the DLQ."""


class RecipientUnknownError(LookupError):
    pass


def mask(email: str | None) -> str:
    if not email or "@" not in email:
        return "(brak adresu)"
    local, domain = email.split("@", 1)
    return f"{local[:1]}***@{domain}"


def _money(minor: int, currency: str) -> str:
    return f"{minor / 100:,.2f}".replace(",", " ").replace(".", ",") + f" {currency}"


async def on_order_placed(session: AsyncSession, event: OrderPlaced, _: EventEnvelope) -> None:
    await session.execute(
        insert(Recipient)
        .values(
            order_id=event.order_id,
            email=event.customer_email,
            total_minor=event.total_minor,
            currency=event.currency,
        )
        .on_conflict_do_nothing()
    )


async def _send(
    session: AsyncSession, order_id: UUID, template: str, subject: str, body: str
) -> None:
    if context.sim("notify-fail"):
        raise SmtpUnavailableError("SMTP 421: service not available (demo)")
    recipient = await session.get(Recipient, order_id)
    if recipient is None:
        raise RecipientUnknownError(f"order.placed for {order_id} not handled yet")
    exists = await session.scalar(
        select(Notification.id).where(
            Notification.order_id == order_id, Notification.template == template
        )
    )
    if exists is not None:
        return
    to = mask(recipient.email)
    session.add(
        Notification(
            order_id=order_id,
            template=template,
            recipient=to,
            subject=subject,
            body=body.format(total=_money(recipient.total_minor, recipient.currency)),
        )
    )
    await add_event(
        session,
        messaging,
        NotificationSent(order_id=order_id, channel="email", template=template, recipient=to),
        producer=SERVICE,
    )


async def on_order_confirmed(
    session: AsyncSession, event: OrderConfirmed, _: EventEnvelope
) -> None:
    await _send(
        session,
        event.order_id,
        "order_confirmed",
        "Zamówienie potwierdzone",
        "Dziękujemy! Płatność {total} przyjęta, zamówienie jest w realizacji.",
    )


async def on_order_cancelled(
    session: AsyncSession, event: OrderCancelled, _: EventEnvelope
) -> None:
    reason = REASONS.get(event.reason, event.reason)
    await _send(
        session,
        event.order_id,
        "order_cancelled",
        "Zamówienie anulowane",
        f"Przykro nam, zamówienie na kwotę {{total}} zostało anulowane: {reason}. "
        "Nie pobraliśmy żadnej opłaty.",
    )


HANDLERS: dict[str, Handler] = {
    "order.placed": on_order_placed,
    "order.confirmed": on_order_confirmed,
    "order.cancelled": on_order_cancelled,
}
