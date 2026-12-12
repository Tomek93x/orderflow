from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from orderflow.services.payments.models import Payment
from orderflow.shared.runtime import SessionDep

router = APIRouter(tags=["payments"])


class PaymentOut(BaseModel):
    order_id: UUID
    payment_id: UUID
    amount_minor: int
    currency: str
    status: str
    provider: str | None
    provider_ref: str | None
    failure_reason: str | None
    updated_at: datetime


@router.get("/payments/{order_id}")
async def get_payment(order_id: UUID, session: SessionDep) -> PaymentOut:
    payment = await session.get(Payment, order_id)
    if payment is None:
        raise HTTPException(404, "payment not found")
    return PaymentOut.model_validate(payment, from_attributes=True)
