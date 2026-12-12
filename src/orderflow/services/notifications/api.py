from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query
from pydantic import BaseModel
from sqlalchemy import select

from orderflow.services.notifications.models import Notification
from orderflow.shared.runtime import SessionDep

router = APIRouter(tags=["notifications"])


class NotificationOut(BaseModel):
    order_id: UUID
    template: str
    recipient: str
    subject: str
    body: str
    created_at: datetime


@router.get("/notifications")
async def list_notifications(
    session: SessionDep, order_id: Annotated[UUID, Query()]
) -> list[NotificationOut]:
    rows = await session.scalars(
        select(Notification)
        .where(Notification.order_id == order_id)
        .order_by(Notification.created_at)
    )
    return [NotificationOut.model_validate(n, from_attributes=True) for n in rows]
