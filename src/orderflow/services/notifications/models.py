from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, MetaData, String, Text, UniqueConstraint, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from orderflow.shared.db import NAMING, MessagingTables


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING)


messaging = MessagingTables.create(Base.metadata)


class Recipient(Base):
    """Who to write to about an order (projection of order.placed)."""

    __tablename__ = "recipients"

    order_id: Mapped[UUID] = mapped_column(primary_key=True)
    email: Mapped[str | None] = mapped_column(String(200))
    total_minor: Mapped[int]
    currency: Mapped[str] = mapped_column(String(3))


class Notification(Base):
    __tablename__ = "notifications"
    __table_args__ = (UniqueConstraint("order_id", "template"),)

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    order_id: Mapped[UUID] = mapped_column(index=True)
    template: Mapped[str] = mapped_column(String(50))
    recipient: Mapped[str] = mapped_column(String(200))
    subject: Mapped[str] = mapped_column(String(200))
    body: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
