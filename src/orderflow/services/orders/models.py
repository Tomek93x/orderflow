from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, ForeignKey, Integer, MetaData, String, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from orderflow.shared.db import NAMING, MessagingTables


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING)


messaging = MessagingTables.create(Base.metadata)


class OrderStatus:
    PENDING = "pending"  # placed, waiting for the stock reservation
    AWAITING_PAYMENT = "awaiting_payment"  # stock reserved, payment in progress
    CONFIRMED = "confirmed"
    CANCELLED = "cancelled"

    TERMINAL = frozenset({CONFIRMED, CANCELLED})


class Order(Base):
    __tablename__ = "orders"

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    customer_id: Mapped[str] = mapped_column(String(64), index=True)
    customer_email: Mapped[str | None] = mapped_column(String(200))
    status: Mapped[str] = mapped_column(String(20))
    total_minor: Mapped[int] = mapped_column(Integer)
    currency: Mapped[str] = mapped_column(String(3))
    cancel_reason: Mapped[str | None] = mapped_column(String(50))
    cancel_detail: Mapped[str | None] = mapped_column(String(300))
    # Client-supplied key: a double-clicked "Buy" button creates one order, not two.
    idempotency_key: Mapped[str | None] = mapped_column(String(64), unique=True)
    simulation: Mapped[str] = mapped_column(String(300), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    items: Mapped[list["OrderItem"]] = relationship(
        back_populates="order", lazy="selectin", cascade="all, delete-orphan"
    )


class OrderItem(Base):
    __tablename__ = "order_items"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    order_id: Mapped[UUID] = mapped_column(ForeignKey("orders.id", ondelete="CASCADE"), index=True)
    sku: Mapped[str] = mapped_column(String(64))
    name: Mapped[str] = mapped_column(String(200))
    quantity: Mapped[int] = mapped_column(Integer)
    unit_price_minor: Mapped[int] = mapped_column(Integer)

    order: Mapped[Order] = relationship(back_populates="items")
