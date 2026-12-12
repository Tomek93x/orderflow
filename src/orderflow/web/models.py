from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import DateTime, Index, MetaData, String, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from orderflow.shared.db import NAMING


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING)


class TimelineEntry(Base):
    """One trace record of the demo timeline (read model of the orderflow.trace exchange)."""

    __tablename__ = "timeline"
    __table_args__ = (Index("ix_timeline_correlation_at", "correlation_id", "at"),)

    trace_id: Mapped[UUID] = mapped_column(primary_key=True)
    at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    correlation_id: Mapped[str | None] = mapped_column(String(64))
    service: Mapped[str] = mapped_column(String(30))
    kind: Mapped[str] = mapped_column(String(30))
    event_type: Mapped[str | None] = mapped_column(String(100))
    event_id: Mapped[UUID | None]
    message: Mapped[str] = mapped_column(Text, default="")
    data: Mapped[dict[str, Any]] = mapped_column(JSONB, default=dict)
