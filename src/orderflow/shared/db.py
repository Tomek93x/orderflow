"""Database helpers and the two messaging tables every service has in its own database."""

from dataclasses import dataclass

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Identity,
    Index,
    Integer,
    MetaData,
    PrimaryKeyConstraint,
    String,
    Table,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

NAMING = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


@dataclass(frozen=True)
class MessagingTables:
    """``outbox`` (events waiting for the relay) and ``processed_events`` (idempotency)."""

    outbox: Table
    processed_events: Table

    @classmethod
    def create(cls, metadata: MetaData) -> "MessagingTables":
        outbox = Table(
            "outbox",
            metadata,
            Column("event_id", UUID(as_uuid=True), primary_key=True),
            # Publication order. created_at is not enough: now() is the same for every event
            # written in one transaction.
            Column("seq", BigInteger, Identity(), nullable=False, unique=True),
            Column("event_type", String(100), nullable=False),
            Column("routing_key", String(100), nullable=False),
            Column("correlation_id", String(64), nullable=False),
            Column("envelope", JSONB, nullable=False),
            Column("headers", JSONB, nullable=False, server_default=text("'{}'::jsonb")),
            Column(
                "created_at", DateTime(timezone=True), nullable=False, server_default=func.now()
            ),
            Column("published_at", DateTime(timezone=True)),
            Column("attempts", Integer, nullable=False, server_default="0"),
            Column("last_error", Text),
            # The relay scans only unpublished rows, oldest first.
            Index(
                "ix_outbox_pending",
                "seq",
                postgresql_where=text("published_at IS NULL"),
            ),
        )
        processed = Table(
            "processed_events",
            metadata,
            Column("event_id", UUID(as_uuid=True), nullable=False),
            Column("consumer", String(100), nullable=False),
            Column("event_type", String(100), nullable=False),
            Column(
                "processed_at", DateTime(timezone=True), nullable=False, server_default=func.now()
            ),
            PrimaryKeyConstraint("event_id", "consumer", name="pk_processed_events"),
        )
        return cls(outbox=outbox, processed_events=processed)


def make_engine(url: str, *, pool_size: int = 5) -> AsyncEngine:
    return create_async_engine(url, pool_size=pool_size, max_overflow=5, pool_pre_ping=True)


def make_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)
