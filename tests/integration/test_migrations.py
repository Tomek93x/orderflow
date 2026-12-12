"""Every service's migrations produce exactly its models (no forgotten migration)."""

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import MetaData
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine

from orderflow.services.inventory.models import Base as InventoryBase
from orderflow.services.notifications.models import Base as NotificationsBase
from orderflow.services.orders.models import Base as OrdersBase
from orderflow.services.payments.models import Base as PaymentsBase
from orderflow.web.models import Base as WebBase

pytestmark = pytest.mark.integration

METADATA: dict[str, MetaData] = {
    "orders": OrdersBase.metadata,
    "inventory": InventoryBase.metadata,
    "payments": PaymentsBase.metadata,
    "notifications": NotificationsBase.metadata,
    "web": WebBase.metadata,
}


@pytest.mark.parametrize("service", sorted(METADATA))
async def test_migrations_match_models(service: str, databases: dict[str, AsyncEngine]) -> None:
    def diff(connection: Connection) -> list[object]:
        context = MigrationContext.configure(connection, opts={"compare_type": True})
        return list(compare_metadata(context, METADATA[service]))

    async with databases[service].connect() as conn:
        assert await conn.run_sync(diff) == []
