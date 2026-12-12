"""Test fixtures. Integration tests run against real Postgres and RabbitMQ (testcontainers).

* One Postgres container per test session, one database per service (migrated once); tables are
  truncated before every test.
* One RabbitMQ container per session and a fresh virtual host per test, so queues and leftover
  messages of one test never reach another.
"""

import os
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

DB_SERVICES = ("orders", "inventory", "payments", "notifications", "web")


@dataclass(frozen=True)
class Infra:
    postgres_admin_url: str  # postgresql+asyncpg://... (database "postgres")
    rabbit_host: str
    rabbit_port: int
    rabbit_mgmt: str  # http://host:port
    rabbit_container: object

    def db_url(self, service: str) -> str:
        return self.postgres_admin_url.rsplit("/", 1)[0] + f"/test_{service}"

    def amqp_url(self, vhost: str) -> str:
        return f"amqp://guest:guest@{self.rabbit_host}:{self.rabbit_port}/{vhost}"


@pytest.fixture(scope="session")
def infra() -> Iterator[Infra]:
    if os.environ.get("ORDERFLOW_SKIP_DOCKER"):
        pytest.skip("ORDERFLOW_SKIP_DOCKER is set")
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy
    from testcontainers.postgres import PostgresContainer

    pg = PostgresContainer(
        "postgres:17-alpine", username="test", password="test", dbname="postgres"
    )
    rabbit = (
        DockerContainer("rabbitmq:4.1-management-alpine")
        .with_exposed_ports(5672, 15672)
        .waiting_for(LogMessageWaitStrategy("Server startup complete").with_startup_timeout(120))
    )
    with pg, rabbit:
        host = pg.get_container_host_ip()
        url = f"postgresql+asyncpg://test:test@{host}:{pg.get_exposed_port(5432)}/postgres"
        rhost = rabbit.get_container_host_ip()
        yield Infra(
            postgres_admin_url=url,
            rabbit_host=rhost,
            rabbit_port=int(rabbit.get_exposed_port(5672)),
            rabbit_mgmt=f"http://{rhost}:{rabbit.get_exposed_port(15672)}",
            rabbit_container=rabbit,
        )


@pytest.fixture(scope="session")
async def databases(infra: Infra) -> AsyncIterator[dict[str, AsyncEngine]]:
    from orderflow.shared.migrations import upgrade_async

    admin = create_async_engine(infra.postgres_admin_url, isolation_level="AUTOCOMMIT")
    async with admin.connect() as conn:
        for service in DB_SERVICES:
            await conn.execute(text(f"DROP DATABASE IF EXISTS test_{service}"))
            await conn.execute(text(f"CREATE DATABASE test_{service}"))
    await admin.dispose()
    engines = {s: create_async_engine(infra.db_url(s), pool_size=10) for s in DB_SERVICES}
    for service, engine in engines.items():
        await upgrade_async(service, engine)
    yield engines
    for engine in engines.values():
        await engine.dispose()


async def truncate_all(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        tables = (
            await conn.execute(
                text(
                    "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                    "AND tablename <> 'alembic_version'"
                )
            )
        ).scalars()
        names = ", ".join(f'"{t}"' for t in tables)
        if names:
            await conn.execute(text(f"TRUNCATE {names} RESTART IDENTITY CASCADE"))


@pytest.fixture
async def clean_db(databases: dict[str, AsyncEngine]) -> dict[str, AsyncEngine]:
    for engine in databases.values():
        await truncate_all(engine)
    return databases


@pytest.fixture
async def vhost(infra: Infra) -> AsyncIterator[str]:
    name = f"t{uuid.uuid4().hex[:12]}"
    async with httpx.AsyncClient(base_url=infra.rabbit_mgmt, auth=("guest", "guest")) as client:
        (await client.put(f"/api/vhosts/{name}")).raise_for_status()
        perms = {"configure": ".*", "write": ".*", "read": ".*"}
        (await client.put(f"/api/permissions/{name}/guest", json=perms)).raise_for_status()
        yield name
        await client.delete(f"/api/vhosts/{name}")


@pytest.fixture
def amqp_url(infra: Infra, vhost: str) -> str:
    return infra.amqp_url(vhost)
