"""Alembic, one migration history per service (``services/<name>/migrations``).

``env.py`` of every service is two lines (:func:`run_env`). Migrations run either from the CLI
(``orderflow migrate <service>``, its own event loop) or inside a running loop (tests) through
:func:`upgrade_async`, which hands Alembic an already open connection.
"""

import asyncio
from pathlib import Path

from alembic import command, context
from alembic.config import Config
from sqlalchemy import MetaData, pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

PACKAGE_DIR = Path(__file__).resolve().parent.parent


def migrations_dir(service: str) -> Path:
    base = PACKAGE_DIR / "web" if service == "web" else PACKAGE_DIR / "services" / service
    return base / "migrations"


def alembic_config(service: str, database_url: str) -> Config:
    cfg = Config()
    cfg.set_main_option("script_location", str(migrations_dir(service)))
    cfg.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    cfg.attributes["service"] = service
    return cfg


def upgrade(service: str, database_url: str, revision: str = "head") -> None:
    command.upgrade(alembic_config(service, database_url), revision)


async def upgrade_async(service: str, engine: AsyncEngine, revision: str = "head") -> None:
    cfg = alembic_config(service, engine.url.render_as_string(hide_password=False))

    def run(connection: Connection) -> None:
        cfg.attributes["connection"] = connection
        command.upgrade(cfg, revision)

    async with engine.begin() as conn:
        await conn.run_sync(run)


def _configure_and_run(connection: Connection, metadata: MetaData) -> None:
    context.configure(connection=connection, target_metadata=metadata, compare_type=True)
    with context.begin_transaction():
        context.run_migrations()


def run_env(metadata: MetaData) -> None:
    """Body of a service's ``env.py``."""
    cfg = context.config
    connection: Connection | None = cfg.attributes.get("connection")
    if connection is not None:
        _configure_and_run(connection, metadata)
        return
    if context.is_offline_mode():
        context.configure(url=cfg.get_main_option("sqlalchemy.url"), target_metadata=metadata)
        with context.begin_transaction():
            context.run_migrations()
        return

    async def online() -> None:
        engine = create_async_engine(
            cfg.get_main_option("sqlalchemy.url") or "", poolclass=pool.NullPool
        )
        async with engine.connect() as conn:
            await conn.run_sync(_configure_and_run, metadata)
        await engine.dispose()

    asyncio.run(online())
