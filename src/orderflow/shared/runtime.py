"""One service process: HTTP API + outbox relay + consumer, sharing an engine and a broker.

The relay and the consumer are independent asyncio tasks: the HTTP API answers (and writes
events to the outbox) even while RabbitMQ is down; the relay catches up when it comes back.
"""

import asyncio
import contextlib
import logging
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Annotated

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from sqlalchemy import MetaData, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from orderflow.shared.broker import Broker
from orderflow.shared.consumer import Consumer, Handler
from orderflow.shared.db import MessagingTables, make_engine, make_session_factory
from orderflow.shared.http import install_common
from orderflow.shared.relay import OutboxRelay
from orderflow.shared.settings import Settings
from orderflow.shared.trace import Tracer

log = logging.getLogger(__name__)

ResetFn = Callable[[AsyncSession], Awaitable[None]]


@dataclass(frozen=True)
class ServiceDefinition:
    name: str
    metadata: MetaData
    tables: MessagingTables
    handlers: Mapping[str, Handler] = field(default_factory=dict)
    routers: Sequence[APIRouter] = ()
    # Demo data: run at startup (idempotent) and by the nightly reset after truncating.
    seed: ResetFn | None = None


class ServiceRuntime:
    def __init__(
        self,
        definition: ServiceDefinition,
        settings: Settings,
        *,
        engine: AsyncEngine | None = None,
        broker: Broker | None = None,
    ) -> None:
        self.definition = definition
        self.settings = settings
        self._owns_engine = engine is None
        self.engine = engine or make_engine(settings.database_url)
        self.session_factory: async_sessionmaker[AsyncSession] = make_session_factory(self.engine)
        self.broker = broker or Broker(
            settings.rabbitmq_url.get_secret_value(),
            publish_timeout=settings.publish_timeout,
            prefetch=settings.consumer_prefetch,
        )
        self.tracer = Tracer(definition.name, self.broker)
        self.relay = OutboxRelay(
            definition.name,
            self.session_factory,
            definition.tables,
            self.broker,
            self.tracer,
            poll_interval=settings.relay_poll_interval,
            batch_size=settings.relay_batch_size,
            max_backoff=settings.relay_max_backoff,
            listen_dsn=(
                self.engine.url.set(drivername="postgresql").render_as_string(hide_password=False)
                if settings.relay_listen
                else None
            ),
            idle_interval=settings.relay_idle_interval,
        )
        self.consumer = (
            Consumer(
                definition.name,
                self.session_factory,
                definition.tables,
                definition.handlers,
                self.broker,
                self.tracer,
                retry_delays_ms=settings.retry_delays_ms,
                slow_delay=settings.slow_service_delay,
            )
            if definition.handlers
            else None
        )
        self._tasks: list[asyncio.Task[None]] = []
        # Set once connected and (if this service consumes) the queue is bound.
        self.messaging_ready = asyncio.Event()

    async def start(self) -> None:
        if self.definition.seed is not None:
            async with self.session_factory() as session, session.begin():
                await self.definition.seed(session)
        self._tasks.append(asyncio.create_task(self._messaging(), name="messaging"))
        self._tasks.append(asyncio.create_task(self.relay.run_forever(), name="relay"))
        self._tasks.append(asyncio.create_task(self._housekeeping(), name="housekeeping"))

    async def _messaging(self) -> None:
        await self.broker.connect()
        if self.consumer is not None:
            await self.consumer.start()
        self.messaging_ready.set()

    async def _housekeeping(self) -> None:
        while True:
            await asyncio.sleep(3600)
            try:
                purged = await self.relay.purge_published()
                log.info("outbox purged", extra={"rows": purged})
            except Exception:
                log.exception("outbox purge failed")

    async def stop(self) -> None:
        # Let a connect that is under way finish first: cancelling aio-pika mid-handshake
        # leaves internal tasks behind that block the event loop shutdown.
        messaging = [t for t in self._tasks if t.get_name() in ("messaging", "trace-ingest")]
        if messaging:
            await asyncio.wait(messaging, timeout=5)
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        self._tasks.clear()
        await self.broker.close()
        if self._owns_engine:
            await self.engine.dispose()

    async def reset(self) -> None:
        """Nightly demo reset: empty every table of this service and seed it again."""
        tables = ", ".join(f'"{t.name}"' for t in self.definition.metadata.sorted_tables)
        async with self.session_factory() as session, session.begin():
            await session.execute(text(f"TRUNCATE {tables} RESTART IDENTITY CASCADE"))
            if self.definition.seed is not None:
                await self.definition.seed(session)
        log.info("demo data reset")


def runtime_of(request: Request) -> ServiceRuntime:
    runtime: ServiceRuntime = request.app.state.runtime
    return runtime


async def session_dep(request: Request) -> AsyncIterator[AsyncSession]:
    async with runtime_of(request).session_factory() as session:
        yield session


SessionDep = Annotated[AsyncSession, Depends(session_dep)]


def _ops_router(service: str) -> APIRouter:
    router = APIRouter()

    @router.get("/health", include_in_schema=False)
    async def health(request: Request) -> dict[str, object]:
        return {"status": "ok", "service": service, "broker": runtime_of(request).broker.connected}

    @router.get("/ready", include_in_schema=False, response_model=None)
    async def ready(request: Request) -> JSONResponse | dict[str, str]:
        try:
            async with runtime_of(request).engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
        except Exception as exc:
            return JSONResponse({"status": "db unavailable", "error": str(exc)[:200]}, 503)
        return {"status": "ready"}

    @router.post("/internal/reset", include_in_schema=False)
    async def reset(
        request: Request, authorization: Annotated[str | None, Header()] = None
    ) -> dict[str, str]:
        runtime = runtime_of(request)
        token = runtime.settings.admin_token
        expected = f"Bearer {token.get_secret_value()}" if token else None
        if expected is None or not secrets.compare_digest(authorization or "", expected):
            raise HTTPException(403, "forbidden")
        await runtime.reset()
        return {"status": "reset", "service": service}

    return router


def create_service_app(
    definition: ServiceDefinition,
    settings: Settings,
    *,
    runtime_factory: Callable[[], ServiceRuntime] | None = None,
) -> FastAPI:
    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        runtime = runtime_factory() if runtime_factory else ServiceRuntime(definition, settings)
        app.state.runtime = runtime
        await runtime.start()
        try:
            yield
        finally:
            await runtime.stop()

    app = FastAPI(title=f"OrderFlow {definition.name}", lifespan=lifespan)
    install_common(app, definition.name)
    app.include_router(_ops_router(definition.name))
    for router in definition.routers:
        app.include_router(router)
    return app
