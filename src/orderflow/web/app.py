"""Web front end: the demo shop, the live panel and the "how it works" page."""

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.sessions import SessionMiddleware

from orderflow.shared.broker import Broker
from orderflow.shared.db import make_engine, make_session_factory
from orderflow.shared.http import install_common
from orderflow.web.clients import Services
from orderflow.web.ratelimit import ConcurrencyLimiter, RateLimiter
from orderflow.web.routes import router, templates
from orderflow.web.settings import WebSettings
from orderflow.web.timeline import Hub, TimelineStore, TraceIngest

log = logging.getLogger(__name__)
STATIC = Path(__file__).with_name("static")

SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "strict-origin-when-cross-origin",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=()",
    "Content-Security-Policy": (
        "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'self'; "
        "form-action 'self'"
    ),
}


class WebState:
    def __init__(self, settings: WebSettings, services: Services | None = None) -> None:
        self.settings = settings
        self.engine = make_engine(settings.database_url, pool_size=5)
        self.session_factory = make_session_factory(self.engine)
        self.store = TimelineStore(self.session_factory)
        self.hub = Hub()
        self.broker = Broker(
            settings.rabbitmq_url.get_secret_value(), publish_timeout=settings.publish_timeout
        )
        self.ingest = TraceIngest(self.broker, self.store, self.hub, settings.trace_queue)
        self.services = services or Services(settings.service_urls())
        self.order_limiter = RateLimiter(settings.rate_orders, settings.rate_window_seconds)
        self.demo_limiter = RateLimiter(settings.rate_demo_accounts, settings.rate_window_seconds)
        self.streams = ConcurrencyLimiter(settings.rate_streams)
        self._tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        async def messaging() -> None:
            await self.broker.connect()
            await self.ingest.start()

        self._tasks.append(asyncio.create_task(messaging(), name="trace-ingest"))
        self._tasks.append(asyncio.create_task(self._purge(), name="timeline-purge"))

    async def _purge(self) -> None:
        from datetime import timedelta

        while True:
            try:
                await self.store.purge(timedelta(hours=self.settings.timeline_retention_hours))
            except Exception:
                log.exception("timeline purge failed")
            await asyncio.sleep(3600)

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
        await self.broker.close()
        await self.services.aclose()
        await self.engine.dispose()


def create_app(settings: WebSettings, *, services: Services | None = None) -> FastAPI:
    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        state = WebState(settings, services)
        app.state.web = state
        await state.start()
        try:
            yield
        finally:
            await state.stop()

    app = FastAPI(
        title="OrderFlow", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None
    )
    install_common(app, "web")
    app.add_middleware(
        SessionMiddleware,
        secret_key=settings.session_secret.get_secret_value(),
        session_cookie="orderflow_session",
        max_age=7 * 24 * 3600,
        same_site="lax",
        https_only=settings.cookie_secure,
    )

    @app.middleware("http")
    async def security_headers(request: Request, call_next):  # type: ignore[no-untyped-def]
        response: Response = await call_next(request)
        for key, value in SECURITY_HEADERS.items():
            response.headers.setdefault(key, value)
        if request.url.path.startswith("/static/"):
            response.headers["Cache-Control"] = "public, max-age=3600"
        return response

    @app.exception_handler(StarletteHTTPException)
    async def http_error(request: Request, exc: StarletteHTTPException) -> Response:
        if request.headers.get("accept", "").startswith(
            "text/event-stream"
        ) or request.url.path.startswith(("/internal", "/health", "/ready")):
            from fastapi.responses import JSONResponse

            return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
        page: HTMLResponse = templates.TemplateResponse(
            request,
            "error.html",
            {"status": exc.status_code, "detail": exc.detail},
            status_code=exc.status_code,
            headers=getattr(exc, "headers", None),
        )
        return page

    app.mount("/static", StaticFiles(directory=STATIC), name="static")
    app.include_router(router)
    return app
