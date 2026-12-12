"""FastAPI pieces every service shares: correlation id, request log, metrics, health."""

import logging
import time
from collections.abc import Awaitable, Callable

from fastapi import FastAPI, Request, Response
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp

from orderflow.shared import context, metrics

log = logging.getLogger("orderflow.http")
CORRELATION_HEADER = "X-Correlation-ID"


class CorrelationMiddleware(BaseHTTPMiddleware):
    """Take ``X-Correlation-ID`` from the request (or start a new one) and log the request."""

    def __init__(self, app: ASGIApp, service: str, quiet_paths: frozenset[str]) -> None:
        super().__init__(app)
        self.service = service
        self.quiet_paths = quiet_paths

    async def dispatch(
        self, request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        incoming = request.headers.get(CORRELATION_HEADER, "")
        cid = incoming if 8 <= len(incoming) <= 64 and incoming.isalnum() else None
        with context.bound(correlation=cid or context.new_correlation_id()):
            started = time.perf_counter()
            response = await call_next(request)
            elapsed = time.perf_counter() - started
            route = request.scope.get("route")
            path = getattr(route, "path", "unmatched")
            metrics.HTTP_REQUESTS.labels(
                self.service, request.method, path, str(response.status_code)
            ).inc()
            metrics.HTTP_SECONDS.labels(self.service, path).observe(elapsed)
            response.headers[CORRELATION_HEADER] = context.correlation_id() or ""
            if request.url.path not in self.quiet_paths:
                log.info(
                    "request",
                    extra={
                        "method": request.method,
                        "path": request.url.path,
                        "status": response.status_code,
                        "ms": round(elapsed * 1000, 1),
                        "client_ip": request.client.host if request.client else None,
                    },
                )
            return response


def install_common(app: FastAPI, service: str) -> None:
    app.add_middleware(
        CorrelationMiddleware, service=service, quiet_paths=frozenset({"/health", "/ready"})
    )
