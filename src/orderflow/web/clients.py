"""HTTP clients of the internal service APIs (the web never touches their databases)."""

from typing import Any

import httpx

from orderflow.shared import context
from orderflow.shared.http import CORRELATION_HEADER


class ServiceError(Exception):
    """A service did not answer or answered with an error."""


class Services:
    def __init__(self, urls: dict[str, str], client: httpx.AsyncClient | None = None) -> None:
        self.urls = urls
        self.client = client or httpx.AsyncClient(timeout=httpx.Timeout(5.0, connect=2.0))

    async def _request(self, method: str, service: str, path: str, **kwargs: Any) -> httpx.Response:
        headers = dict(kwargs.pop("headers", {}) or {})
        if cid := context.correlation_id():
            headers[CORRELATION_HEADER] = cid
        try:
            return await self.client.request(
                method, self.urls[service] + path, headers=headers, **kwargs
            )
        except httpx.HTTPError as exc:
            raise ServiceError(f"{service} unavailable: {exc!r}") from exc

    async def _json(self, method: str, service: str, path: str, **kwargs: Any) -> Any:
        response = await self._request(method, service, path, **kwargs)
        if response.status_code == 404:
            return None
        if response.status_code >= 400:
            raise ServiceError(f"{service} HTTP {response.status_code}: {response.text[:200]}")
        return response.json()

    async def products(self) -> list[dict[str, Any]]:
        data: list[dict[str, Any]] = await self._json("GET", "inventory", "/products")
        return data

    async def place_order(self, body: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        data: dict[str, Any] = await self._json(
            "POST", "orders", "/orders", json=body, headers={"Idempotency-Key": idempotency_key}
        )
        return data

    async def order(self, order_id: str) -> dict[str, Any] | None:
        data: dict[str, Any] | None = await self._json("GET", "orders", f"/orders/{order_id}")
        return data

    async def orders_of(self, customer_id: str) -> list[dict[str, Any]]:
        data: list[dict[str, Any]] = await self._json(
            "GET", "orders", "/orders", params={"customer_id": customer_id, "limit": 30}
        )
        return data

    async def payment(self, order_id: str) -> dict[str, Any] | None:
        data: dict[str, Any] | None = await self._json("GET", "payments", f"/payments/{order_id}")
        return data

    async def notifications(self, order_id: str) -> list[dict[str, Any]]:
        data: list[dict[str, Any]] = await self._json(
            "GET", "notifications", "/notifications", params={"order_id": order_id}
        )
        return data or []

    async def health(self) -> dict[str, bool]:
        out: dict[str, bool] = {}
        for name in self.urls:
            try:
                response = await self._request("GET", name, "/health", timeout=1.5)
                out[name] = response.status_code == 200
            except ServiceError:
                out[name] = False
        return out

    async def aclose(self) -> None:
        await self.client.aclose()
