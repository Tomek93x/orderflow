"""Pages and HTMX fragments of the demo."""

import asyncio
import json
import logging
import secrets
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Form, Header, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response, StreamingResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import text

from orderflow.web.clients import ServiceError, Services
from orderflow.web.scenarios import SCENARIOS
from orderflow.web.timeline import EVENT_LABELS, SERVICES

log = logging.getLogger(__name__)
router = APIRouter()

STATUS = {
    "pending": ("Czeka na magazyn", "sky"),
    "awaiting_payment": ("Czeka na płatność", "amber"),
    "confirmed": ("Potwierdzone", "emerald"),
    "cancelled": ("Anulowane", "rose"),
}
CANCEL_REASONS = {"out_of_stock": "brak towaru", "payment_failed": "płatność odrzucona"}
SIM_LABELS = {
    "payment": "płatność",
    "out-of-stock": "brak towaru",
    "slow": "wolny serwis",
    "duplicate": "duplikaty",
    "broker-outage": "brak RabbitMQ",
    "notify-fail": "błąd powiadomień",
}
MAX_QTY = 5


def pln(minor: int | None) -> str:
    if minor is None:
        return ""
    whole, cents = divmod(int(minor), 100)
    return f"{whole:,}".replace(",", "\u00a0") + f",{cents:02d}\u00a0zł"


def _client_ip(request: Request) -> str:
    return request.client.host if request.client else "unknown"


def _web(request: Request) -> Any:
    return request.app.state.web


def _cart(request: Request) -> dict[str, int]:
    cart: dict[str, int] = request.session.get("cart", {})
    return cart


def _csrf(request: Request) -> str:
    token = request.session.get("csrf")
    if not token:
        token = secrets.token_urlsafe(24)
        request.session["csrf"] = token
    return str(token)


def flash(request: Request, message: str, kind: str = "info") -> None:
    request.session.setdefault("flashes", []).append({"message": message, "kind": kind})


def _common(request: Request) -> dict[str, Any]:
    return {
        "path": request.url.path,
        "customer": request.session.get("customer"),
        "cart_count": sum(_cart(request).values()),
        "csrf_token": _csrf(request),
        "flashes": request.session.pop("flashes", []),
    }


templates = Jinja2Templates(
    directory=Path(__file__).with_name("templates"), context_processors=[_common]
)
templates.env.filters["pln"] = pln
templates.env.globals.update(
    STATUS=STATUS,
    CANCEL_REASONS=CANCEL_REASONS,
    SIM_LABELS=SIM_LABELS,
    SERVICES=SERVICES,
    EVENT_LABELS=EVENT_LABELS,
    SCENARIOS=SCENARIOS,
    GITHUB="https://github.com/Tomek93x/orderflow",
)


async def check_csrf(
    request: Request, x_csrf_token: Annotated[str | None, Header()] = None
) -> None:
    if request.method != "POST":
        return
    expected = request.session.get("csrf")
    supplied = x_csrf_token
    if supplied is None:
        form = await request.form()
        value = form.get("csrf_token")
        supplied = value if isinstance(value, str) else None
    if not expected or not supplied or not secrets.compare_digest(str(expected), supplied):
        raise HTTPException(
            403, "Nieprawidłowy token formularza. Odśwież stronę i spróbuj ponownie."
        )


Csrf = Depends(check_csrf)


def page(request: Request, name: str, **ctx: Any) -> HTMLResponse:
    response: HTMLResponse = templates.TemplateResponse(request, name, ctx)
    return response


def _redirect(url: str) -> RedirectResponse:
    return RedirectResponse(url, status_code=303)


def _ensure_customer(request: Request) -> dict[str, str]:
    customer: dict[str, str] | None = request.session.get("customer")
    if customer:
        return customer
    if not _web(request).demo_limiter.hit(_client_ip(request)):
        raise HTTPException(429, "Za dużo nowych kont demo z tego adresu. Spróbuj za kilka minut.")
    tag = secrets.token_hex(4)
    customer = {
        "id": f"demo-{tag}",
        "email": f"demo-{tag}@orderflow.test",
        "name": f"Gość demo #{tag[:4].upper()}",
    }
    request.session["customer"] = customer
    return customer


async def _catalog(request: Request) -> dict[str, dict[str, Any]]:
    products = await _web(request).services.products()
    return {p["sku"]: p for p in products}


async def _place(
    request: Request, items: list[dict[str, Any]], simulation: dict[str, Any], key: str
) -> str:
    web = _web(request)
    ip = _client_ip(request)
    if not web.order_limiter.hit(ip):
        wait = web.order_limiter.retry_after(ip)
        raise HTTPException(
            429,
            f"Limit zamówień dla gości: {web.settings.rate_orders} na "
            f"{web.settings.rate_window_seconds // 60} min. Spróbuj za {wait} s.",
            headers={"Retry-After": str(wait)},
        )
    customer = _ensure_customer(request)
    order = await web.services.place_order(
        {
            "customer_id": customer["id"],
            "customer_email": customer["email"],
            "items": items,
            "currency": "PLN",
            "simulation": simulation,
        },
        idempotency_key=key,
    )
    mine: list[str] = request.session.setdefault("orders", [])
    if order["id"] not in mine:
        mine.insert(0, order["id"])
        del mine[50:]
    return str(order["id"])


def _owned(request: Request, order: dict[str, Any] | None) -> dict[str, Any]:
    customer = request.session.get("customer") or {}
    if order is None or order.get("customer_id") != customer.get("id"):
        raise HTTPException(404, "Nie ma takiego zamówienia (albo należy do innego gościa).")
    return order


# --- shop -----------------------------------------------------------------------------------


@router.get("/", response_class=HTMLResponse)
async def shop(request: Request) -> HTMLResponse:
    try:
        products = await _web(request).services.products()
        error = None
    except ServiceError as exc:
        log.warning("catalogue unavailable", extra={"error": str(exc)})
        products, error = [], "Magazyn jest chwilowo niedostępny. Spróbuj za chwilę."
    return page(request, "shop.html", products=products, error=error)


@router.post("/demo", dependencies=[Csrf])
async def demo_login(request: Request, next: Annotated[str, Form()] = "/") -> Response:
    _ensure_customer(request)
    flash(
        request,
        "Zalogowano na konto demo. Złóż zamówienie i obserwuj zdarzenia na żywo.",
        "success",
    )
    return _redirect(next if next.startswith("/") and not next.startswith("//") else "/")


@router.post("/wyloguj", dependencies=[Csrf])
async def logout(request: Request) -> Response:
    request.session.clear()
    return _redirect("/")


@router.post("/koszyk/dodaj", dependencies=[Csrf])
async def cart_add(
    request: Request,
    sku: Annotated[str, Form(max_length=64)],
    hx_request: Annotated[str | None, Header()] = None,
) -> Response:
    catalog = await _catalog(request)
    if sku not in catalog:
        raise HTTPException(404, "Nie ma takiego produktu.")
    cart = dict(_cart(request))
    cart[sku] = min(cart.get(sku, 0) + 1, MAX_QTY)
    request.session["cart"] = cart
    if hx_request:
        return page(
            request,
            "_cart_added.html",
            product=catalog[sku],
            cart_count=sum(cart.values()),
        )
    return _redirect("/koszyk")


@router.get("/koszyk", response_class=HTMLResponse)
async def cart_page(request: Request) -> HTMLResponse:
    try:
        catalog = await _catalog(request)
    except ServiceError:
        catalog = {}
        flash(request, "Magazyn jest chwilowo niedostępny.", "error")
    lines = [
        {**catalog[sku], "quantity": qty, "line_total": catalog[sku]["price_minor"] * qty}
        for sku, qty in _cart(request).items()
        if sku in catalog
    ]
    return page(
        request,
        "cart.html",
        lines=lines,
        total=sum(line["line_total"] for line in lines),
        idempotency_key=uuid.uuid4().hex,
        max_qty=MAX_QTY,
    )


@router.post("/koszyk/zmien", dependencies=[Csrf])
async def cart_update(
    request: Request,
    sku: Annotated[str, Form(max_length=64)],
    quantity: Annotated[int, Form(ge=0, le=MAX_QTY)],
) -> Response:
    cart = dict(_cart(request))
    if quantity == 0:
        cart.pop(sku, None)
    else:
        cart[sku] = quantity
    request.session["cart"] = cart
    return _redirect("/koszyk")


@router.post("/zamow", dependencies=[Csrf])
async def checkout(
    request: Request,
    idempotency_key: Annotated[str, Form(min_length=8, max_length=64)],
    payment: Annotated[str, Form()] = "",
    slow: Annotated[str, Form()] = "",
    out_of_stock: Annotated[bool, Form()] = False,
    duplicate: Annotated[bool, Form()] = False,
    broker_outage: Annotated[bool, Form()] = False,
    notify_fail: Annotated[bool, Form()] = False,
) -> Response:
    cart = _cart(request)
    if not cart:
        flash(request, "Koszyk jest pusty.", "error")
        return _redirect("/koszyk")
    try:
        catalog = await _catalog(request)
        items = [
            {
                "sku": sku,
                "name": catalog[sku]["name"],
                "quantity": qty,
                "unit_price_minor": catalog[sku]["price_minor"],
            }
            for sku, qty in cart.items()
            if sku in catalog
        ]
        simulation: dict[str, Any] = {
            "payment": payment if payment in ("decline", "transient") else None,
            "slow": slow if slow in SERVICES else None,
            "out_of_stock": out_of_stock,
            "duplicate": duplicate,
            "broker_outage": 12 if broker_outage else None,
            "notify_fail": notify_fail,
        }
        order_id = await _place(request, items, simulation, idempotency_key)
    except ServiceError as exc:
        log.warning("order not placed", extra={"error": str(exc)})
        flash(request, "Serwis zamówień jest chwilowo niedostępny. Spróbuj ponownie.", "error")
        return _redirect("/koszyk")
    request.session["cart"] = {}
    return _redirect(f"/zamowienia/{order_id}")


@router.post("/scenariusz/{key}", dependencies=[Csrf])
async def run_scenario(request: Request, key: str) -> Response:
    scenario = SCENARIOS.get(key)
    if scenario is None:
        raise HTTPException(404, "Nie ma takiego scenariusza.")
    try:
        catalog = await _catalog(request)
        product = catalog.get("KB-75") or next(iter(catalog.values()))
        item = {
            "sku": product["sku"],
            "name": product["name"],
            "quantity": 1,
            "unit_price_minor": product["price_minor"],
        }
        order_id = await _place(request, [item], scenario.simulation, uuid.uuid4().hex)
    except (ServiceError, StopIteration):
        flash(request, "Serwisy są chwilowo niedostępne. Spróbuj za chwilę.", "error")
        return _redirect("/na-zywo")
    return _redirect(f"/zamowienia/{order_id}")


# --- orders ---------------------------------------------------------------------------------


@router.get("/zamowienia", response_class=HTMLResponse)
async def my_orders(request: Request) -> HTMLResponse:
    customer = request.session.get("customer")
    orders: list[dict[str, Any]] = []
    if customer:
        try:
            orders = await _web(request).services.orders_of(customer["id"])
        except ServiceError:
            flash(request, "Serwis zamówień jest chwilowo niedostępny.", "error")
    return page(request, "orders.html", orders=orders)


@router.get("/zamowienia/{order_id}", response_class=HTMLResponse)
async def order_page(request: Request, order_id: uuid.UUID) -> HTMLResponse:
    order = _owned(request, await _web(request).services.order(str(order_id)))
    sims = [s for s in order["simulation"].split(",") if s]
    return page(request, "order.html", order=order, sims=sims, correlation_id=order_id.hex)


@router.get("/zamowienia/{order_id}/stan", response_class=HTMLResponse)
async def order_state(request: Request, order_id: uuid.UUID) -> HTMLResponse:
    services: Services = _web(request).services
    order = _owned(request, await services.order(str(order_id)))
    payment, notifications = await asyncio.gather(
        services.payment(str(order_id)),
        services.notifications(str(order_id)),
        return_exceptions=True,
    )
    return page(
        request,
        "_order_state.html",
        order=order,
        payment=payment if isinstance(payment, dict) else None,
        notifications=notifications if isinstance(notifications, list) else [],
    )


def _sse(item: dict[str, Any], *, history: bool = False) -> str:
    return f"event: trace\ndata: {json.dumps({**item, 'history': history}, ensure_ascii=False)}\n\n"


async def _stream(request: Request, correlation_id: str | None) -> StreamingResponse:
    web = _web(request)
    ip = _client_ip(request)
    if not web.streams.acquire(ip):
        raise HTTPException(429, "Za dużo otwartych kart z panelem na żywo.")
    queue = web.hub.subscribe()

    async def events() -> AsyncIterator[str]:
        try:
            if correlation_id:
                history = await web.store.for_correlation(correlation_id)
            else:
                history = await web.store.recent()
            seen = {h["id"] for h in history}
            for item in history:
                yield _sse(item, history=True)
            yield "event: ready\ndata: {}\n\n"
            while True:
                try:
                    item = await asyncio.wait_for(queue.get(), timeout=15)
                except TimeoutError:
                    yield ": keep-alive\n\n"
                    continue
                if correlation_id and item["correlation_id"] != correlation_id:
                    continue
                if item["id"] in seen:
                    continue
                yield _sse(item)
        finally:
            web.hub.unsubscribe(queue)
            web.streams.release(ip)

    return StreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/zamowienia/{order_id}/strumien")
async def order_stream(request: Request, order_id: uuid.UUID) -> StreamingResponse:
    _owned(request, await _web(request).services.order(str(order_id)))
    return await _stream(request, order_id.hex)


# --- live panel and docs --------------------------------------------------------------------


@router.get("/na-zywo", response_class=HTMLResponse)
async def live(request: Request) -> HTMLResponse:
    return page(request, "live.html")


@router.get("/na-zywo/strumien")
async def live_stream(request: Request) -> StreamingResponse:
    return await _stream(request, None)


@router.get("/jak-to-dziala", response_class=HTMLResponse)
async def how_it_works(request: Request) -> HTMLResponse:
    return page(request, "how.html")


@router.get("/stan-systemu", response_class=HTMLResponse)
async def system_status(request: Request) -> HTMLResponse:
    web = _web(request)
    health = await web.services.health()
    return page(request, "_system_status.html", health=health, broker=web.broker.connected)


# --- operations -----------------------------------------------------------------------------


@router.get("/health", include_in_schema=False)
async def health(request: Request) -> dict[str, object]:
    return {"status": "ok", "service": "web", "broker": _web(request).broker.connected}


@router.get("/ready", include_in_schema=False, response_model=None)
async def ready(request: Request) -> Response | dict[str, str]:
    try:
        async with _web(request).engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception:
        return Response('{"status":"db unavailable"}', 503, media_type="application/json")
    return {"status": "ready"}


@router.post("/internal/reset", include_in_schema=False)
async def reset(
    request: Request, authorization: Annotated[str | None, Header()] = None
) -> dict[str, str]:
    web = _web(request)
    token = web.settings.admin_token
    expected = f"Bearer {token.get_secret_value()}" if token else None
    if expected is None or not secrets.compare_digest(authorization or "", expected):
        raise HTTPException(403, "forbidden")
    async with web.session_factory() as session, session.begin():
        await session.execute(text("TRUNCATE timeline"))
    return {"status": "reset", "service": "web"}
