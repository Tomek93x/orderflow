"""HTTP API of the orders service (internal: only the web front end calls it)."""

from datetime import datetime
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import APIRouter, Header, HTTPException, Query, Response
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from orderflow.contracts import LineItem, OrderPlaced
from orderflow.services.orders.handlers import SERVICE
from orderflow.services.orders.models import Order, OrderItem, OrderStatus, messaging
from orderflow.shared import context
from orderflow.shared.outbox import add_event
from orderflow.shared.runtime import SessionDep

router = APIRouter(tags=["orders"])


class Simulation(BaseModel):
    """Demo switches. They travel as ``x-sim-*`` headers with every event of this order only."""

    model_config = ConfigDict(extra="forbid")

    payment: str | None = Field(default=None, pattern="^(decline|transient)$")
    out_of_stock: bool = False
    slow: str | None = Field(default=None, pattern="^(inventory|payments|orders|notifications)$")
    duplicate: bool = False
    broker_outage: int | None = Field(default=None, ge=1, le=60)
    notify_fail: bool = False

    def headers(self) -> dict[str, str]:
        p = context.SIM_PREFIX
        h: dict[str, str] = {}
        if self.payment:
            h[p + "payment"] = self.payment
        if self.out_of_stock:
            h[p + "out-of-stock"] = "1"
        if self.slow:
            h[p + "slow"] = self.slow
        if self.duplicate:
            h[p + "duplicate"] = "1"
        if self.broker_outage:
            h[p + "broker-outage"] = str(self.broker_outage)
        if self.notify_fail:
            h[p + "notify-fail"] = "1"
        return h


class PlaceOrder(BaseModel):
    customer_id: str = Field(min_length=1, max_length=64)
    customer_email: str | None = Field(default=None, max_length=200)
    items: list[LineItem] = Field(min_length=1, max_length=20)
    currency: str = Field(default="PLN", pattern=r"^[A-Z]{3}$")
    simulation: Simulation = Simulation()


class OrderItemOut(BaseModel):
    sku: str
    name: str
    quantity: int
    unit_price_minor: int


class OrderOut(BaseModel):
    id: UUID
    customer_id: str
    status: str
    total_minor: int
    currency: str
    cancel_reason: str | None
    cancel_detail: str | None
    simulation: str
    created_at: datetime
    updated_at: datetime
    items: list[OrderItemOut]


def _out(order: Order) -> OrderOut:
    return OrderOut.model_validate(order, from_attributes=True)


async def _by_key(session: SessionDep, key: str) -> Order | None:
    order: Order | None = await session.scalar(select(Order).where(Order.idempotency_key == key))
    return order


@router.post("/orders", status_code=201)
async def place_order(
    body: PlaceOrder,
    session: SessionDep,
    response: Response,
    idempotency_key: Annotated[str | None, Header(max_length=64)] = None,
) -> OrderOut:
    """Save the order and its ``order.placed`` event in one transaction.

    No call to RabbitMQ happens here: the request succeeds even when the broker is down, and
    the relay publishes the event as soon as it can.
    """
    if idempotency_key and (existing := await _by_key(session, idempotency_key)):
        response.status_code = 200
        return _out(existing)

    order_id = uuid4()
    sim_headers = body.simulation.headers()
    total = sum(i.quantity * i.unit_price_minor for i in body.items)
    order = Order(
        id=order_id,
        customer_id=body.customer_id,
        customer_email=body.customer_email,
        status=OrderStatus.PENDING,
        total_minor=total,
        currency=body.currency,
        idempotency_key=idempotency_key,
        simulation=",".join(k.removeprefix(context.SIM_PREFIX) for k in sim_headers),
        items=[OrderItem(**i.model_dump()) for i in body.items],
    )
    # The order id is the correlation id of the whole saga: easy to follow in logs and the panel.
    with context.bound(correlation=order_id.hex, sim_headers=sim_headers):
        try:
            session.add(order)
            await session.flush()
            await add_event(
                session,
                messaging,
                OrderPlaced(
                    order_id=order_id,
                    customer_id=body.customer_id,
                    customer_email=body.customer_email,
                    items=body.items,
                    total_minor=total,
                    currency=body.currency,
                ),
                producer=SERVICE,
            )
            await session.commit()
        except IntegrityError:
            await session.rollback()
            if idempotency_key and (existing := await _by_key(session, idempotency_key)):
                response.status_code = 200
                return _out(existing)
            raise
    response.headers["X-Correlation-ID"] = order_id.hex
    return _out(order)


@router.get("/orders/{order_id}")
async def get_order(order_id: UUID, session: SessionDep) -> OrderOut:
    order = await session.get(Order, order_id)
    if order is None:
        raise HTTPException(404, "order not found")
    return _out(order)


@router.get("/orders")
async def list_orders(
    session: SessionDep,
    customer_id: Annotated[str, Query(min_length=1, max_length=64)],
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> list[OrderOut]:
    orders = await session.scalars(
        select(Order)
        .where(Order.customer_id == customer_id)
        .order_by(Order.created_at.desc())
        .limit(limit)
    )
    return [_out(o) for o in orders]
