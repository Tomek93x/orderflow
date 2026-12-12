"""End-to-end saga: four services, real Postgres and RabbitMQ, events only through the outbox."""

from collections.abc import AsyncIterator

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine

from orderflow.services.notifications.models import Notification
from orderflow.services.payments.models import Payment
from tests.harness import DESK, KEYBOARD, System, running_system, wait_for

pytestmark = pytest.mark.integration


@pytest.fixture
async def system(clean_db: dict[str, AsyncEngine], amqp_url: str) -> AsyncIterator[System]:
    async with running_system(clean_db, amqp_url) as running:
        yield running


async def test_happy_path_confirms_order_and_commits_stock(system: System) -> None:
    before = await system.stock("KB-75")
    order = await system.place_order([{**KEYBOARD, "quantity": 2}])
    assert order["status"] == "pending"

    confirmed = await system.wait_status(order["id"], "confirmed")
    assert confirmed["cancel_reason"] is None
    assert await system.stock("KB-75") == before - 2

    cid = order["id"].replace("-", "")

    async def all_published() -> bool:
        types = {r.event_type for r in system.traces.of(cid, "published")}
        return {
            "order.placed",
            "inventory.stock_reserved",
            "payment.succeeded",
            "order.confirmed",
            "notification.sent",
        } <= types

    await wait_for(all_published, what="every saga event published")
    # One correlation id across all four services.
    assert {r.service for r in system.traces.of(cid)} == {
        "orders",
        "inventory",
        "payments",
        "notifications",
    }


async def test_payment_failure_compensates(system: System) -> None:
    before = await system.stock("KB-75")
    order = await system.place_order(payment="decline")

    cancelled = await system.wait_status(order["id"], "cancelled")
    assert cancelled["cancel_reason"] == "payment_failed"
    cid = order["id"].replace("-", "")

    async def released() -> bool:
        return any(
            r.event_type == "inventory.stock_released" for r in system.traces.of(cid, "published")
        )

    await wait_for(released, what="stock released")
    assert await system.stock("KB-75") == before  # the reservation went back to stock
    reservation = (await system.inventory.get(f"/reservations/{order['id']}")).json()
    assert reservation["status"] == "released"


async def test_out_of_stock_cancels_without_charging(
    system: System, clean_db: dict[str, AsyncEngine]
) -> None:
    # Only 3 limited desks: ordering 5 fails for real (no simulation switch).
    order = await system.place_order([{**DESK, "quantity": 5}])
    cancelled = await system.wait_status(order["id"], "cancelled")
    assert cancelled["cancel_reason"] == "out_of_stock"
    assert "LTD-DESK" in cancelled["cancel_detail"]
    assert await system.stock("LTD-DESK") == 3

    async def payment_cancelled() -> Payment | None:
        async with system.runtimes["payments"].session_factory() as session:
            payment = await session.get(Payment, order["id"])
        return payment if payment is not None and payment.status == "cancelled" else None

    await wait_for(payment_cancelled, what="payment intent cancelled")


async def test_simulated_out_of_stock(system: System) -> None:
    order = await system.place_order(out_of_stock=True)
    cancelled = await system.wait_status(order["id"], "cancelled")
    assert cancelled["cancel_reason"] == "out_of_stock"


async def test_transient_payment_error_is_retried_then_succeeds(system: System) -> None:
    order = await system.place_order(payment="transient")
    await system.wait_status(order["id"], "confirmed")
    cid = order["id"].replace("-", "")
    retries = system.traces.of(cid, "retry_scheduled")
    assert [r.data["attempt"] for r in retries] == [1, 2]
    assert all(r.service == "payments" for r in retries)


async def test_duplicate_events_are_ignored(system: System) -> None:
    before = await system.stock("KB-75")
    order = await system.place_order(duplicate=True)
    await system.wait_status(order["id"], "confirmed")
    cid = order["id"].replace("-", "")

    async def duplicates_seen() -> bool:
        published = {r.event_type for r in system.traces.of(cid, "published")}
        return (
            "notification.sent" in published
            and len(system.traces.of(cid, "duplicate_ignored")) >= 3
        )

    await wait_for(duplicates_seen, what="duplicates ignored")
    # Every event arrived twice, but the stock moved once and one e-mail went out.
    assert await system.stock("KB-75") == before - 1
    async with system.runtimes["notifications"].session_factory() as session:
        count = await session.scalar(
            select(func.count())
            .select_from(Notification)
            .where(Notification.order_id == order["id"])
        )
    assert count == 1


async def test_failing_notification_ends_in_dlq_but_order_is_confirmed(system: System) -> None:
    order = await system.place_order(notify_fail=True)
    await system.wait_status(order["id"], "confirmed")
    cid = order["id"].replace("-", "")

    async def dead_lettered() -> bool:
        return any(r.service == "notifications" for r in system.traces.of(cid, "dead_lettered"))

    await wait_for(dead_lettered, what="notification dead-lettered")
    retries = [r for r in system.traces.of(cid, "retry_scheduled") if r.service == "notifications"]
    assert len(retries) == 3  # three delay queues, then the DLQ


async def test_slow_service_still_completes(system: System) -> None:
    order = await system.place_order(slow="inventory")
    await system.wait_status(order["id"], "confirmed")
    cid = order["id"].replace("-", "")
    assert any("slow" in r.message for r in system.traces.of(cid, "note"))


async def test_idempotency_key_creates_one_order(system: System) -> None:
    body = {"customer_id": "demo-test", "items": [KEYBOARD]}
    first = await system.orders.post("/orders", json=body, headers={"Idempotency-Key": "k-1"})
    second = await system.orders.post("/orders", json=body, headers={"Idempotency-Key": "k-1"})
    assert first.status_code == 201
    assert second.status_code == 200
    assert first.json()["id"] == second.json()["id"]


async def test_broker_outage_switch_delays_only_the_first_event(system: System) -> None:
    order = await system.place_order(broker_outage=2)
    await system.wait_status(order["id"], "confirmed", timeout=30)
    cid = order["id"].replace("-", "")
    failed = {r.event_type for r in system.traces.of(cid, "publish_failed")}
    assert failed == {"order.placed"}
    published = {r.event_type: r.data["waited_ms"] for r in system.traces.of(cid, "published")}
    assert published["order.placed"] >= 2000
    assert published["inventory.stock_reserved"] < 1500
