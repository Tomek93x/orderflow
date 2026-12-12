from uuid import uuid4

from orderflow.contracts import TraceRecord, all_versions
from orderflow.services.inventory.handlers import HANDLERS as INVENTORY
from orderflow.services.notifications.handlers import HANDLERS as NOTIFICATIONS
from orderflow.services.orders.handlers import HANDLERS as ORDERS
from orderflow.services.payments.handlers import build_handlers
from orderflow.services.payments.providers.fake import FakeProvider
from orderflow.web.ratelimit import ConcurrencyLimiter, RateLimiter
from orderflow.web.routes import pln
from orderflow.web.timeline import CONSUMERS, EVENT_LABELS, Hub, present_record, sanitize


def test_consumer_map_matches_the_services() -> None:
    handlers = {
        "orders": ORDERS,
        "inventory": INVENTORY,
        "payments": build_handlers(FakeProvider()),
        "notifications": NOTIFICATIONS,
    }
    event_types = {cls.event_type for cls in all_versions()}
    assert set(CONSUMERS) == event_types == set(EVENT_LABELS)
    for event_type, consumers in CONSUMERS.items():
        actual = {name for name, h in handlers.items() if event_type in h}
        assert set(consumers) == actual, event_type


def test_rate_limiter_window() -> None:
    limiter = RateLimiter(2, 60)
    assert limiter.hit("a") and limiter.hit("a")
    assert not limiter.hit("a")
    assert limiter.retry_after("a") > 0
    assert limiter.hit("b")


def test_concurrency_limiter() -> None:
    limiter = ConcurrencyLimiter(1)
    assert limiter.acquire("ip")
    assert not limiter.acquire("ip")
    limiter.release("ip")
    assert limiter.acquire("ip")


def test_trace_is_sanitized_for_the_browser() -> None:
    record = TraceRecord(
        service="orders",
        kind="published",
        correlation_id="c",
        event_id=uuid4(),
        event_type="order.placed",
        data={"payload": {"customer_email": "x@y.pl", "customer_id": "demo-1", "total_minor": 5}},
    )
    item = present_record(record)
    assert item["label"] == "Zamówienie złożone"
    assert item["consumers"] == ["inventory", "payments", "notifications"]
    assert "payload" not in item["data"]
    assert sanitize(record.data) == {"payload": {"total_minor": 5}}


async def test_hub_fans_out_and_skips_full_queues() -> None:
    hub = Hub()
    q = hub.subscribe()
    hub.publish({"id": "1"})
    assert q.get_nowait() == {"id": "1"}
    hub.unsubscribe(q)
    hub.publish({"id": "2"})
    assert q.empty()


def test_pln() -> None:
    assert pln(189900) == "1\u00a0899,00\u00a0zł"
    assert pln(5) == "0,05\u00a0zł"
