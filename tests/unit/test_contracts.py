from uuid import uuid4

import pytest
from pydantic import ValidationError

from orderflow.contracts import (
    EventEnvelope,
    LineItem,
    OrderPlaced,
    OrderPlacedV1,
    UnknownEventError,
    all_versions,
    latest,
    parse_event,
)
from orderflow.contracts.schemas import SCHEMA_DIR, render_schemas

ITEM = {"sku": "KB-75", "name": "Klawiatura", "quantity": 2, "unit_price_minor": 44900}


def envelope(event_type: str, version: int, payload: dict[str, object]) -> EventEnvelope:
    return EventEnvelope(
        event_type=event_type,
        version=version,
        producer="test",
        correlation_id="c1",
        payload=payload,
    )


def test_latest_order_placed_is_v2() -> None:
    assert latest("order.placed") is OrderPlaced
    assert OrderPlaced.version == 2


def test_v1_payload_is_upcast_to_v2() -> None:
    order_id = uuid4()
    v1 = OrderPlacedV1(
        order_id=order_id,
        customer_id="demo-1",
        items=[LineItem.model_validate(ITEM)],
        total_minor=89800,
        currency="PLN",
    )
    event = parse_event(envelope("order.placed", 1, v1.model_dump(mode="json")))
    assert isinstance(event, OrderPlaced)
    assert event.order_id == order_id
    assert event.customer_email is None


def test_v2_payload_parses_directly() -> None:
    payload = {
        "order_id": str(uuid4()),
        "customer_id": "demo-1",
        "customer_email": "a@b.pl",
        "items": [ITEM],
        "total_minor": 89800,
        "currency": "PLN",
    }
    event = parse_event(envelope("order.placed", 2, payload))
    assert isinstance(event, OrderPlaced)
    assert event.customer_email == "a@b.pl"


def test_unknown_type_and_version_are_rejected() -> None:
    with pytest.raises(UnknownEventError):
        parse_event(envelope("order.teleported", 1, {}))
    with pytest.raises(UnknownEventError):
        parse_event(envelope("order.placed", 9, {}))


def test_payload_is_validated() -> None:
    with pytest.raises(ValidationError):
        parse_event(envelope("order.confirmed", 1, {"order_id": "not-a-uuid"}))
    with pytest.raises(ValidationError):  # extra fields are a contract violation
        parse_event(envelope("order.confirmed", 1, {"order_id": str(uuid4()), "x": 1}))


def test_envelope_round_trip() -> None:
    env = envelope("order.confirmed", 1, {"order_id": str(uuid4())})
    assert EventEnvelope.model_validate_json(env.model_dump_json()) == env


def test_every_event_type_has_contiguous_versions() -> None:
    by_type: dict[str, list[int]] = {}
    for cls in all_versions():
        by_type.setdefault(cls.event_type, []).append(cls.version)
    for versions in by_type.values():
        assert sorted(versions) == list(range(1, len(versions) + 1))


def test_schema_snapshot_is_up_to_date() -> None:
    """Released schemas must not change: add a new version instead (orderflow export-schemas)."""
    rendered = render_schemas()
    on_disk = {p.name: p.read_text(encoding="utf-8") for p in SCHEMA_DIR.glob("*.json")}
    assert set(rendered) == set(on_disk), "run: orderflow export-schemas"
    for name, text in rendered.items():
        assert on_disk[name] == text, f"schema {name} changed: add a new version instead"
