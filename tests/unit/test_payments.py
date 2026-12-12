from uuid import uuid4

import httpx
import pytest
import respx
from pydantic import SecretStr, ValidationError

from orderflow.services.payments.providers import (
    ChargeDeclined,
    ChargeRequest,
    ProviderUnavailable,
    build_provider,
)
from orderflow.services.payments.providers.fake import FakeProvider
from orderflow.services.payments.providers.stripe import StripeProvider
from orderflow.services.payments.settings import PaymentSettings
from orderflow.shared import context


def request(decline: bool = False) -> ChargeRequest:
    order_id = uuid4()
    return ChargeRequest(
        order_id=order_id,
        amount_minor=12345,
        currency="PLN",
        idempotency_key=f"order-{order_id}",
        simulate_decline=decline,
    )


async def test_fake_approves_with_stable_reference() -> None:
    provider = FakeProvider(latency_ms=0)
    req = request()
    first = await provider.charge(req)
    assert first.provider_ref.startswith("fake_")
    assert (await provider.charge(req)).provider_ref == first.provider_ref  # idempotent


async def test_fake_declines_on_switch() -> None:
    with pytest.raises(ChargeDeclined):
        await FakeProvider(latency_ms=0).charge(request(decline=True))
    with pytest.raises(ChargeDeclined):
        await FakeProvider("decline", latency_ms=0).charge(request())


async def test_fake_outage_and_transient() -> None:
    with pytest.raises(ProviderUnavailable):
        await FakeProvider("outage", latency_ms=0).charge(request())
    provider = FakeProvider(latency_ms=0)
    for attempt, fails in ((0, True), (1, True), (2, False)):
        with context.bound(
            correlation="c", sim_headers={"x-sim-payment": "transient"}, attempt=attempt
        ):
            if fails:
                with pytest.raises(ProviderUnavailable):
                    await provider.charge(request())
            else:
                await provider.charge(request())


def test_stripe_live_keys_are_rejected() -> None:
    with pytest.raises(ValueError, match="TEST"):
        StripeProvider("sk_live_abc")
    with pytest.raises(ValidationError):
        PaymentSettings(stripe_api_key=SecretStr("sk_live_abc"))


def test_factory_falls_back_to_fake_without_key() -> None:
    assert build_provider(PaymentSettings(payment_provider="stripe")).name == "fake"
    stripe = build_provider(
        PaymentSettings(payment_provider="stripe", stripe_api_key=SecretStr("sk_test_x"))
    )
    assert stripe.name == "stripe"


@respx.mock
async def test_stripe_success_sends_idempotency_key() -> None:
    route = respx.post("https://api.stripe.com/v1/payment_intents").mock(
        return_value=httpx.Response(200, json={"id": "pi_123", "status": "succeeded"})
    )
    req = request()
    result = await StripeProvider("sk_test_x").charge(req)
    assert result.provider_ref == "pi_123"
    sent = route.calls.last.request
    assert sent.headers["Idempotency-Key"] == req.idempotency_key
    assert b"payment_method=pm_card_visa" in sent.content
    assert b"amount=12345" in sent.content


@respx.mock
async def test_stripe_decline_and_outage() -> None:
    respx.post("https://api.stripe.com/v1/payment_intents").mock(
        side_effect=[
            httpx.Response(
                402, json={"error": {"type": "card_error", "decline_code": "generic_decline"}}
            ),
            httpx.Response(503, json={}),
            httpx.ConnectError("down"),
        ]
    )
    provider = StripeProvider("sk_test_x")
    with pytest.raises(ChargeDeclined, match="generic_decline"):
        await provider.charge(request(decline=True))
    with pytest.raises(ProviderUnavailable):
        await provider.charge(request())
    with pytest.raises(ProviderUnavailable):
        await provider.charge(request())
