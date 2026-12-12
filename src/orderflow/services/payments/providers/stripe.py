"""Stripe PaymentIntents over plain HTTPS (no SDK), TEST mode only.

A confirmed PaymentIntent with a Stripe test card: ``pm_card_visa`` succeeds,
``pm_card_chargeDeclined`` is declined (used by the demo's "payment failure" switch). The order id
is the ``Idempotency-Key``, so a retried charge never bills twice.
"""

import httpx

from orderflow.services.payments.providers.base import (
    ChargeDeclined,
    ChargeRequest,
    ChargeResult,
    ProviderUnavailable,
)


class StripeProvider:
    name = "stripe"

    def __init__(
        self,
        api_key: str,
        *,
        base_url: str = "https://api.stripe.com",
        client: httpx.AsyncClient | None = None,
    ) -> None:
        if not api_key.startswith(("sk_test_", "rk_test_")):
            raise ValueError("StripeProvider accepts TEST keys only")
        self._client = client or httpx.AsyncClient(base_url=base_url, timeout=10)
        self._api_key = api_key

    async def charge(self, request: ChargeRequest) -> ChargeResult:
        form = {
            "amount": str(request.amount_minor),
            "currency": request.currency.lower(),
            "payment_method": "pm_card_chargeDeclined"
            if request.simulate_decline
            else "pm_card_visa",
            "confirm": "true",
            "automatic_payment_methods[enabled]": "true",
            "automatic_payment_methods[allow_redirects]": "never",
            "metadata[order_id]": str(request.order_id),
            "description": f"OrderFlow demo order {request.order_id}",
        }
        try:
            response = await self._client.post(
                "/v1/payment_intents",
                data=form,
                headers={"Idempotency-Key": request.idempotency_key},
                auth=(self._api_key, ""),
            )
        except httpx.HTTPError as exc:
            raise ProviderUnavailable(f"stripe unreachable: {exc!r}") from exc
        if response.status_code >= 500 or response.status_code == 429:
            raise ProviderUnavailable(f"stripe HTTP {response.status_code}")
        data = response.json()
        if response.status_code == 402 or data.get("error", {}).get("type") == "card_error":
            error = data.get("error", {})
            raise ChargeDeclined(error.get("decline_code") or error.get("code") or "card_declined")
        if response.status_code >= 400:
            # A request we built wrong will not fix itself: surface it (retries, then DLQ).
            raise ProviderUnavailable(f"stripe HTTP {response.status_code}: {data.get('error')}")
        if data.get("status") != "succeeded":
            raise ChargeDeclined(f"payment intent status {data.get('status')}")
        return ChargeResult(provider_ref=str(data["id"]))

    async def aclose(self) -> None:
        await self._client.aclose()
