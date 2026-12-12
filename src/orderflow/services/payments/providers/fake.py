"""In-process provider for the demo and tests, with failure switches."""

import asyncio
import hashlib

from orderflow.services.payments.providers.base import (
    ChargeDeclined,
    ChargeRequest,
    ChargeResult,
    ProviderUnavailable,
)
from orderflow.shared import context

TRANSIENT_FAILURES = 2  # "transient" switch: the first two attempts time out


class FakeProvider:
    name = "fake"

    def __init__(self, mode: str = "ok", latency_ms: int = 300) -> None:
        self.mode = mode
        self.latency = latency_ms / 1000

    async def charge(self, request: ChargeRequest) -> ChargeResult:
        await asyncio.sleep(self.latency)
        if self.mode == "outage":
            raise ProviderUnavailable("fake provider: outage switch is on")
        if (
            context.sim("payment") == "transient"
            and context.delivery_attempt() < TRANSIENT_FAILURES
        ):
            raise ProviderUnavailable(
                f"fake provider: timeout (attempt {context.delivery_attempt() + 1}, demo)"
            )
        if self.mode == "decline" or request.simulate_decline:
            raise ChargeDeclined("karta odrzucona (insufficient_funds)")
        ref = hashlib.sha256(request.idempotency_key.encode()).hexdigest()[:16]
        return ChargeResult(provider_ref=f"fake_{ref}")
