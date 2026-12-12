from typing import Literal

from pydantic import Field, SecretStr, field_validator

from orderflow.shared.settings import Settings


class PaymentSettings(Settings):
    payment_provider: Literal["fake", "stripe"] = "fake"
    # Global failure switch of the fake provider (the demo uses per-order switches instead):
    # ok = approve, decline = reject every card, outage = provider unreachable (retries, DLQ).
    fake_payment_mode: Literal["ok", "decline", "outage"] = "ok"
    fake_latency_ms: int = Field(default=300, ge=0, le=10_000)
    stripe_api_key: SecretStr | None = None
    stripe_api_base: str = "https://api.stripe.com"

    @field_validator("stripe_api_key")
    @classmethod
    def _test_mode_only(cls, value: SecretStr | None) -> SecretStr | None:
        if (
            value is not None
            and value.get_secret_value()
            and not value.get_secret_value().startswith(("sk_test_", "rk_test_"))
        ):
            raise ValueError("only Stripe TEST keys (sk_test_/rk_test_) are accepted")
        return value
