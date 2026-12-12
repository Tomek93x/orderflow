"""Payment provider interface. Two kinds of failure matter to the saga:

* :class:`ChargeDeclined`: a business answer (card declined). Final: ``payment.failed`` and
  compensation follow.
* :class:`ProviderUnavailable`: a technical problem (timeout, 5xx). Not an answer at all: the
  consumer retries with backoff; the idempotency key makes a repeated charge safe.
"""

from dataclasses import dataclass
from typing import Protocol
from uuid import UUID


@dataclass(frozen=True)
class ChargeRequest:
    order_id: UUID
    amount_minor: int
    currency: str
    idempotency_key: str
    # Demo switch for providers that can simulate a declined card.
    simulate_decline: bool = False


@dataclass(frozen=True)
class ChargeResult:
    provider_ref: str


class ChargeDeclined(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class ProviderUnavailable(Exception):
    pass


class PaymentProvider(Protocol):
    name: str

    async def charge(self, request: ChargeRequest) -> ChargeResult: ...
