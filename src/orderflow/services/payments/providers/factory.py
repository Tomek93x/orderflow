import logging

from orderflow.services.payments.providers.base import PaymentProvider
from orderflow.services.payments.providers.fake import FakeProvider
from orderflow.services.payments.providers.stripe import StripeProvider
from orderflow.services.payments.settings import PaymentSettings

log = logging.getLogger(__name__)


def build_provider(settings: PaymentSettings) -> PaymentProvider:
    key = settings.stripe_api_key.get_secret_value() if settings.stripe_api_key else ""
    if settings.payment_provider == "stripe":
        if key:
            return StripeProvider(key, base_url=settings.stripe_api_base)
        log.warning("ORDERFLOW_PAYMENT_PROVIDER=stripe without a key: using the fake provider")
    return FakeProvider(settings.fake_payment_mode, settings.fake_latency_ms)
