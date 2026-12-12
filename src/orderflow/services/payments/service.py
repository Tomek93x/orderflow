from orderflow.services.payments.api import router
from orderflow.services.payments.handlers import SERVICE, build_handlers
from orderflow.services.payments.models import Base, messaging
from orderflow.services.payments.providers import PaymentProvider, build_provider
from orderflow.services.payments.settings import PaymentSettings
from orderflow.shared.runtime import ServiceDefinition


def definition(
    settings: PaymentSettings, provider: PaymentProvider | None = None
) -> ServiceDefinition:
    return ServiceDefinition(
        name=SERVICE,
        metadata=Base.metadata,
        tables=messaging,
        handlers=build_handlers(provider or build_provider(settings)),
        routers=[router],
    )
