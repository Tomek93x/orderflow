from orderflow.services.orders.api import router
from orderflow.services.orders.handlers import HANDLERS, SERVICE
from orderflow.services.orders.models import Base, messaging
from orderflow.shared.runtime import ServiceDefinition

DEFINITION = ServiceDefinition(
    name=SERVICE, metadata=Base.metadata, tables=messaging, handlers=HANDLERS, routers=[router]
)
