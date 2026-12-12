from orderflow.services.notifications.api import router
from orderflow.services.notifications.handlers import HANDLERS, SERVICE
from orderflow.services.notifications.models import Base, messaging
from orderflow.shared.runtime import ServiceDefinition

DEFINITION = ServiceDefinition(
    name=SERVICE, metadata=Base.metadata, tables=messaging, handlers=HANDLERS, routers=[router]
)
