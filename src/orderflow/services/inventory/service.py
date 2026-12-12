from orderflow.services.inventory.api import router
from orderflow.services.inventory.handlers import HANDLERS, SERVICE
from orderflow.services.inventory.models import Base, messaging
from orderflow.services.inventory.seed import seed
from orderflow.shared.runtime import ServiceDefinition

DEFINITION = ServiceDefinition(
    name=SERVICE,
    metadata=Base.metadata,
    tables=messaging,
    handlers=HANDLERS,
    routers=[router],
    seed=seed,
)
