"""Service name -> definition and settings class (used by the CLI and the ASGI entry points)."""

from orderflow.shared.runtime import ServiceDefinition
from orderflow.shared.settings import Settings

SERVICES = ("orders", "inventory", "payments", "notifications")


def load(name: str) -> tuple[ServiceDefinition, Settings]:
    if name == "orders":
        from orderflow.services.orders.service import DEFINITION as orders

        return orders, Settings()
    if name == "inventory":
        from orderflow.services.inventory.service import DEFINITION as inventory

        return inventory, Settings()
    if name == "payments":
        from orderflow.services.payments.service import definition
        from orderflow.services.payments.settings import PaymentSettings

        settings = PaymentSettings()
        return definition(settings), settings
    if name == "notifications":
        from orderflow.services.notifications.service import DEFINITION as notifications

        return notifications, Settings()
    raise ValueError(f"unknown service {name!r} (one of {', '.join(SERVICES)})")
