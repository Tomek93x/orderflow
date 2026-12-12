from pydantic import Field, SecretStr

from orderflow.shared.settings import Settings


class WebSettings(Settings):
    orders_url: str = "http://localhost:8001"
    inventory_url: str = "http://localhost:8002"
    payments_url: str = "http://localhost:8003"
    notifications_url: str = "http://localhost:8004"
    # Used by `orderflow reset-demo` to reset the web's own timeline.
    self_url: str = "http://localhost:8000"
    session_secret: SecretStr = SecretStr("dev-only-change-me")
    cookie_secure: bool = False
    trace_queue: str = "web.trace"

    # Guest limits (per client IP, sliding window).
    rate_window_seconds: int = Field(default=600, ge=1)
    rate_orders: int = Field(default=12, ge=1)
    rate_demo_accounts: int = Field(default=6, ge=1)
    rate_streams: int = Field(default=8, ge=1)  # open SSE connections per IP
    timeline_retention_hours: int = 72

    def service_urls(self) -> dict[str, str]:
        return {
            "orders": self.orders_url,
            "inventory": self.inventory_url,
            "payments": self.payments_url,
            "notifications": self.notifications_url,
        }
