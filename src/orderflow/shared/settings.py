"""Settings from environment variables (prefix ``ORDERFLOW_``). One process = one service."""

from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ORDERFLOW_", env_file=".env", extra="ignore", env_nested_delimiter="__"
    )

    environment: Literal["local", "test", "production"] = "local"
    # Each service gets its own database (and its own role in production).
    database_url: str = "postgresql+asyncpg://orderflow:orderflow@localhost:5435/orderflow"
    rabbitmq_url: SecretStr = SecretStr("amqp://guest:guest@localhost:5673/")

    log_json: bool = True
    log_level: str = "INFO"
    # Prometheus metrics on a separate port, never exposed through the Ingress (0 = off).
    metrics_port: int = 0

    relay_poll_interval: float = Field(default=0.2, gt=0)
    # LISTEN/NOTIFY wake-up; the table is then polled only every relay_idle_interval seconds.
    relay_listen: bool = True
    relay_idle_interval: float = Field(default=5.0, gt=0)
    relay_batch_size: int = Field(default=100, ge=1)
    relay_max_backoff: float = Field(default=10.0, gt=0)
    publish_timeout: float = Field(default=5.0, gt=0)
    # Delays of the retry queues (ms): one attempt per entry, then the dead-letter queue.
    retry_delays_ms: list[int] = Field(default_factory=lambda: [1000, 4000, 10000])
    consumer_prefetch: int = Field(default=16, ge=1)
    # Simulated "slow service" delay (demo switch), seconds.
    slow_service_delay: float = 4.0

    # Bearer token for /internal/* (nightly demo reset). None = endpoints disabled.
    admin_token: SecretStr | None = None
