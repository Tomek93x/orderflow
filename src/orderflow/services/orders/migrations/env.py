from orderflow.services.orders.models import Base
from orderflow.shared.migrations import run_env

run_env(Base.metadata)
