from orderflow.services.inventory.models import Base
from orderflow.shared.migrations import run_env

run_env(Base.metadata)
