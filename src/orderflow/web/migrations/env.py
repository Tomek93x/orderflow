from orderflow.shared.migrations import run_env
from orderflow.web.models import Base

run_env(Base.metadata)
