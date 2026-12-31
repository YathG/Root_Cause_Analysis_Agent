from rca_agent.adapters.base import BasePlatformAdapter
from rca_agent.adapters.databricks import DatabricksAdapter
from rca_agent.adapters.fabric import FabricAdapter
from rca_agent.adapters.local import LocalAdapter
from rca_agent.config import settings


def get_adapter(environment: str | None = None) -> BasePlatformAdapter:
    """Factory returning the platform adapter for the active (or specified) environment."""
    env = (environment or settings.environment).lower()
    if env == "local":
        return LocalAdapter()
    if env == "databricks":
        return DatabricksAdapter()
    if env == "fabric":
        return FabricAdapter()
    raise ValueError(
        f"Unsupported environment adapter: '{env}'. Expected 'local', 'databricks', or 'fabric'."
    )


__all__ = [
    "BasePlatformAdapter",
    "LocalAdapter",
    "DatabricksAdapter",
    "FabricAdapter",
    "get_adapter",
]
