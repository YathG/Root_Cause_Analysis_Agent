from .store import (
    TelemetryStore,
    LocalJsonTelemetryStore,
    InMemoryTelemetryStore,
    get_telemetry_store,
    set_telemetry_store,
)
from .telemetry import (
    log_execution_event,
    log_schema_event,
    log_validation_event,
    log_lineage_event,
    log_anomaly_event,
    quarantine_record,
)

# Lazy-load PySpark wrappers so importing rca_agent.observability or telemetry
# inside lightweight runtimes (e.g. aXet Python Agent) does not require PySpark.
_WRAPPER_EXPORTS = {
    "run_bronze_pipeline_with_observability",
    "run_silver_pipeline_with_observability",
    "run_gold_pipeline_with_observability",
}


def __getattr__(name: str):
    if name in _WRAPPER_EXPORTS:
        from . import wrappers

        return getattr(wrappers, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "TelemetryStore",
    "LocalJsonTelemetryStore",
    "InMemoryTelemetryStore",
    "get_telemetry_store",
    "set_telemetry_store",
    "log_execution_event",
    "log_schema_event",
    "log_validation_event",
    "log_lineage_event",
    "log_anomaly_event",
    "quarantine_record",
    "run_bronze_pipeline_with_observability",
    "run_silver_pipeline_with_observability",
    "run_gold_pipeline_with_observability",
]
