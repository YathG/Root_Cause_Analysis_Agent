import logging
import os
import uuid

from rca_agent.adapters.base import BasePlatformAdapter
from rca_agent.observability.store import LocalJsonTelemetryStore

logger = logging.getLogger(__name__)


class LocalAdapter(BasePlatformAdapter):
    """Reads telemetry logs and source files from the local workspace."""

    def __init__(self, store: LocalJsonTelemetryStore | None = None):
        self._store = store or LocalJsonTelemetryStore()

    @property
    def name(self) -> str:
        return "local"

    def load_events(self, folder_name: str) -> list[dict]:
        return self._store.get_events(folder_name)

    def _fallback_source_path(self, pipeline_name: str | None) -> str | None:
        if not pipeline_name:
            return None
        lower = pipeline_name.lower()
        stage = None
        for candidate in ("bronze", "silver", "gold"):
            if lower.startswith(f"{candidate}_"):
                stage = candidate
                break
        if not stage:
            return None
        group = "ecommerce_fact" if ("order_items" in lower or "fact" in lower) else "ecommerce_dim"
        candidate_path = os.path.join("rca_agent", "pipelines", group, f"{stage}.py")
        if os.path.exists(candidate_path):
            return candidate_path
        return None

    def get_source_code(
        self,
        source_file: str | None,
        pipeline_name: str | None = None,
    ) -> str | None:
        path = source_file if (source_file and os.path.exists(source_file)) else None
        if not path:
            path = self._fallback_source_path(pipeline_name)
        if not path:
            return None
        try:
            with open(path, "r", encoding="utf-8") as fh:
                return self.format_numbered_code(fh.read())
        except Exception:
            logger.warning("Error reading local source file")
            return None

    def trigger_pipeline(
        self,
        pipeline_name: str,
        batch_id: str | None = None,
    ) -> dict:
        from rca_agent.pipelines import get_pipeline
        from rca_agent.utils import get_spark_session

        run_batch_id = batch_id or str(uuid.uuid4())
        spark = get_spark_session()
        pipeline = get_pipeline(pipeline_name)
        stage_runs = pipeline.run_all(spark, run_batch_id)
        return {
            "platform": self.name,
            "pipeline_name": pipeline_name,
            "batch_id": run_batch_id,
            "stage_runs": stage_runs,
        }
