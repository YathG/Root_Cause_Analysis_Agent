import json
import os
import uuid

from rca_agent.adapters.base import BasePlatformAdapter
from rca_agent.config import settings


class LocalAdapter(BasePlatformAdapter):
    """Reads telemetry logs and source files from the local workspace."""

    @property
    def name(self) -> str:
        return "local"

    def _get_logs_dir(self) -> str:
        return os.path.join(settings.logs_base_path, "logs").replace("\\", "/")

    def load_events(self, folder_name: str) -> list[dict]:
        folder_path = os.path.join(self._get_logs_dir(), folder_name).replace("\\", "/")
        artifacts: list[dict] = []

        if not os.path.exists(folder_path):
            return artifacts

        for file_name in os.listdir(folder_path):
            if not file_name.endswith(".json"):
                continue
            file_path = os.path.join(folder_path, file_name)
            try:
                with open(file_path, "r", encoding="utf-8") as fh:
                    artifacts.append(json.load(fh))
            except Exception as exc:
                print(f"[LocalAdapter] Error loading {file_name}: {exc}")

        return artifacts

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
        except Exception as exc:
            print(f"[LocalAdapter] Error reading source file {path}: {exc}")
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
