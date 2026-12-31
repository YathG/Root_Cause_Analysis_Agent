import base64
import json
import os
import urllib.error
import urllib.parse
import urllib.request
import uuid

from rca_agent.adapters.base import BasePlatformAdapter
from rca_agent.config import settings


class DatabricksAdapter(BasePlatformAdapter):
    """
    Platform adapter for Databricks.

    - When running inside a Databricks cluster with direct path access, reads JSON
      telemetry directly from `settings.logs_base_path`.
    - When running remotely (laptop / Streamlit Cloud), uses Databricks REST APIs
      with `DATABRICKS_HOST` and `DATABRICKS_TOKEN` (Python stdlib only):
        * Unity Catalog Volumes (`/Volumes/...`): Files API (`/api/2.0/fs/...`)
        * Workspace paths (`/Workspace/...`): Workspace API (`/api/2.0/workspace/...`)
        * Pipeline runs: Jobs API (`POST /api/2.1/jobs/run-now`)
    """

    @property
    def name(self) -> str:
        return "databricks"

    def _require_credentials(self) -> tuple[str, str]:
        host = (settings.databricks_host or "").rstrip("/")
        token = settings.databricks_token or ""
        if not host or not token:
            raise ValueError(
                "DATABRICKS_HOST and DATABRICKS_TOKEN must be set to use "
                "DatabricksAdapter remotely. Configure them in .env or Streamlit Secrets."
            )
        return host, token

    def _api_request(
        self,
        method: str,
        endpoint: str,
        params: dict | None = None,
        payload: dict | None = None,
        raw_response: bool = False,
    ):
        host, token = self._require_credentials()
        url = f"{host}{endpoint}"
        if params:
            url = f"{url}?{urllib.parse.urlencode(params)}"

        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(url, data=data, headers=headers, method=method)

        with urllib.request.urlopen(req, timeout=30) as resp:
            body = resp.read().decode("utf-8")
            return body if raw_response else json.loads(body)

    def _load_local_dir(self, folder_path: str) -> list[dict]:
        artifacts: list[dict] = []
        for file_name in os.listdir(folder_path):
            if not file_name.endswith(".json"):
                continue
            full_path = os.path.join(folder_path, file_name)
            try:
                with open(full_path, "r", encoding="utf-8") as fh:
                    artifacts.append(json.load(fh))
            except Exception as exc:
                print(f"[DatabricksAdapter] Error loading {file_name}: {exc}")
        return artifacts

    def _load_from_volume(self, folder_path: str) -> list[dict]:
        encoded_dir = urllib.parse.quote(folder_path, safe="/")
        listing = self._api_request("GET", f"/api/2.0/fs/directories{encoded_dir}")
        entries = listing.get("contents") or []
        artifacts: list[dict] = []

        for entry in entries:
            path = entry.get("path", "")
            if not path.endswith(".json"):
                continue
            try:
                encoded_file = urllib.parse.quote(path, safe="/")
                raw = self._api_request("GET", f"/api/2.0/fs/files{encoded_file}", raw_response=True)
                artifacts.append(json.loads(raw))
            except Exception as exc:
                print(f"[DatabricksAdapter] Error downloading {path}: {exc}")

        return artifacts

    def _load_from_workspace(self, folder_path: str) -> list[dict]:
        listing = self._api_request("GET", "/api/2.0/workspace/list", params={"path": folder_path})
        objects = listing.get("objects") or []
        artifacts: list[dict] = []

        for obj in objects:
            path = obj.get("path", "")
            if obj.get("object_type") != "FILE" or not path.endswith(".json"):
                continue
            try:
                exported = self._api_request(
                    "GET",
                    "/api/2.0/workspace/export",
                    params={"path": path, "format": "AUTO"},
                )
                content = base64.b64decode(exported.get("content", "")).decode("utf-8")
                artifacts.append(json.loads(content))
            except Exception as exc:
                print(f"[DatabricksAdapter] Error exporting {path}: {exc}")

        return artifacts

    def load_events(self, folder_name: str) -> list[dict]:
        folder_path = f"{settings.logs_base_path.rstrip('/')}/logs/{folder_name}"

        # Fast path when running directly inside a Databricks cluster/notebook
        if os.path.isdir(folder_path):
            return self._load_local_dir(folder_path)

        try:
            if folder_path.startswith("/Volumes/"):
                return self._load_from_volume(folder_path)
            return self._load_from_workspace(folder_path)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return []
            raise

    def get_source_code(
        self,
        source_file: str | None,
        pipeline_name: str | None = None,
    ) -> str | None:
        # 1. Prefer local repo copy if synced (e.g. Databricks Repos / local dev)
        if source_file and os.path.exists(source_file):
            try:
                with open(source_file, "r", encoding="utf-8") as fh:
                    return self.format_numbered_code(fh.read())
            except Exception as exc:
                print(f"[DatabricksAdapter] Error reading local source {source_file}: {exc}")

        # 2. Remote fallback via Databricks Workspace Export API
        if source_file and source_file.startswith("/Workspace/"):
            try:
                exported = self._api_request(
                    "GET",
                    "/api/2.0/workspace/export",
                    params={"path": source_file, "format": "SOURCE"},
                )
                code = base64.b64decode(exported.get("content", "")).decode("utf-8")
                return self.format_numbered_code(code)
            except Exception as exc:
                print(f"[DatabricksAdapter] Error exporting source {source_file}: {exc}")

        return None

    def trigger_pipeline(
        self,
        pipeline_name: str,
        batch_id: str | None = None,
    ) -> dict:
        job_id = settings.databricks_job_id
        if not job_id:
            raise ValueError(
                "DATABRICKS_JOB_ID is not configured. Set it in .env or Streamlit Secrets "
                "to trigger Databricks jobs remotely."
            )

        run_batch_id = batch_id or str(uuid.uuid4())
        payload = {
            "job_id": int(job_id),
            "python_params": ["--pipeline", pipeline_name, "--batch-id", run_batch_id],
        }
        result = self._api_request("POST", "/api/2.1/jobs/run-now", payload=payload)
        return {
            "platform": self.name,
            "pipeline_name": pipeline_name,
            "batch_id": run_batch_id,
            "run_id": result.get("run_id"),
        }
