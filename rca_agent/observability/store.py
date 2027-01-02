from abc import ABC, abstractmethod
import json
import logging
import os
import uuid

from rca_agent.config import settings

logger = logging.getLogger(__name__)

# Maps event_type values and folder names to canonical read categories
_CATEGORY_MAP = {
    "execution": "execution",
    "logs/execution": "execution",
    "schema": "schema",
    "schema_drift": "schema",
    "logs/schema": "schema",
    "anomaly": "anomalies",
    "anomalies": "anomalies",
    "logs/anomalies": "anomalies",
    "lineage": "lineage",
    "logs/lineage": "lineage",
    "validation": "validation",
    "logs/validation": "validation",
    "quarantine": "quarantine",
    "quarantine_record": "quarantine",
    "repair_attempt": "repairs",
    "repairs": "repairs",
    "repairs/successful": "repairs",
    "repairs/failed": "repairs",
}


def normalize_category(name: str | None) -> str:
    """Normalize a folder path or event_type to a canonical telemetry category."""
    if not name:
        return "execution"
    cleaned = str(name).strip().lower().replace("\\", "/").strip("/")
    return _CATEGORY_MAP.get(cleaned, cleaned.split("/")[-1])


def _matches_run_id(event: dict, run_id: str | None) -> bool:
    if not run_id:
        return True
    return event.get("run_id") == run_id or event.get("batch_id") == run_id


class TelemetryStore(ABC):
    """
    Storage abstraction separating telemetry generation from persistence.

    Local development uses LocalJsonTelemetryStore (preserving existing JSON
    directory layouts). Payload-driven runtimes such as aXet.flows SQL Query
    nodes can pass pre-fetched events through InMemoryTelemetryStore.
    """

    @abstractmethod
    def write_event(self, category: str, event: dict) -> str:
        """Persist a telemetry event and return a reference/identifier."""

    @abstractmethod
    def get_events(self, category: str, run_id: str | None = None) -> list[dict]:
        """Retrieve telemetry events for a category, optionally filtered by run_id."""


class LocalJsonTelemetryStore(TelemetryStore):
    """Persists telemetry as UUID-named JSON files matching the legacy layout."""

    def __init__(self, base_path: str | None = None):
        self._explicit_base_path = base_path

    @property
    def base_path(self) -> str:
        raw = self._explicit_base_path if self._explicit_base_path is not None else settings.logs_base_path
        return raw.replace("\\", "/")

    def _resolve_read_folder(self, category: str) -> str:
        cleaned = str(category).strip().replace("\\", "/").strip("/")
        if cleaned.startswith("logs/") or cleaned.startswith("repairs/") or cleaned.startswith("configs/") or cleaned == "quarantine":
            return os.path.join(self.base_path, cleaned).replace("\\", "/")
        canonical = normalize_category(cleaned)
        if canonical == "quarantine":
            return os.path.join(self.base_path, "quarantine").replace("\\", "/")
        if canonical == "repairs":
            return os.path.join(self.base_path, "repairs").replace("\\", "/")
        return os.path.join(self.base_path, "logs", canonical).replace("\\", "/")

    def write_event(self, category: str, event: dict) -> str:
        full_folder = os.path.join(self.base_path, category).replace("\\", "/")
        os.makedirs(full_folder, exist_ok=True)

        file_name = f"{uuid.uuid4()}.json"
        file_path = os.path.join(full_folder, file_name).replace("\\", "/")

        with open(file_path, "w", encoding="utf-8") as fh:
            json.dump(event, fh, indent=4, default=str)

        return file_path

    def get_events(self, category: str, run_id: str | None = None) -> list[dict]:
        folder_path = self._resolve_read_folder(category)
        artifacts: list[dict] = []

        if not os.path.exists(folder_path):
            return artifacts

        for file_name in os.listdir(folder_path):
            if not file_name.endswith(".json"):
                continue
            file_path = os.path.join(folder_path, file_name)
            try:
                with open(file_path, "r", encoding="utf-8") as fh:
                    event = json.load(fh)
                if isinstance(event, dict) and _matches_run_id(event, run_id):
                    artifacts.append(event)
            except Exception:
                logger.warning("Error loading local telemetry file")

        return artifacts


def _unpack_sql_row(row: dict) -> dict:
    """
    Normalize a SQL Query node row into an event dict.

    Supports both flat event rows (containing `event_type` directly) and
    envelope rows containing a `payload_json` column (JSON string or dict).
    """
    if not isinstance(row, dict):
        return {}
    raw_payload = row.get("payload_json")
    if raw_payload is None:
        event = dict(row)
    else:
        if isinstance(raw_payload, str):
            try:
                parsed = json.loads(raw_payload)
                event = dict(parsed) if isinstance(parsed, dict) else {}
            except Exception:
                event = {}
        elif isinstance(raw_payload, dict):
            event = dict(raw_payload)
        else:
            event = {}
        # Fill any correlation columns missing from payload_json
        for key in (
            "run_id",
            "batch_id",
            "stage_run_id",
            "artifact_id",
            "event_type",
            "pipeline_name",
            "stage_name",
            "status",
            "timestamp",
            "source_file",
        ):
            if key in row and row[key] is not None and event.get(key) is None:
                event[key] = row[key]

    # Ensure batch_id/run_id alias interoperability
    if event.get("run_id") and not event.get("batch_id"):
        event["batch_id"] = event["run_id"]
    elif event.get("batch_id") and not event.get("run_id"):
        event["run_id"] = event["batch_id"]
    return event


class InMemoryTelemetryStore(TelemetryStore):
    """In-memory store used for payload-injected agent runs (e.g. aXet SQL Query nodes) and tests."""

    def __init__(self, events: dict[str, list[dict]] | None = None):
        self._events: dict[str, list[dict]] = {}
        if events:
            for category, items in events.items():
                canonical = normalize_category(category)
                self._events.setdefault(canonical, []).extend(
                    _unpack_sql_row(item) for item in (items or []) if isinstance(item, dict)
                )

    @classmethod
    def from_payload(cls, payload: dict | list | None) -> "InMemoryTelemetryStore":
        """Build an InMemoryTelemetryStore from either a grouped dict or a flat list of event/SQL rows."""
        if payload is None:
            return cls({})
        if isinstance(payload, dict):
            return cls(payload)
        if isinstance(payload, list):
            grouped: dict[str, list[dict]] = {}
            for row in payload:
                if not isinstance(row, dict):
                    continue
                event = _unpack_sql_row(row)
                category = normalize_category(event.get("event_type"))
                grouped.setdefault(category, []).append(event)
            return cls(grouped)
        raise TypeError(f"Unsupported telemetry payload type: {type(payload).__name__}")

    def write_event(self, category: str, event: dict) -> str:
        canonical = normalize_category(category)
        stored = _unpack_sql_row(event)
        self._events.setdefault(canonical, []).append(stored)
        return f"memory://{canonical}/{len(self._events[canonical]) - 1}"

    def get_events(self, category: str, run_id: str | None = None) -> list[dict]:
        canonical = normalize_category(category)
        items = self._events.get(canonical, [])
        return [dict(item) for item in items if _matches_run_id(item, run_id)]


_default_store: TelemetryStore | None = None


def get_telemetry_store() -> TelemetryStore:
    """Return the active default TelemetryStore (LocalJsonTelemetryStore unless overridden)."""
    global _default_store
    if _default_store is None:
        return LocalJsonTelemetryStore()
    return _default_store


def set_telemetry_store(store: TelemetryStore | None) -> None:
    """Override or reset the default TelemetryStore used by telemetry writers."""
    global _default_store
    _default_store = store
