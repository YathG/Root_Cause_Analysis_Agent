from abc import ABC, abstractmethod


class BasePlatformAdapter(ABC):
    """
    Common interface decoupling the 3-agent RCA engine from where telemetry
    logs, source code, and pipeline jobs live (Local, Databricks, MS Fabric).
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """Short identifier for this platform adapter (e.g. 'local', 'databricks')."""

    @abstractmethod
    def load_events(self, folder_name: str) -> list[dict]:
        """Load JSON telemetry events from one category folder:
        'execution', 'schema', 'anomalies', or 'lineage'.
        """

    @abstractmethod
    def get_source_code(
        self,
        source_file: str | None,
        pipeline_name: str | None = None,
    ) -> str | None:
        """Return line-numbered source code for the failing pipeline/notebook."""

    def trigger_pipeline(
        self,
        pipeline_name: str,
        batch_id: str | None = None,
    ) -> dict:
        """Optional: trigger a pipeline run on the target platform."""
        raise NotImplementedError(
            f"trigger_pipeline is not supported by '{self.name}' adapter."
        )

    @staticmethod
    def format_numbered_code(code: str, max_lines: int = 300) -> str:
        """Prefix lines with 1-based line numbers so the Remediation Agent cites exact lines."""
        lines = code.splitlines()[:max_lines]
        return "\n".join(f"{idx}: {line}" for idx, line in enumerate(lines, start=1))
