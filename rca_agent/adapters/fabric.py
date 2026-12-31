from rca_agent.adapters.base import BasePlatformAdapter


class FabricAdapter(BasePlatformAdapter):
    """
    Placeholder adapter for future Microsoft Fabric integration.

    Planned REST / OneLake mappings:
      - load_events()      -> OneLake Files API (abfss://) or Lakehouse SQL Analytics Endpoint
      - get_source_code()  -> Fabric Notebook getDefinition REST API
      - trigger_pipeline() -> Fabric Job Scheduler API
                              POST /v1/workspaces/{workspaceId}/items/{itemId}/jobs/instances?jobType=RunNotebook
    """

    @property
    def name(self) -> str:
        return "fabric"

    def load_events(self, folder_name: str) -> list[dict]:
        raise NotImplementedError(
            "Microsoft Fabric adapter is planned for future integration. "
            "Set environment to 'local' or 'databricks'."
        )

    def get_source_code(
        self,
        source_file: str | None,
        pipeline_name: str | None = None,
    ) -> str | None:
        raise NotImplementedError(
            "Microsoft Fabric notebook source retrieval is planned for future integration. "
            "Set environment to 'local' or 'databricks'."
        )

    def trigger_pipeline(
        self,
        pipeline_name: str,
        batch_id: str | None = None,
    ) -> dict:
        raise NotImplementedError(
            "Microsoft Fabric job triggering is planned for future integration. "
            "Set environment to 'local' or 'databricks'."
        )
