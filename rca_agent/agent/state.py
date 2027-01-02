from typing import TypedDict

class PipelineState(TypedDict, total=False):
    """
    Represents the state of the Root Cause Analysis (RCA) pipeline investigation.
    """
    # Optional target run identifier (aliases batch_id) to scope telemetry lookups
    run_id: str | None

    # Optional pre-fetched telemetry payload (e.g. from aXet SQL Query nodes).
    # Accepts either a grouped dict by category or a flat list of event/SQL rows.
    telemetry_events: dict | list | None

    # Incident metadata (e.g. details of the failed stage run or anomalous KPI)
    incident: dict

    # 'failure', 'anomaly', or 'none'
    incident_type: str

    # The stage run ID currently being investigated
    current_stage_run_id: str

    # Lineage record for the current stage run
    current_lineage: dict

    # Queue of upstream lineage paths yet to be searched
    lineage_queue: list

    # Accumulated stage run context/logs collected as evidence
    evidence: list

    # Visited stage run IDs (to prevent infinite loops in cyclic graphs)
    visited_stage_runs: list

    # Whether the LLM investigator decides to continue searching upstream
    continue_search: bool

    # Final diagnosis text or intermediate decision JSON returned by the LLM
    diagnosis: str

    # Parsed structured JSON from Agent 1 (Detective)
    root_cause_report: dict

    # Proposed code/data fix from Agent 2 (Remediation)
    fix_proposal: dict

    # Grounding, blast radius, confidence & risk gate from Agent 3 (Verifier)
    verification: dict

    # Tracks whether LLM calls ran in 'live' or 'mock' mode
    llm_mode: str
