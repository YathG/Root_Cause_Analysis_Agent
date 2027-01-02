"""
Lightweight entrypoint for aXet.flows v6.7.0 Python Agent nodes.

Preserves the full `rca_agent` package structure and existing local entrypoints
(`run_agent.py`, `run_orchestrator.py`, `app.py`) while exposing the documented
`handle_message(msg, node_id)` contract.

Expected incoming `msg` keys (all optional, matching SQL Query node conventions):
  - `payload`: list of telemetry event/SQL rows (flat dicts or envelope rows
    with `payload_json`), OR a dict grouped by category
    (`execution`, `schema`, `anomalies`, `lineage`).
  - `incident`: optional explicit incident dict to investigate.
  - `incident_id`: optional incident identifier echoed in the response.
  - `run_id` / `batch_id`: optional run identifier used to scope telemetry.
"""

import json
import logging
import sys
from typing import Any


def _configure_bridge_logging() -> None:
    """Keep RCA diagnostics off the Python Agent bridge's stdout stream."""
    package_logger = logging.getLogger("rca_agent")
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    package_logger.handlers = [handler]
    package_logger.setLevel(logging.WARNING)
    package_logger.propagate = False


_configure_bridge_logging()

from rca_agent.agent.graph import graph


def _to_json_safe(value: Any) -> Any:
    """Guarantee strict JSON serializability for aXet message passing."""
    return json.loads(json.dumps(value, default=str))


def _coerce_msg(msg: Any) -> dict:
    if isinstance(msg, dict):
        return dict(msg)
    if isinstance(msg, str):
        parsed = json.loads(msg)
        if isinstance(parsed, dict):
            return parsed
    raise ValueError(f"Expected dict or JSON object string for msg, got {type(msg).__name__}")


def _build_rca_result(
    state: dict,
    *,
    incident_id: str | None = None,
    requested_run_id: str | None = None,
) -> dict:
    incident = state.get("incident") or {}
    rc = state.get("root_cause_report") or {}
    origin = rc.get("origin") or {}
    fix = state.get("fix_proposal") or {}
    ver = state.get("verification") or {}

    resolved_run_id = (
        requested_run_id
        or incident.get("run_id")
        or incident.get("batch_id")
        or state.get("run_id")
    )
    resolved_incident_id = (
        incident_id
        or incident.get("incident_id")
        or incident.get("artifact_id")
    )

    confidence = ver.get("confidence") if ver else None
    failed_stage = origin.get("stage") or incident.get("stage_name")
    failed_pipeline = origin.get("pipeline") or incident.get("pipeline_name")
    failed_table = origin.get("table")

    return {
        "incident_id": resolved_incident_id,
        "run_id": resolved_run_id,
        "status": rc.get("status") or ("no_incident" if state.get("incident_type") == "none" else "unknown"),
        "incident_type": state.get("incident_type"),
        "failed_stage": failed_stage,
        "failed_pipeline": failed_pipeline,
        "failed_table": failed_table,
        "summary": rc.get("summary") or state.get("diagnosis"),
        "root_cause": rc.get("root_cause"),
        "evidence": rc.get("evidence") or [],
        "recommendations": fix,
        "verification": ver,
        "confidence": confidence,
        "llm_mode": state.get("llm_mode"),
    }


def handle_message(msg: dict, node_id: str | None = None) -> dict:
    """
    aXet.flows Python Agent handler.

    Accepts a message containing telemetry from a SQL Query node (in `msg["payload"]`)
    and/or incident context, invokes the existing 3-agent LangGraph workflow, and
    returns a JSON-serializable message containing `rca_result`.
    """
    try:
        out_msg = _coerce_msg(msg)
    except Exception as exc:
        return _to_json_safe(
            {
                "node_id": node_id,
                "rca_result": {
                    "incident_id": None,
                    "run_id": None,
                    "status": "error",
                    "root_cause": None,
                    "evidence": [],
                    "recommendations": {},
                    "verification": {},
                    "confidence": None,
                    "error": f"Invalid incoming message: {exc}",
                },
            }
        )

    incident = out_msg.get("incident") if isinstance(out_msg.get("incident"), dict) else None
    incident_id = out_msg.get("incident_id")
    run_id = out_msg.get("run_id") or out_msg.get("batch_id")
    payload = out_msg.get("payload")

    initial_state: dict[str, Any] = {}
    if run_id:
        initial_state["run_id"] = str(run_id)
    if incident:
        initial_state["incident"] = incident
    if payload is not None:
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except Exception as exc:
                out_msg["rca_result"] = {
                    "incident_id": incident_id,
                    "run_id": run_id,
                    "status": "error",
                    "root_cause": None,
                    "evidence": [],
                    "recommendations": {},
                    "verification": {},
                    "confidence": None,
                    "error": f"Invalid JSON in msg['payload']: {exc}",
                }
                return _to_json_safe(out_msg)
        initial_state["telemetry_events"] = payload

    try:
        final_state = graph.invoke(initial_state)
        rca_result = _build_rca_result(
            final_state,
            incident_id=incident_id,
            requested_run_id=run_id,
        )
    except Exception as exc:
        rca_result = {
            "incident_id": incident_id,
            "run_id": run_id,
            "status": "error",
            "root_cause": None,
            "evidence": [],
            "recommendations": {},
            "verification": {},
            "confidence": None,
            "error": str(exc),
        }

    out_msg["rca_result"] = rca_result
    if node_id is not None:
        out_msg["node_id"] = node_id
    return _to_json_safe(out_msg)
