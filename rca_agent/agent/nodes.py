import os
import re
import json
import logging
import traceback
from datetime import datetime, timezone
from openai import OpenAI

from rca_agent.adapters import get_adapter
from rca_agent.config import settings
from rca_agent.observability.store import InMemoryTelemetryStore, _matches_run_id

logger = logging.getLogger(__name__)

# Helper: Parse legacy space-separated or ISO-8601 timestamps into a comparable UTC float
def _timestamp_sort_key(ts) -> float:
    if not ts:
        return 0.0
    text = str(ts).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
            try:
                dt = datetime.strptime(text, fmt)
                break
            except ValueError:
                dt = None
        if dt is None:
            return 0.0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()

# Helper: Get OpenRouter / OpenAI-compatible Client
def _get_client() -> OpenAI:
    api_key = settings.openrouter_api_key
    if not api_key:
        raise ValueError(
            "OPENROUTER_API_KEY environment variable is not set and was not found in Databricks secrets. "
            "Please configure it in a .env file or environment variable."
        )
    return OpenAI(
        base_url=settings.openrouter_base_url,
        api_key=api_key
    )

# Helper: Load all JSON events for a telemetry category from injected payload or active adapter
def load_folder(
    folder_name: str,
    telemetry_events: dict | list | None = None,
    run_id: str | None = None,
) -> list:
    if telemetry_events is not None:
        store = InMemoryTelemetryStore.from_payload(telemetry_events)
        return store.get_events(folder_name, run_id=run_id)
    events = get_adapter().load_events(folder_name)
    if run_id:
        return [ev for ev in events if _matches_run_id(ev, run_id)]
    return events

# Helper: Get latest failure
def get_latest_failure(
    telemetry_events: dict | list | None = None,
    run_id: str | None = None,
) -> dict:
    execution_logs = load_folder("execution", telemetry_events=telemetry_events, run_id=run_id)
    failures = [x for x in execution_logs if x.get("status") == "FAILED"]
    if not failures:
        return None
    return max(failures, key=lambda x: _timestamp_sort_key(x.get("timestamp")))

# Helper: Get latest anomaly
def get_latest_anomaly(
    telemetry_events: dict | list | None = None,
    run_id: str | None = None,
) -> dict:
    anomalies_logs = load_folder("anomalies", telemetry_events=telemetry_events, run_id=run_id)
    if not anomalies_logs:
        return None
    return max(anomalies_logs, key=lambda x: _timestamp_sort_key(x.get("timestamp")))

# Helper: Filter events by artifact_id when sibling tables share one stage_run_id
def _scope_by_artifact(events: list, artifact_id: str | None) -> list:
    if not artifact_id:
        return events
    matched = [ev for ev in events if ev.get("artifact_id") == artifact_id]
    return matched if matched else events

# Helper: Get stage run context
def get_stage_context(
    stage_run_id: str,
    artifact_id: str | None = None,
    telemetry_events: dict | list | None = None,
    run_id: str | None = None,
) -> dict:
    execution = _scope_by_artifact(
        [x for x in load_folder("execution", telemetry_events=telemetry_events, run_id=run_id) if x.get("stage_run_id") == stage_run_id],
        artifact_id,
    )
    schema = _scope_by_artifact(
        [x for x in load_folder("schema", telemetry_events=telemetry_events, run_id=run_id) if x.get("stage_run_id") == stage_run_id],
        artifact_id,
    )
    anomalies = _scope_by_artifact(
        [x for x in load_folder("anomalies", telemetry_events=telemetry_events, run_id=run_id) if x.get("stage_run_id") == stage_run_id],
        artifact_id,
    )
    lineage = _scope_by_artifact(
        [x for x in load_folder("lineage", telemetry_events=telemetry_events, run_id=run_id) if x.get("stage_run_id") == stage_run_id],
        artifact_id,
    )

    return {
        "execution": execution,
        "schema": schema,
        "anomalies": anomalies,
        "lineage": lineage
    }

# Helper: Get lineage record
def get_lineage_record(
    stage_run_id: str,
    artifact_id: str,
    telemetry_events: dict | list | None = None,
    run_id: str | None = None,
) -> dict:
    lineage_logs = load_folder("lineage", telemetry_events=telemetry_events, run_id=run_id)
    for log in lineage_logs:
        if log.get("stage_run_id") == stage_run_id and log.get("artifact_id") == artifact_id:
            return log
    return None

# Helper: Find upstream lineage
def get_upstream_lineage(
    upstream_table: str,
    batch_id: str,
    telemetry_events: dict | list | None = None,
    run_id: str | None = None,
) -> list:
    lineage_logs = load_folder("lineage", telemetry_events=telemetry_events, run_id=run_id)
    matches = []
    for log in lineage_logs:
        log_run = log.get("batch_id") or log.get("run_id")
        if log_run == batch_id and log.get("downstream_table") == upstream_table:
            matches.append(log)
    return matches

# Helper: Parse a JSON object reliably from LLM output (handles markdown fences & surrounding prose)
def _parse_llm_json(text: str) -> dict:
    if not text:
        return {}
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    try:
        parsed = json.loads(cleaned)
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        match = re.search(r"\{.*\}", cleaned, re.DOTALL)
        if match:
            try:
                parsed = json.loads(match.group(0))
                return parsed if isinstance(parsed, dict) else {}
            except Exception:
                pass
    return {}

# Helper: Parse whether the Detective wants to continue upstream
def _parse_continue_search(text: str) -> bool:
    parsed = _parse_llm_json(text)
    if parsed:
        if "status" in parsed:
            return str(parsed.get("status", "")).strip().lower() == "investigating"
        if "continue_search" in parsed:
            return bool(parsed.get("continue_search", False))
        return False
    # Fallback only when JSON failed to parse: inspect the leading status field only
    head = (text or "").strip()[:200]
    return bool(
        re.search(r'"status"\s*:\s*"investigating"', head, re.IGNORECASE)
        or re.search(r'"continue_search"\s*:\s*true\b', head, re.IGNORECASE)
    )

# Helper: Compact telemetry JSON and trim oversized tracebacks while keeping the root exception tail
def _compact_evidence(evidence: list, max_error_chars: int = 1200) -> str:
    trimmed = []
    for stage_ctx in evidence:
        cleaned_ctx = {}
        for key, items in stage_ctx.items():
            if not items:
                continue
            cleaned_items = []
            for item in items:
                copy_item = dict(item)
                details = copy_item.get("details")
                if isinstance(details, dict) and isinstance(details.get("error"), str):
                    err = details["error"]
                    if len(err) > max_error_chars:
                        copy_item["details"] = {
                            **details,
                            "error": "...[truncated]...\n" + err[-max_error_chars:],
                        }
                cleaned_items.append(copy_item)
            cleaned_ctx[key] = cleaned_items
        if cleaned_ctx:
            trimmed.append(cleaned_ctx)
    return json.dumps(trimmed, separators=(",", ":"), default=str)

# Helper: Build telemetry-aware mock JSON responses for offline hackathon demos
def _build_mock_response(role: str, context: dict) -> dict:
    incident = context.get("incident") or {}
    lineage = context.get("current_lineage") or {}
    has_upstream = bool(context.get("has_upstream", False))
    details = incident.get("details") or {}
    anom_type = incident.get("anomaly_type") or ""
    pipe = incident.get("pipeline_name") or "unknown_pipeline"
    stage = incident.get("stage_name") or "unknown"
    table = lineage.get("downstream_table") or pipe
    col = details.get("metric_column") or details.get("column_name")

    if role == "detective":
        if anom_type == "NEGATIVE_BUSINESS_METRIC":
            root_pipe = "silver_products_pipeline" if "products" in pipe else pipe
            root_stage = "silver" if "products" in pipe else stage
            root_table = "silver.slv_products" if "products" in pipe else table
            cited_cols = [col] if col else []
            failed_rows = details.get("failed_rows", "multiple")
            summary = f"{failed_rows} negative {col or 'metric'} values in {table} originated in {root_stage.capitalize()}"
            root_cause = (
                f"Negative values in '{col or 'metric column'}' ({failed_rows} rows) originated "
                f"in upstream transformation '{root_pipe}' ({root_stage} stage), not raw source ingestion."
            )
            ev_bullets = [
                f"{table}: {anom_type} on {col or 'metric'} ({failed_rows} rows)",
                f"Origin traced to {root_table} ({root_pipe})",
            ]
        elif anom_type in ("EMPTY_DATASET", "EMPTY_GOLD_DATASET", "LOW_ROW_COUNT"):
            root_pipe = pipe
            root_stage = stage
            root_table = table
            cited_cols = []
            summary = f"Empty dataset in {table} cascaded from upstream source"
            root_cause = (
                f"Dataset '{table}' produced 0/low rows because upstream source data was empty "
                f"in '{pipe}' ({stage} stage). Propagated downstream as a symptom."
            )
            ev_bullets = [f"{table}: {anom_type} reported in {pipe} ({stage})"]
        elif anom_type == "DUPLICATE_PRIMARY_KEYS":
            root_pipe = pipe
            root_stage = stage
            root_table = table
            cited_cols = details.get("primary_key") if isinstance(details.get("primary_key"), list) else []
            dup_cnt = details.get("duplicate_count", "multiple")
            summary = f"{dup_cnt} duplicate primary key(s) detected in {table}"
            root_cause = (
                f"Detected {dup_cnt} duplicate primary key(s) in '{table}' during '{pipe}' "
                f"({stage} stage). Likely caused by overlapping writes or missing deduplication."
            )
            ev_bullets = [f"{table}: {anom_type} ({dup_cnt} duplicate keys)"]
        elif incident.get("status") == "FAILED" or anom_type == "PIPELINE_FAILURE":
            root_pipe = pipe
            root_stage = stage
            root_table = table
            cited_cols = []
            err_preview = str(details.get("error", "Execution exception")).splitlines()[-1][:200]
            summary = f"Execution failure in {pipe} ({stage} stage)"
            root_cause = f"Execution failure in '{pipe}' ({stage} stage): {err_preview}"
            ev_bullets = [f"{pipe} ({stage}): {err_preview}"]
        else:
            root_pipe = pipe
            root_stage = stage
            root_table = table
            cited_cols = [col] if col else []
            summary = f"{anom_type or 'Incident'} detected in {table}"
            root_cause = (
                f"Mock RCA diagnosis for incident '{anom_type or 'UNKNOWN'}' in "
                f"'{pipe}' ({stage} stage) affecting '{table}'."
            )
            ev_bullets = [f"{pipe} ({stage}): {anom_type or 'UNKNOWN'}"]

        return {
            "status": "investigating" if has_upstream else "resolved",
            "summary": summary,
            "root_cause": root_cause,
            "evidence": ev_bullets,
            "origin": {
                "pipeline": root_pipe,
                "stage": root_stage,
                "table": root_table,
                "columns": cited_cols,
            },
        }

    if role == "remediation":
        rc = context.get("root_cause_report") or {}
        origin = rc.get("origin") or {}
        rc_table = origin.get("table") or rc.get("root_cause_table") or table
        rc_stage = origin.get("stage") or rc.get("root_cause_stage") or stage
        source_file = context.get("source_file") or "unknown"
        if anom_type == "NEGATIVE_BUSINESS_METRIC" and col == "weight_grams":
            return {
                "summary": "Remove unary minus negating weight_grams in Silver transform",
                "file_path": source_file,
                "location": "line 40 in load_silver_products",
                "fix_action": "patch_and_rerun",
                "before": '-F.regexp_replace(F.col("weight_grams"), "g", "").cast(IntegerType())',
                "after": 'F.regexp_replace(F.col("weight_grams"), "g", "").cast(IntegerType())',
                "rerun_stages": ["silver", "gold"],
                "explanation": "Remove the leading minus so gram values stay positive before Gold reads them.",
            }
        if anom_type in ("EMPTY_DATASET", "EMPTY_GOLD_DATASET", "LOW_ROW_COUNT"):
            return {
                "summary": f"Restore empty source data feeding {rc_table}",
                "file_path": source_file,
                "location": f"{rc_stage} ingestion source",
                "fix_action": "restore_source_data_and_rerun",
                "before": "",
                "after": "",
                "rerun_stages": ["bronze", "silver", "gold"],
                "explanation": "Restore or backfill the empty source CSV/landing files and re-run from Bronze.",
            }
        if anom_type == "DUPLICATE_PRIMARY_KEYS":
            return {
                "summary": f"Deduplicate primary keys in {rc_table}",
                "file_path": source_file,
                "location": f"{rc_stage} transformation for {rc_table}",
                "fix_action": "deduplicate_and_rerun",
                "before": "",
                "after": "df = df.dropDuplicates([primary_key])",
                "rerun_stages": [rc_stage, "gold"] if rc_stage != "gold" else ["gold"],
                "explanation": "Deduplicate on the primary key and prevent overlapping concurrent writes.",
            }
        return {
            "summary": f"Inspect and re-run {rc_stage} stage for {rc_table}",
            "file_path": source_file,
            "location": f"{rc_stage} stage ({pipe})",
            "fix_action": "inspect_and_rerun",
            "before": "",
            "after": "",
            "rerun_stages": [rc_stage],
            "explanation": "Inspect the failing stage logs/code, apply the fix, and re-run the affected stage.",
        }

    if role == "verifier":
        grounding = context.get("grounding") or {}
        blast = context.get("blast_radius") or []
        all_passed = bool(grounding.get("all_passed", True))
        rc = context.get("root_cause_report") or {}
        origin = rc.get("origin") or {}
        target_tbl = origin.get("table") or table
        if col:
            ver_sql = f"SELECT COUNT(*) FROM {target_tbl} WHERE {col} IS NULL OR {col} < 0"
        else:
            ver_sql = f"SELECT COUNT(*) FROM {target_tbl}"
        return {
            "verdict": "verified" if all_passed else "insufficient_evidence",
            "confidence": 88 if all_passed else 55,
            "risk": "high" if len(blast) >= 3 else "medium",
            "decision": "require_human_approval" if all_passed else "needs_more_evidence",
            "verification_sql": ver_sql,
            "notes": (
                f"Root cause and fix reviewed against real telemetry. "
                f"Downstream blast radius affects {len(blast)} table(s)."
            ),
        }

    return {"message": f"Mock response for role '{role}'."}

def _axet_response_text(response) -> str:
    """Extract text from the response formats used by the aXet reference app."""
    content = response if isinstance(response, str) else getattr(response, "content", None)
    if isinstance(content, str):
        text = content.strip()
    elif isinstance(content, list):
        parts = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict) and isinstance(item.get("text"), str):
                parts.append(item["text"])
            elif isinstance(getattr(item, "text", None), str):
                parts.append(item.text)
        text = "".join(parts).strip()
    else:
        text = ""
    if not text:
        raise RuntimeError("aXet LLM returned an empty or unsupported response")
    return text


# Helper: Unified LLM caller supporting aXet, explicit OpenRouter, and mock mode
def _call_llm(
    prompt: str,
    role: str,
    context: dict | None = None,
    system_prompt: str | None = None,
) -> tuple[str, str]:
    if settings.llm_mock_mode:
        logger.info("Mock LLM mode active for role %s", role)
        return json.dumps(_build_mock_response(role, context or {}), indent=2), "mock"

    provider = settings.llm_provider
    if provider == "axet":
        try:
            from axet_enabler import get_llm
        except ImportError as exc:
            raise RuntimeError(
                "aXet LLM integration is unavailable. Enable aXet LLM on the Python Agent "
                "and verify its approved runtime configuration."
            ) from exc

        from langchain_core.messages import HumanMessage, SystemMessage

        messages = []
        if system_prompt:
            messages.append(SystemMessage(content=system_prompt))
        messages.append(HumanMessage(content=prompt))
        try:
            response = get_llm(temperature=0).invoke(messages)
        except Exception as exc:
            raise RuntimeError(
                "aXet LLM request failed. Check the approved aXet runtime configuration and logs."
            ) from exc
        return _axet_response_text(response), "live"

    if provider != "openrouter":
        raise ValueError("Unsupported RCA_LLM_PROVIDER; use 'axet' or 'openrouter'.")

    messages = []
    if system_prompt:
        messages.append({"role": "system", "content": system_prompt})
    messages.append({"role": "user", "content": prompt})

    client = _get_client()
    request_kwargs = {
        "model": settings.llm_model,
        "messages": messages,
    }
    if settings.llm_reasoning_enabled:
        request_kwargs["extra_body"] = {"reasoning": {"enabled": True}}
    response = client.chat.completions.create(**request_kwargs)
    return response.choices[0].message.content or "", "live"

# Helper: Build a unique node key so tables sharing one stage_run_id are not skipped
def _lineage_node_key(lineage: dict | None, fallback_stage_run_id: str | None = None) -> str:
    if lineage:
        s_run = lineage.get("stage_run_id") or fallback_stage_run_id or ""
        tbl = lineage.get("downstream_table") or ""
        return f"{s_run}:{tbl}" if tbl else s_run
    return fallback_stage_run_id or ""

# Helper: Extract dataset keyword(s) from pipeline name to prioritize relevant upstream tables
def _incident_keywords(incident: dict | None) -> set[str]:
    if not incident:
        return set()
    pipe = str(incident.get("pipeline_name") or "").lower()
    ignore = {"bronze", "silver", "gold", "pipeline", "dim", "fact", "ecommerce", "load", "run"}
    return {tok for tok in re.split(r"[^a-z0-9]+", pipe) if tok and tok not in ignore and len(tok) > 2}

# Helper: Discover unvisited upstream lineage records without mutating state
def _discover_upstream(state: dict) -> tuple:
    queue = list(state.get("lineage_queue") or [])
    visited = set(state.get("visited_stage_runs") or [])
    current_lineage = state.get("current_lineage")
    incident = state.get("incident") or {}
    telemetry_events = state.get("telemetry_events")
    run_id = state.get("run_id")
    batch_id = incident.get("batch_id") or incident.get("run_id") or run_id
    keywords = _incident_keywords(incident)

    if current_lineage:
        upstream_tables = list(current_lineage.get("upstream_tables", []))
        # If any upstream table matches the incident dataset (e.g. "products" -> slv_products),
        # focus strictly on matching tables to avoid wasting hops on unrelated dimensions.
        matching = [tbl for tbl in upstream_tables if any(kw in str(tbl).lower() for kw in keywords)]
        selected_tables = matching if matching else upstream_tables
        for table in selected_tables:
            next_lineages = get_upstream_lineage(
                table,
                batch_id,
                telemetry_events=telemetry_events,
                run_id=run_id,
            )
            for next_lineage in next_lineages:
                node_key = _lineage_node_key(next_lineage)
                if node_key and node_key not in visited:
                    queue.append(next_lineage)
                    visited.add(node_key)

    return queue, list(visited)

# ============================================================
# LANGGRAPH NODE FUNCTIONS
# ============================================================

def find_incident(state: dict) -> dict:
    logger.info("Finding latest incident")
    telemetry_events = state.get("telemetry_events")
    run_id = state.get("run_id")
    provided_incident = state.get("incident")

    if provided_incident:
        incident = dict(provided_incident)
        if incident.get("run_id") and not incident.get("batch_id"):
            incident["batch_id"] = incident["run_id"]
        elif incident.get("batch_id") and not incident.get("run_id"):
            incident["run_id"] = incident["batch_id"]
        incident_type = state.get("incident_type") or (
            "failure" if incident.get("status") == "FAILED" else "anomaly"
        )
    else:
        failure = get_latest_failure(telemetry_events=telemetry_events, run_id=run_id)
        anomaly = get_latest_anomaly(telemetry_events=telemetry_events, run_id=run_id)

        if failure and anomaly:
            if _timestamp_sort_key(failure.get("timestamp")) > _timestamp_sort_key(anomaly.get("timestamp")):
                incident = failure
                incident_type = "failure"
            else:
                incident = anomaly
                incident_type = "anomaly"
        elif failure:
            incident = failure
            incident_type = "failure"
        elif anomaly:
            incident = anomaly
            incident_type = "anomaly"
        else:
            logger.info("No failures or anomalies found in telemetry logs")
            return {
                "incident": {},
                "incident_type": "none",
                "current_stage_run_id": "",
                "current_lineage": {},
                "lineage_queue": [],
                "evidence": [],
                "visited_stage_runs": [],
                "continue_search": False,
                "diagnosis": "No failures or anomalies found in telemetry logs.",
                "root_cause_report": {
                    "status": "no_incident",
                    "summary": "No failures or anomalies detected in telemetry logs.",
                    "root_cause": None,
                    "evidence": [],
                    "origin": None,
                },
                "fix_proposal": {},
                "verification": {},
                "llm_mode": "mock" if settings.llm_mock_mode else "none",
            }

    stage_run_id = incident["stage_run_id"]
    artifact_id = incident["artifact_id"]
    lineage = get_lineage_record(
        stage_run_id,
        artifact_id,
        telemetry_events=telemetry_events,
        run_id=run_id,
    )
    
    logger.info("Incident detected: type=%s; lineage available=%s", incident_type, bool(lineage))

    start_key = _lineage_node_key(lineage, fallback_stage_run_id=stage_run_id)
    return {
        "incident": incident,
        "incident_type": incident_type,
        "current_stage_run_id": stage_run_id,
        "current_lineage": lineage,
        "lineage_queue": [],
        "evidence": [],
        "visited_stage_runs": [start_key]
    }

def investigate(state: dict) -> dict:
    stage_run_id = state["current_stage_run_id"]
    current_lineage = state.get("current_lineage") or {}
    incident = state.get("incident") or {}
    artifact_id = current_lineage.get("artifact_id") or incident.get("artifact_id")
    logger.info("Investigating incident stage")
    
    context = get_stage_context(
        stage_run_id,
        artifact_id=artifact_id,
        telemetry_events=state.get("telemetry_events"),
        run_id=state.get("run_id"),
    )
    evidence = state["evidence"] + [context]

    # Expand upstream lineage once per node so we can tell the LLM if more stages exist
    lineage_queue, visited_stage_runs = _discover_upstream(state)
    has_upstream = bool(lineage_queue)

    queued_tables = [
        item.get("downstream_table")
        for item in lineage_queue
        if item.get("downstream_table")
    ]

    if has_upstream:
        upstream_note = (
            f"YES — unvisited upstream tables queued: {json.dumps(queued_tables)}. "
            'Set "status": "investigating" only if the issue may have originated upstream.'
        )
    else:
        upstream_note = (
            "NO — end of available lineage; no further upstream stages exist. "
            'You MUST set "status": "resolved" and give the final root cause, '
            "noting any missing upstream visibility."
        )

    system_prompt = (
        "You are a senior DataOps Root Cause Analysis Agent. "
        "Your job is to pinpoint the originating root cause, not just the downstream symptom.\n"
        "Rules:\n"
        "- Copy origin.pipeline, origin.stage, origin.table, and origin.columns VERBATIM "
        "from the provided JSON evidence. Never invent or paraphrase identifiers.\n"
        "- Distinguish symptoms from root causes (e.g., Gold empty/negative rows caused by Silver/Bronze).\n"
        "- If the root cause appears to be in an upstream stage (e.g., Silver), set origin.table, "
        "origin.pipeline, and origin.stage to that upstream table/stage — not the Gold symptom table.\n"
        "- Ignore unrelated PySpark inferSchema type differences (e.g., FloatType vs DoubleType, "
        "StringType vs LongType) unless they directly affect the incident's failing column.\n"
        "- Never claim upstream visibility is missing if upstream lineage records exist in Collected Evidence.\n"
        "- Set status=\"resolved\" immediately when the current stage clearly caused the issue "
        "(e.g., explicit runtime/SQL exception or missing-column error).\n"
        "- Set status=\"investigating\" ONLY when upstream stages are available AND the issue may have originated there.\n"
        "- If NO upstream stages remain, you MUST set status=\"resolved\".\n"
        "- Do not call tools or generate code, SQL, or commands.\n"
        "- Output ONLY a single raw JSON object. No markdown fences (```), no extra prose."
    )

    prompt = (
        f"Target Incident ({state['incident_type']}):\n"
        f"{json.dumps(state.get('incident'), separators=(',', ':'), default=str)}\n\n"
        f"Current Stage Lineage:\n"
        f"{json.dumps(state.get('current_lineage'), separators=(',', ':'), default=str)}\n\n"
        f"Upstream Stages Available:\n"
        f"{upstream_note}\n\n"
        f"Collected Evidence (oldest to newest):\n"
        f"{_compact_evidence(evidence)}\n\n"
        "Return ONLY this JSON schema:\n"
        "{\n"
        '  "status": "investigating | resolved",\n'
        '  "summary": "Crisp one-line headline (max 20 words)",\n'
        '  "root_cause": "Clear 1-3 sentence explanation of where and why the issue started",\n'
        '  "evidence": ["2-3 short plain-English factual bullets with exact numbers and names, no raw JSON syntax"],\n'
        '  "origin": {\n'
        '    "pipeline": "exact pipeline_name from evidence or null",\n'
        '    "stage": "bronze | silver | gold | null",\n'
        '    "table": "exact downstream_table from lineage or null",\n'
        '    "columns": ["exact column names from evidence, or empty list"]\n'
        "  }\n"
        "}"
    )

    text, llm_mode = _call_llm(
        prompt,
        role="detective",
        context={
            "incident": state.get("incident"),
            "current_lineage": state.get("current_lineage"),
            "has_upstream": has_upstream,
            "evidence": evidence,
        },
        system_prompt=system_prompt,
    )
    logger.info("Investigator response received")

    # Parse JSON safely and never allow continuing when no upstream stages remain
    # or once the Detective hits its max step budget (prevents runaway API calls)
    max_detective_steps = 4
    root_cause_report = _parse_llm_json(text)
    llm_wants_continue = _parse_continue_search(text)
    hit_step_cap = len(evidence) >= max_detective_steps
    continue_search = has_upstream and llm_wants_continue and not hit_step_cap

    logger.info(
        "Detective decision: wants_continue=%s, has_upstream=%s, step=%s/%s, continue_search=%s",
        llm_wants_continue, has_upstream, len(evidence), max_detective_steps, continue_search,
    )

    if not continue_search:
        if hit_step_cap and llm_wants_continue and has_upstream:
            logger.info("Max Detective steps reached; handing off to Remediation")
        elif llm_wants_continue and not has_upstream:
            logger.info("No upstream stages remain; handing off to Remediation")
        if root_cause_report:
            root_cause_report["status"] = "resolved"

    return {
        "evidence": evidence,
        "diagnosis": text,
        "root_cause_report": root_cause_report,
        "continue_search": continue_search,
        "lineage_queue": lineage_queue,
        "visited_stage_runs": visited_stage_runs,
        "llm_mode": llm_mode
    }

def move_upstream(state: dict) -> dict:
    logger.info("Moving upstream")
    queue = list(state.get("lineage_queue") or [])

    if not queue:
        logger.info("Lineage queue empty; ending upstream search")
        return {"continue_search": False}

    next_lineage = queue.pop(0)
    logger.info("Upstream stage found")

    return {
        "current_stage_run_id": next_lineage["stage_run_id"],
        "current_lineage": next_lineage,
        "lineage_queue": queue
    }

# Helper: Locate source_file captured in execution/lineage telemetry
def _find_source_file(
    evidence: list,
    pipeline_name: str | None = None,
    table_name: str | None = None,
) -> str | None:
    for stage_ctx in evidence:
        for entry in stage_ctx.get("lineage") or []:
            if entry.get("source_file") and (
                (table_name and entry.get("downstream_table") == table_name)
                or not table_name
            ):
                return entry["source_file"]
        for entry in stage_ctx.get("execution") or []:
            if entry.get("source_file") and (
                (pipeline_name and entry.get("pipeline_name") == pipeline_name)
                or not pipeline_name
            ):
                return entry["source_file"]
    return None

# Helper: Walk lineage downstream (reverse BFS) to compute blast radius
def _compute_blast_radius(
    root_table: str | None,
    batch_id: str | None = None,
    telemetry_events: dict | list | None = None,
    run_id: str | None = None,
) -> list[str]:
    if not root_table:
        return []
    lineage_logs = load_folder("lineage", telemetry_events=telemetry_events, run_id=run_id)
    if batch_id:
        batch_logs = [
            log for log in lineage_logs
            if (log.get("batch_id") or log.get("run_id")) == batch_id
        ]
        if batch_logs:
            lineage_logs = batch_logs

    queue = [root_table]
    visited = {root_table}
    impacted: list[str] = []

    while queue:
        current = queue.pop(0)
        for log in lineage_logs:
            upstream = log.get("upstream_tables") or []
            downstream = log.get("downstream_table")
            if current in upstream and downstream and downstream not in visited:
                visited.add(downstream)
                impacted.append(downstream)
                queue.append(downstream)

    return impacted

# Helper: Deterministic fact-check against collected telemetry and real source code
def _ground_evidence(state: dict, source_code: str | None = None) -> dict:
    evidence = state.get("evidence") or []
    rc = state.get("root_cause_report") or {}
    origin = rc.get("origin") or {}
    fix = state.get("fix_proposal") or {}

    seen_tables = set()
    for stage_ctx in evidence:
        for entry in stage_ctx.get("lineage") or []:
            if entry.get("downstream_table"):
                seen_tables.add(entry["downstream_table"])
            for up in entry.get("upstream_tables") or []:
                seen_tables.add(up)

    origin_table = origin.get("table")
    origin_table_exists = bool(origin_table and origin_table in seen_tables) if seen_tables else True

    before_snippet = (fix.get("before") or "").strip()
    if before_snippet and source_code:
        # Strip line-number prefixes (e.g. "40: ") and compare ignoring extra whitespace
        raw_code = "\n".join(
            re.sub(r"^\d+:\s?", "", line) for line in source_code.splitlines()
        )
        norm_code = re.sub(r"\s+", " ", raw_code)
        norm_before = re.sub(r"\s+", " ", before_snippet)
        fix_snippet_matches_code = norm_before in norm_code
    else:
        # None = no code snippet proposed (or source unavailable) — avoid misleading green checkmark
        fix_snippet_matches_code = None

    all_passed = origin_table_exists and (fix_snippet_matches_code is not False)
    return {
        "origin_table_exists": origin_table_exists,
        "fix_snippet_matches_code": fix_snippet_matches_code,
        "all_passed": all_passed,
    }

def propose_fix(state: dict) -> dict:
    """Agent 2 (Remediation): Reads the real failing code and proposes a concrete fix."""
    logger.info("Remediation: proposing fix")
    rc = state.get("root_cause_report") or {}
    origin = rc.get("origin") or {}
    evidence = state.get("evidence") or []
    incident = state.get("incident") or {}

    pipeline_name = origin.get("pipeline") or incident.get("pipeline_name")
    table_name = origin.get("table")
    source_file = _find_source_file(evidence, pipeline_name=pipeline_name, table_name=table_name)
    adapter = get_adapter()
    source_code = adapter.get_source_code(source_file, pipeline_name=pipeline_name)

    code_blocks = []
    if source_code:
        code_blocks.append(f"Primary Source File ({source_file or 'matched from pipeline_name'}):\n{source_code}")

    # If origin is Gold (often a pass-through), also attach the matching upstream Silver file if logged
    if (origin.get("stage") == "gold") or (source_file and source_file.endswith("/gold.py")):
        keywords = _incident_keywords(incident)
        upstream_file = None
        for stage_ctx in evidence:
            for entry in stage_ctx.get("lineage") or []:
                d_tbl = str(entry.get("downstream_table") or "")
                s_file = entry.get("source_file")
                if (
                    s_file
                    and s_file != source_file
                    and s_file.endswith("/silver.py")
                    and (not keywords or any(kw in d_tbl.lower() for kw in keywords))
                ):
                    upstream_file = s_file
                    break
            if upstream_file:
                break
        if upstream_file:
            up_code = adapter.get_source_code(upstream_file)
            if up_code:
                code_blocks.append(f"Upstream Source File ({upstream_file}):\n{up_code}")

    code_section = (
        "\n\n".join(code_blocks)
        if code_blocks
        else "Source File: NOT AVAILABLE — do not invent code; leave before/after empty and suggest a data/config action."
    )

    system_prompt = (
        "You are a senior DataOps Remediation Agent.\n"
        "Rules:\n"
        "- Propose the smallest safe fix that resolves the root cause.\n"
        "- Copy `before` VERBATIM from the provided source code (without line numbers).\n"
        "- If source code is NOT AVAILABLE, leave `before` and `after` as empty strings.\n"
        "- Output ONLY a single raw JSON object. No markdown fences (```), no extra prose."
    )

    prompt = (
        f"Root Cause Report:\n{json.dumps(rc, separators=(',', ':'), default=str)}\n\n"
        f"Incident:\n{json.dumps(incident, separators=(',', ':'), default=str)}\n\n"
        f"{code_section}\n\n"
        "Return ONLY this JSON schema:\n"
        "{\n"
        '  "summary": "Crisp one-line proposed fix headline in imperative tense (e.g. Remove unary minus...)",\n'
        '  "file_path": "path or null",\n'
        '  "location": "line/function or stage",\n'
        '  "fix_action": "patch_and_rerun | restore_source_data_and_rerun | deduplicate_and_rerun | inspect_and_rerun",\n'
        '  "before": "exact existing snippet or empty string",\n'
        '  "after": "proposed replacement snippet or empty string",\n'
        '  "rerun_stages": ["bronze", "silver", "gold"],\n'
        '  "explanation": "1-2 sentences explaining why this fixes the root cause"\n'
        "}"
    )

    text, llm_mode = _call_llm(
        prompt,
        role="remediation",
        context={
            "incident": incident,
            "current_lineage": state.get("current_lineage"),
            "root_cause_report": rc,
            "source_file": source_file,
        },
        system_prompt=system_prompt,
    )
    logger.info("Remediation response received")
    parsed = _parse_llm_json(text)
    if source_file and not parsed.get("file_path"):
        parsed["file_path"] = source_file

    return {
        "fix_proposal": parsed,
        "llm_mode": llm_mode,
    }

def verify(state: dict) -> dict:
    """Agent 3 (Verifier): Runs deterministic grounding + blast radius + LLM critique gate."""
    logger.info("Verifier: verifying diagnosis and fix")
    rc = state.get("root_cause_report") or {}
    origin = rc.get("origin") or {}
    fix = state.get("fix_proposal") or {}
    incident = state.get("incident") or {}

    pipeline_name = origin.get("pipeline") or incident.get("pipeline_name")
    root_table = origin.get("table")
    source_file = fix.get("file_path") or _find_source_file(
        state.get("evidence") or [],
        pipeline_name=pipeline_name,
        table_name=root_table,
    )
    source_code = get_adapter().get_source_code(source_file, pipeline_name=pipeline_name)

    grounding = _ground_evidence(state, source_code=source_code)
    blast_radius = _compute_blast_radius(
        root_table,
        batch_id=incident.get("batch_id") or incident.get("run_id"),
        telemetry_events=state.get("telemetry_events"),
        run_id=state.get("run_id"),
    )

    system_prompt = (
        "You are a senior DataOps Verifier Agent.\n"
        "Review the Detective root cause, Remediation fix, deterministic grounding checks, "
        "and downstream blast radius.\n"
        "Note: `blast_radius` intentionally excludes `origin.table` itself and lists only downstream dependent tables.\n"
        "Score `confidence` on how well the diagnosis and proposed fix are supported by current telemetry — "
        "do NOT penalize confidence just because post-fix verification has not been run yet.\n"
        "Output ONLY a single raw JSON object. No markdown fences (```), no extra prose."
    )

    prompt = (
        f"Root Cause Report:\n{json.dumps(rc, separators=(',', ':'), default=str)}\n\n"
        f"Proposed Fix:\n{json.dumps(fix, separators=(',', ':'), default=str)}\n\n"
        f"Deterministic Grounding Checks:\n{json.dumps(grounding)}\n\n"
        f"Downstream Blast Radius:\n{json.dumps(blast_radius)}\n\n"
        "Return ONLY this JSON schema:\n"
        "{\n"
        '  "verdict": "verified | needs_review | insufficient_evidence",\n'
        '  "confidence": 0-100,\n'
        '  "risk": "low | medium | high",\n'
        '  "decision": "auto_alert | require_human_approval | needs_more_evidence",\n'
        '  "verification_sql": "read-only SQL query to confirm fix worked",\n'
        '  "notes": "1-2 concise sentences summarizing verification and risk"\n'
        "}"
    )

    text, llm_mode = _call_llm(
        prompt,
        role="verifier",
        context={
            "incident": incident,
            "current_lineage": state.get("current_lineage"),
            "root_cause_report": rc,
            "fix_proposal": fix,
            "grounding": grounding,
            "blast_radius": blast_radius,
        },
        system_prompt=system_prompt,
    )
    logger.info("Verifier response received")
    verification = _parse_llm_json(text)

    # Hard deterministic policy overrides (never rely solely on the LLM)
    confidence = verification.get("confidence", 50)
    try:
        confidence = max(0, min(100, int(confidence)))
    except Exception:
        confidence = 50

    risk = str(verification.get("risk", "medium")).lower()
    decision = verification.get("decision", "require_human_approval")

    if not grounding["all_passed"]:
        confidence = min(confidence, 60)
        verification["verdict"] = "insufficient_evidence"
        decision = "needs_more_evidence"
    elif risk == "high" or len(blast_radius) >= 3:
        decision = "require_human_approval"

    verification["confidence"] = confidence
    verification["risk"] = risk
    verification["decision"] = decision
    verification["grounding"] = grounding
    verification["blast_radius"] = blast_radius

    return {
        "verification": verification,
        "llm_mode": llm_mode,
    }

def route_after_find_incident(state: dict) -> str:
    # Router node function for conditional edges after find_incident
    if state.get("incident_type") == "none" or not state.get("incident"):
        return "__end__"
    return "investigate"

def route(state: dict) -> str:
    # Router node function for conditional edges after investigate
    if state.get("continue_search"):
        return "move_upstream"
    return "__end__"

def route_after_move(state: dict) -> str:
    # Router node function for conditional edges after move_upstream
    if state.get("continue_search"):
        return "investigate"
    return "__end__"
