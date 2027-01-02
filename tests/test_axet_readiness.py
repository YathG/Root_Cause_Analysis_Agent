import json
import os
import subprocess
import sys
import types

import pytest

import axet_entrypoint
from rca_agent.agent import nodes
from rca_agent.agent.graph import build_graph
from rca_agent.config.settings import Settings
from rca_agent.observability import (
    InMemoryTelemetryStore,
    LocalJsonTelemetryStore,
    telemetry,
)


def test_observability_telemetry_import_does_not_load_pyspark():
    code = (
        "import sys; "
        "import rca_agent.observability; "
        "from rca_agent.observability import telemetry, store; "
        "print('pyspark_loaded=' + str('pyspark' in sys.modules))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "pyspark_loaded=False" in proc.stdout


def test_axet_entrypoint_keeps_diagnostics_off_stdout(tmp_path):
    logs = tmp_path / "logs" / "execution"
    logs.mkdir(parents=True)
    (logs / "invalid.json").write_text("{invalid", encoding="utf-8")

    code = """
import json
import logging
import sys

logging.basicConfig(stream=sys.stdout, level=logging.INFO)
import axet_entrypoint
from rca_agent.observability.store import LocalJsonTelemetryStore

LocalJsonTelemetryStore(base_path=sys.argv[1]).get_events("execution")
msg = {
    "run_id": "test-run-001",
    "payload": [
        {"run_id": "test-run-001", "event_type": "anomaly",
         "stage_run_id": "stage-001", "artifact_id": "artifact-001",
         "timestamp": "2027-01-01T12:00:00Z", "pipeline_name": "silver_customers_pipeline",
         "stage_name": "silver", "anomaly_type": "EMPTY_DATASET", "details": {}},
        {"run_id": "test-run-001", "event_type": "lineage",
         "stage_run_id": "stage-001", "artifact_id": "artifact-001",
         "upstream_tables": ["bronze.brz_customers"], "downstream_table": "silver.slv_customers"},
    ],
}
result = axet_entrypoint.handle_message(msg, node_id="test-node")
healthy = axet_entrypoint.handle_message({"payload": []})
invalid = axet_entrypoint.handle_message("not-json")
print(json.dumps({"result": result, "healthy": healthy, "invalid": invalid}))
"""
    env = os.environ.copy()
    env.update({"RCA_MOCK_MODE": "true", "RCA_ENVIRONMENT": "local"})
    proc = subprocess.run(
        [sys.executable, "-B", "-c", code, str(tmp_path)],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )
    output = json.loads(proc.stdout)
    result = output["result"]
    assert result["node_id"] == "test-node"
    assert result["rca_result"]["run_id"] == "test-run-001"
    assert result["rca_result"]["llm_mode"] == "mock"
    assert result["rca_result"]["status"] == "resolved"
    assert output["healthy"]["rca_result"]["status"] == "no_incident"
    assert output["invalid"]["rca_result"]["status"] == "error"
    assert "Error loading local telemetry file" in proc.stderr


def test_settings_cwd_independent_and_env_overrides(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("OPENROUTER_BASE_URL", "https://custom-gateway.local/v1")
    monkeypatch.setenv("RCA_LLM_MODEL", "custom/model")
    monkeypatch.delenv("RCA_LLM_REASONING", raising=False)

    cfg = Settings()
    assert cfg.config_path.endswith("config.yaml")
    assert cfg.openrouter_base_url == "https://custom-gateway.local/v1"
    assert cfg.llm_model == "custom/model"
    assert cfg.llm_reasoning_enabled is False

    monkeypatch.setenv("RCA_LLM_REASONING", "true")
    assert cfg.llm_reasoning_enabled is True


def test_local_json_telemetry_store_round_trip(tmp_path):
    store = LocalJsonTelemetryStore(base_path=str(tmp_path))
    store.write_event("logs/execution", {"run_id": "RUN-1", "batch_id": "RUN-1", "status": "FAILED"})
    store.write_event("logs/execution", {"run_id": "RUN-2", "batch_id": "RUN-2", "status": "SUCCESS"})

    assert len(store.get_events("execution")) == 2
    assert len(store.get_events("execution", run_id="RUN-1")) == 1
    assert store.get_events("execution", run_id="RUN-1")[0]["status"] == "FAILED"


def test_in_memory_store_from_sql_rows():
    rows = [
        {
            "run_id": "RUN-A",
            "stage_run_id": "s1",
            "artifact_id": "a1",
            "event_type": "execution",
            "payload_json": json.dumps({"status": "FAILED", "pipeline_name": "silver_products_pipeline"}),
        },
        {
            "batch_id": "RUN-B",
            "stage_run_id": "s2",
            "artifact_id": "a2",
            "event_type": "anomaly",
            "anomaly_type": "EMPTY_DATASET",
        },
        {
            "run_id": "RUN-A",
            "stage_run_id": "s1",
            "artifact_id": "a1",
            "event_type": "schema_drift",
            "missing_columns": ["sku"],
        },
    ]
    store = InMemoryTelemetryStore.from_payload(rows)
    assert len(store.get_events("execution", run_id="RUN-A")) == 1
    assert store.get_events("execution", run_id="RUN-A")[0]["batch_id"] == "RUN-A"
    assert len(store.get_events("schema", run_id="RUN-A")) == 1
    assert len(store.get_events("anomalies", run_id="RUN-B")) == 1
    assert store.get_events("anomalies", run_id="RUN-A") == []


def test_telemetry_events_include_run_id_and_utc_timestamp(monkeypatch):
    captured = []
    monkeypatch.setattr(telemetry, "write_json_event", lambda folder, event: captured.append((folder, event)))

    telemetry.log_execution_event("RUN-42", "s1", "a1", "p", "silver", "SUCCESS", 1.2)
    telemetry.log_lineage_event("RUN-42", "s1", "a1", ["brz"], "slv", "op", pipeline_name="p", stage_name="silver")
    telemetry.quarantine_record("RUN-42", "s1", "a1", "p", "raw.csv", "NULL_PK", {}, False, "NOT_ATTEMPTED", stage_name="bronze")

    for _, ev in captured:
        assert ev["run_id"] == "RUN-42"
        assert ev["batch_id"] == "RUN-42"
        assert "T" in ev["timestamp"]
    assert captured[1][1]["pipeline_name"] == "p"
    assert captured[1][1]["stage_name"] == "silver"
    assert captured[2][1]["stage_name"] == "bronze"


def test_timestamp_sort_key_handles_legacy_and_iso():
    legacy = nodes._timestamp_sort_key("2027-01-01 12:00:00.000000")
    iso_later = nodes._timestamp_sort_key("2027-01-01T12:05:00+00:00")
    iso_earlier = nodes._timestamp_sort_key("2027-01-01T11:55:00Z")
    assert iso_earlier < legacy < iso_later


def test_stage_context_scopes_by_artifact_id_for_shared_stage_run():
    payload = [
        {"batch_id": "b1", "stage_run_id": "s_shared", "artifact_id": "a_prod", "event_type": "execution", "pipeline_name": "bronze_products_pipeline"},
        {"batch_id": "b1", "stage_run_id": "s_shared", "artifact_id": "a_cust", "event_type": "execution", "pipeline_name": "bronze_customers_pipeline"},
        {"batch_id": "b1", "stage_run_id": "s_shared", "artifact_id": "a_cust", "event_type": "schema_drift", "pipeline_name": "bronze_customers_pipeline"},
        {"batch_id": "b1", "stage_run_id": "s_shared", "artifact_id": "a_prod", "event_type": "lineage", "downstream_table": "bronze.brz_products"},
    ]
    ctx = nodes.get_stage_context("s_shared", artifact_id="a_prod", telemetry_events=payload)
    assert len(ctx["execution"]) == 1
    assert ctx["execution"][0]["pipeline_name"] == "bronze_products_pipeline"
    assert len(ctx["lineage"]) == 1
    assert ctx["lineage"][0]["downstream_table"] == "bronze.brz_products"


def test_call_llm_respects_reasoning_flag(monkeypatch):
    monkeypatch.setenv("RCA_MOCK_MODE", "false")
    monkeypatch.setenv("RCA_LLM_PROVIDER", "openrouter")
    calls = []

    class FakeCompletions:
        def create(self, **kwargs):
            calls.append(kwargs)
            return types.SimpleNamespace(
                choices=[types.SimpleNamespace(message=types.SimpleNamespace(content='{"status":"resolved"}'))]
            )

    monkeypatch.setattr(
        nodes,
        "_get_client",
        lambda: types.SimpleNamespace(chat=types.SimpleNamespace(completions=FakeCompletions())),
    )

    monkeypatch.setenv("RCA_LLM_REASONING", "false")
    nodes._call_llm("hello", role="detective")
    assert "extra_body" not in calls[-1]

    monkeypatch.setenv("RCA_LLM_REASONING", "true")
    nodes._call_llm("hello", role="detective")
    assert calls[-1]["extra_body"] == {"reasoning": {"enabled": True}}


def test_axet_llm_uses_flow_model_and_messages(monkeypatch):
    from langchain_core.messages import HumanMessage, SystemMessage

    monkeypatch.setenv("RCA_MOCK_MODE", "false")
    monkeypatch.setenv("RCA_LLM_PROVIDER", "axet")
    monkeypatch.setenv("RCA_LLM_MODEL", "must-not-override-flow-model")
    calls = []

    class FakeLLM:
        def invoke(self, messages):
            calls.append(messages)
            return types.SimpleNamespace(content=[{"text": '{"status":'}, {"text": '"resolved"}'}])

    def fake_get_llm(**kwargs):
        assert kwargs == {"temperature": 0}
        return FakeLLM()

    monkeypatch.setitem(sys.modules, "axet_enabler", types.SimpleNamespace(get_llm=fake_get_llm))
    monkeypatch.setattr(nodes, "_get_client", lambda: pytest.fail("Unexpected OpenRouter call"))

    text, mode = nodes._call_llm("user request", role="detective", system_prompt="system rules")
    assert (text, mode) == ('{"status":"resolved"}', "live")
    assert isinstance(calls[0][0], SystemMessage)
    assert calls[0][0].content == "system rules"
    assert isinstance(calls[0][1], HumanMessage)
    assert calls[0][1].content == "user request"


def test_axet_llm_failures_do_not_fallback(monkeypatch):
    monkeypatch.setenv("RCA_MOCK_MODE", "false")
    monkeypatch.setenv("RCA_LLM_PROVIDER", "axet")
    monkeypatch.setattr(nodes, "_get_client", lambda: pytest.fail("Unexpected OpenRouter call"))
    monkeypatch.setitem(sys.modules, "axet_enabler", None)
    with pytest.raises(RuntimeError, match="aXet LLM integration is unavailable"):
        nodes._call_llm("request", role="detective")

    def fail_request(**kwargs):
        raise RuntimeError("sensitive provider detail")

    monkeypatch.setitem(sys.modules, "axet_enabler", types.SimpleNamespace(get_llm=fail_request))
    with pytest.raises(RuntimeError, match="aXet LLM request failed") as error:
        nodes._call_llm("request", role="detective")
    assert "sensitive provider detail" not in str(error.value)

    fake = types.SimpleNamespace(get_llm=lambda **kwargs: types.SimpleNamespace(
        invoke=lambda messages: types.SimpleNamespace(content=[])
    ))
    monkeypatch.setitem(sys.modules, "axet_enabler", fake)
    with pytest.raises(RuntimeError, match="empty or unsupported response"):
        nodes._call_llm("request", role="detective")


def test_mock_and_unknown_provider_do_not_call_live_llm(monkeypatch):
    monkeypatch.setenv("RCA_LLM_PROVIDER", "invalid")
    monkeypatch.setattr(nodes, "_get_client", lambda: pytest.fail("Unexpected OpenRouter call"))
    monkeypatch.setenv("RCA_MOCK_MODE", "true")
    _, mode = nodes._call_llm("request", role="detective")
    assert mode == "mock"

    monkeypatch.setenv("RCA_MOCK_MODE", "false")
    with pytest.raises(ValueError, match="Unsupported RCA_LLM_PROVIDER"):
        nodes._call_llm("request", role="detective")


def test_graph_returns_no_incident_cleanly_without_adapter_errors():
    payload = [
        {"run_id": "RUN-OK", "stage_run_id": "s1", "artifact_id": "a1", "event_type": "execution", "status": "SUCCESS", "timestamp": "2027-01-01T12:00:00Z"},
    ]
    result = build_graph().invoke({"run_id": "RUN-OK", "telemetry_events": payload})
    assert result["incident_type"] == "none"
    assert result["root_cause_report"]["status"] == "no_incident"
    assert result["verification"] == {}


def test_axet_handle_message_with_sql_payload_and_run_scoping(monkeypatch):
    monkeypatch.setenv("RCA_MOCK_MODE", "true")

    payload = [
        # Later unrelated run (must be ignored when run_id="RUN-001")
        {"run_id": "RUN-OLD", "stage_run_id": "s_old", "artifact_id": "a_old", "event_type": "anomaly", "timestamp": "2027-01-02T12:00:00Z", "pipeline_name": "gold_date_pipeline", "stage_name": "gold", "anomaly_type": "LOW_ROW_COUNT"},
        # Target failed run with upstream lineage
        {"run_id": "RUN-001", "stage_run_id": "s_gold", "artifact_id": "a_gold", "event_type": "anomaly", "timestamp": "2027-01-01T12:00:00Z", "pipeline_name": "gold_products_pipeline", "stage_name": "gold", "anomaly_type": "NEGATIVE_BUSINESS_METRIC", "details": {"metric_column": "weight_grams", "failed_rows": 100}},
        {"run_id": "RUN-001", "stage_run_id": "s_gold", "artifact_id": "a_gold", "event_type": "lineage", "timestamp": "2027-01-01T12:00:00Z", "upstream_tables": ["silver.slv_products"], "downstream_table": "gold.gld_products"},
        {"run_id": "RUN-001", "stage_run_id": "s_slv", "artifact_id": "a_slv", "event_type": "lineage", "timestamp": "2027-01-01T11:59:00Z", "upstream_tables": ["bronze.brz_products"], "downstream_table": "silver.slv_products", "source_file": "rca_agent/pipelines/ecommerce_dim/silver.py"},
    ]

    class SourceOnlyAdapter:
        def load_events(self, folder_name):
            raise AssertionError("Should not call load_events when payload is provided")

        def get_source_code(self, source_file, pipeline_name=None):
            return '40: -F.regexp_replace(F.col("weight_grams"), "g", "").cast(IntegerType())'

    monkeypatch.setattr(nodes, "get_adapter", lambda: SourceOnlyAdapter())

    msg = {"incident_id": "INC-001", "run_id": "RUN-001", "payload": payload}
    response = axet_entrypoint.handle_message(msg, node_id="node-rca-1")

    # Verify strict JSON round-trip
    json.dumps(response)
    assert response["node_id"] == "node-rca-1"
    rca = response["rca_result"]
    assert rca["incident_id"] == "INC-001"
    assert rca["run_id"] == "RUN-001"
    assert rca["status"] == "resolved"
    assert rca["failed_stage"] == "silver"
    assert rca["failed_table"] == "silver.slv_products"
    assert rca["llm_mode"] == "mock"
    assert isinstance(rca["evidence"], list) and len(rca["evidence"]) > 0
    assert rca["recommendations"]["fix_action"] == "patch_and_rerun"
    assert isinstance(rca["confidence"], int)


def test_axet_handle_message_no_incident_and_invalid_msg():
    healthy = axet_entrypoint.handle_message(
        {
            "run_id": "RUN-HEALTHY",
            "payload": [{"run_id": "RUN-HEALTHY", "event_type": "execution", "status": "SUCCESS"}],
        },
        node_id="node-1",
    )
    assert healthy["rca_result"]["status"] == "no_incident"
    assert healthy["rca_result"]["confidence"] is None

    bad = axet_entrypoint.handle_message("not-json", node_id="node-1")
    assert bad["rca_result"]["status"] == "error"
    assert bad["rca_result"]["confidence"] is None


def test_explicit_incident_in_state_is_honored(monkeypatch):
    monkeypatch.setenv("RCA_MOCK_MODE", "true")

    class SourceOnlyAdapter:
        def load_events(self, folder_name):
            raise AssertionError("Should not scan local adapter when payload is provided")

        def get_source_code(self, source_file, pipeline_name=None):
            return None

    monkeypatch.setattr(nodes, "get_adapter", lambda: SourceOnlyAdapter())
    explicit_incident = {
        "run_id": "RUN-EXP",
        "stage_run_id": "s_exp",
        "artifact_id": "a_exp",
        "event_type": "execution",
        "status": "FAILED",
        "pipeline_name": "silver_customers_pipeline",
        "stage_name": "silver",
        "details": {"error": "AnalysisException: column missing"},
    }
    payload = [
        {"run_id": "RUN-EXP", "stage_run_id": "s_exp", "artifact_id": "a_exp", "event_type": "lineage", "upstream_tables": ["bronze.brz_customers"], "downstream_table": "silver.slv_customers"},
    ]
    res = build_graph().invoke({"incident": explicit_incident, "telemetry_events": payload})
    assert res["incident_type"] == "failure"
    assert res["incident"]["pipeline_name"] == "silver_customers_pipeline"
    assert res["root_cause_report"]["status"] == "resolved"
