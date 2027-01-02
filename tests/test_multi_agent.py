import types

import pytest

from rca_agent.adapters import (
    DatabricksAdapter,
    FabricAdapter,
    LocalAdapter,
    get_adapter,
)
from rca_agent.agent.graph import build_graph
from rca_agent.agent import nodes
from rca_agent.observability import telemetry, wrappers
from rca_agent.pipelines.ecommerce_dim.silver import load_silver_products


def _make_fake_adapter(anomalies=None, executions=None, lineage=None, schema=None, source_code=None):
    by_folder = {
        "anomalies": anomalies or [],
        "execution": executions or [],
        "lineage": lineage or [],
        "schema": schema or [],
    }

    class FakeAdapter:
        name = "fake"

        def load_events(self, folder_name: str) -> list[dict]:
            return list(by_folder.get(folder_name, []))

        def get_source_code(self, source_file, pipeline_name=None):
            return source_code

    return FakeAdapter()


def test_source_file_capture_and_telemetry(monkeypatch):
    sf = wrappers._get_source_file(load_silver_products)
    assert sf == "rca_agent/pipelines/ecommerce_dim/silver.py"

    captured = []
    monkeypatch.setattr(telemetry, "write_json_event", lambda folder, event: captured.append((folder, event)))
    telemetry.log_execution_event("b", "s", "a", "p", "silver", "SUCCESS", 1.0, row_count=5, source_file=sf)
    telemetry.log_lineage_event("b", "s", "a", ["brz"], "slv", "op", source_file=sf)
    telemetry.log_execution_event("b", "s", "a", "p", "silver", "SUCCESS", 1.0)

    assert captured[0][1]["source_file"] == sf
    assert captured[1][1]["source_file"] == sf
    assert captured[2][1]["source_file"] is None


def test_platform_adapters(monkeypatch):
    local = get_adapter("local")
    dbx = get_adapter("databricks")
    fab = get_adapter("fabric")

    assert isinstance(local, LocalAdapter)
    assert isinstance(dbx, DatabricksAdapter)
    assert isinstance(fab, FabricAdapter)

    numbered = local.get_source_code("rca_agent/pipelines/ecommerce_dim/silver.py")
    assert numbered is not None and numbered.startswith("1: ")

    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    with pytest.raises(ValueError, match="DATABRICKS_HOST"):
        dbx._require_credentials()

    with pytest.raises(NotImplementedError):
        fab.load_events("execution")
    with pytest.raises(NotImplementedError):
        fab.get_source_code("x.py")
    with pytest.raises(NotImplementedError):
        fab.trigger_pipeline("ecommerce_dimensions")


def test_json_parsing_and_compaction():
    assert nodes._parse_llm_json('{"a": 1}') == {"a": 1}
    assert nodes._parse_llm_json('```json\n{"a": 2}\n```') == {"a": 2}
    assert nodes._parse_llm_json('Note: {"a": 3} done') == {"a": 3}
    assert nodes._parse_llm_json("invalid") == {}

    assert nodes._parse_continue_search('{"status": "investigating"}') is True
    assert nodes._parse_continue_search('{"status": "resolved"}') is False
    assert nodes._parse_continue_search('{"continue_search": true}') is True
    assert nodes._parse_continue_search('{"continue_search": false}') is False

    big_err = "LINE\n" * 500 + "AnalysisException: boom"
    compact = nodes._compact_evidence([{"execution": [], "anomalies": [{"details": {"error": big_err}}]}])
    assert "execution" not in compact
    assert "...[truncated]..." in compact
    assert "AnalysisException: boom" in compact


def test_blast_radius_and_grounding(monkeypatch):
    lineage = [
        {"batch_id": "b1", "stage_run_id": "s1", "artifact_id": "a1", "upstream_tables": ["raw"], "downstream_table": "bronze.brz_products"},
        {"batch_id": "b1", "stage_run_id": "s2", "artifact_id": "a2", "upstream_tables": ["bronze.brz_products"], "downstream_table": "silver.slv_products"},
        {"batch_id": "b1", "stage_run_id": "s3", "artifact_id": "a3", "upstream_tables": ["silver.slv_products"], "downstream_table": "gold.gld_products"},
        {"batch_id": "b1", "stage_run_id": "s4", "artifact_id": "a4", "upstream_tables": ["gold.gld_products"], "downstream_table": "gold.rpt_sales"},
    ]
    monkeypatch.setattr(nodes, "get_adapter", lambda: _make_fake_adapter(lineage=lineage))

    assert nodes._compute_blast_radius("silver.slv_products", "b1") == [
        "gold.gld_products",
        "gold.rpt_sales",
    ]

    state = {
        "evidence": [{"lineage": lineage}],
        "root_cause_report": {"origin": {"table": "silver.slv_products"}},
        "fix_proposal": {"before": '-F.regexp_replace(F.col("weight_grams"), "g", "")'},
    }
    good = nodes._ground_evidence(state, source_code='40: -F.regexp_replace(F.col("weight_grams"), "g", "")')
    assert good["all_passed"] is True

    bad_code = nodes._ground_evidence(state, source_code='40: F.regexp_replace(F.col("weight_grams"), "g", "")')
    assert bad_code["fix_snippet_matches_code"] is False
    assert bad_code["all_passed"] is False

    state["root_cause_report"]["origin"]["table"] = "silver.nonexistent"
    bad_tbl = nodes._ground_evidence(state, source_code='40: -F.regexp_replace(F.col("weight_grams"), "g", "")')
    assert bad_tbl["origin_table_exists"] is False
    assert bad_tbl["all_passed"] is False


    state["fix_proposal"]["before"] = ""
    no_patch = nodes._ground_evidence(state, source_code='40: x = 1')
    assert no_patch["fix_snippet_matches_code"] is None
    assert no_patch["all_passed"] is False  # because table was still nonexistent

    state["root_cause_report"]["origin"]["table"] = "silver.slv_products"
    no_patch_ok = nodes._ground_evidence(state, source_code='40: x = 1')
    assert no_patch_ok["fix_snippet_matches_code"] is None
    assert no_patch_ok["all_passed"] is True


def test_shared_stage_run_id_prioritizes_matching_table(monkeypatch):
    lineage = [
        {"batch_id": "b1", "stage_run_id": "s_gold", "artifact_id": "a_g", "upstream_tables": ["silver.slv_brands", "silver.slv_category", "silver.slv_products"], "downstream_table": "gold.gld_products"},
        {"batch_id": "b1", "stage_run_id": "s_slv", "artifact_id": "a_sb", "upstream_tables": ["bronze.brz_brands"], "downstream_table": "silver.slv_brands"},
        {"batch_id": "b1", "stage_run_id": "s_slv", "artifact_id": "a_sc", "upstream_tables": ["bronze.brz_category"], "downstream_table": "silver.slv_category"},
        {"batch_id": "b1", "stage_run_id": "s_slv", "artifact_id": "a_sp", "upstream_tables": ["bronze.brz_products"], "downstream_table": "silver.slv_products"},
    ]
    monkeypatch.setattr(nodes, "get_adapter", lambda: _make_fake_adapter(lineage=lineage))

    state = {
        "incident": {"batch_id": "b1", "pipeline_name": "gold_products_pipeline"},
        "current_lineage": lineage[0],
        "lineage_queue": [],
        "visited_stage_runs": ["s_gold:gold.gld_products"],
    }
    queue, visited = nodes._discover_upstream(state)
    queued_tables = [item["downstream_table"] for item in queue]
    assert queued_tables == ["silver.slv_products"]
    assert "s_slv:silver.slv_products" in visited


def test_resolved_status_exits_to_remediation_immediately(monkeypatch):
    anomalies = [
        {
            "batch_id": "b1",
            "stage_run_id": "s_gold",
            "artifact_id": "a_gold",
            "event_type": "anomaly",
            "timestamp": "2026-12-31 12:00:00",
            "pipeline_name": "gold_products_pipeline",
            "stage_name": "gold",
            "anomaly_type": "NEGATIVE_BUSINESS_METRIC",
            "details": {"metric_column": "weight_grams", "failed_rows": 50000},
        }
    ]
    lineage = [
        {"batch_id": "b1", "stage_run_id": "s_gold", "artifact_id": "a_gold", "upstream_tables": ["silver.slv_products"], "downstream_table": "gold.gld_products"},
        {"batch_id": "b1", "stage_run_id": "s_silver", "artifact_id": "a_silver", "upstream_tables": ["bronze.brz_products"], "downstream_table": "silver.slv_products"},
    ]
    monkeypatch.setattr(
        nodes,
        "get_adapter",
        lambda: _make_fake_adapter(anomalies=anomalies, lineage=lineage, source_code="40: x = 1"),
    )

    roles_called = []
    def fake_call_llm(prompt, role, context=None, system_prompt=None):
        roles_called.append(role)
        if role == "detective":
            return (
                '{"status":"resolved","summary":"Found immediately",'
                '"root_cause":"Root cause at gold referencing status: investigating in prose",'
                '"evidence":["e1"],"origin":{"pipeline":"gold_products_pipeline",'
                '"stage":"gold","table":"gold.gld_products","columns":["weight_grams"]}}',
                "live",
            )
        if role == "remediation":
            return '{"summary":"fix","file_path":"gold.py","location":"l1","fix_action":"inspect_and_rerun","before":"","after":"","rerun_stages":["gold"],"explanation":"e"}', "live"
        return '{"verdict":"verified","confidence":90,"risk":"low","decision":"auto_alert","verification_sql":"SELECT 1","notes":"ok"}', "live"

    monkeypatch.setattr(nodes, "_call_llm", fake_call_llm)
    res = build_graph().invoke({})
    assert roles_called == ["detective", "remediation", "verifier"], f"Unexpected order: {roles_called}"
    assert res["continue_search"] is False
    assert res["root_cause_report"]["status"] == "resolved"


def test_verifier_policy_overrides(monkeypatch):
    monkeypatch.setenv("RCA_MOCK_MODE", "true")
    lineage = [
        {"batch_id": "b1", "stage_run_id": "s1", "artifact_id": "a1", "upstream_tables": ["raw"], "downstream_table": "silver.slv_products"},
        {"batch_id": "b1", "stage_run_id": "s2", "artifact_id": "a2", "upstream_tables": ["silver.slv_products"], "downstream_table": "gold.t1"},
        {"batch_id": "b1", "stage_run_id": "s3", "artifact_id": "a3", "upstream_tables": ["gold.t1"], "downstream_table": "gold.t2"},
        {"batch_id": "b1", "stage_run_id": "s4", "artifact_id": "a4", "upstream_tables": ["gold.t2"], "downstream_table": "gold.t3"},
    ]
    monkeypatch.setattr(
        nodes,
        "get_adapter",
        lambda: _make_fake_adapter(lineage=lineage, source_code="40: x = 1"),
    )

    state = {
        "incident": {"batch_id": "b1", "pipeline_name": "silver_products_pipeline", "stage_name": "silver"},
        "evidence": [{"lineage": lineage}],
        "root_cause_report": {"origin": {"table": "silver.slv_products", "pipeline": "silver_products_pipeline"}},
        "fix_proposal": {"before": "hallucinated_code_line()", "file_path": "silver.py"},
    }
    ver = nodes.verify(state)["verification"]
    assert ver["grounding"]["all_passed"] is False
    assert ver["confidence"] <= 60
    assert ver["verdict"] == "insufficient_evidence"
    assert ver["decision"] == "needs_more_evidence"
    assert ver["blast_radius"] == ["gold.t1", "gold.t2", "gold.t3"]


def test_full_three_agent_graph_mock_mode(monkeypatch):
    monkeypatch.setenv("RCA_MOCK_MODE", "true")
    anomalies = [
        {
            "batch_id": "b1",
            "stage_run_id": "s_gold",
            "artifact_id": "a_gold",
            "event_type": "anomaly",
            "timestamp": "2026-12-31 12:00:00",
            "pipeline_name": "gold_products_pipeline",
            "stage_name": "gold",
            "anomaly_type": "NEGATIVE_BUSINESS_METRIC",
            "details": {"metric_column": "weight_grams", "failed_rows": 50000},
        }
    ]
    lineage = [
        {"batch_id": "b1", "stage_run_id": "s_gold", "artifact_id": "a_gold", "upstream_tables": ["silver.slv_products"], "downstream_table": "gold.gld_products"},
        {"batch_id": "b1", "stage_run_id": "s_silver", "artifact_id": "a_silver", "upstream_tables": ["bronze.brz_products"], "downstream_table": "silver.slv_products", "source_file": "rca_agent/pipelines/ecommerce_dim/silver.py"},
    ]
    monkeypatch.setattr(
        nodes,
        "get_adapter",
        lambda: _make_fake_adapter(
            anomalies=anomalies,
            lineage=lineage,
            source_code='40: -F.regexp_replace(F.col("weight_grams"), "g", "").cast(IntegerType())',
        ),
    )

    result = build_graph().invoke({})
    assert result["llm_mode"] == "mock"
    assert result["root_cause_report"]["status"] == "resolved"
    assert result["root_cause_report"]["origin"]["table"] == "silver.slv_products"
    assert result["fix_proposal"]["fix_action"] == "patch_and_rerun"
    assert result["verification"]["verdict"] == "verified"
    assert result["verification"]["blast_radius"] == ["gold.gld_products"]
    assert result["verification"]["grounding"]["all_passed"] is True
    assert set(result["visited_stage_runs"]) == {
        "s_gold:gold.gld_products",
        "s_silver:silver.slv_products",
    }


def test_call_llm_uses_system_and_user_messages(monkeypatch):
    monkeypatch.setenv("RCA_MOCK_MODE", "false")
    monkeypatch.setenv("RCA_LLM_PROVIDER", "openrouter")
    captured = []

    class FakeCompletions:
        def create(self, model, messages, extra_body=None):
            captured.append(messages)
            return types.SimpleNamespace(
                choices=[types.SimpleNamespace(message=types.SimpleNamespace(content='{"status":"resolved"}'))]
            )

    monkeypatch.setattr(
        nodes,
        "_get_client",
        lambda: types.SimpleNamespace(chat=types.SimpleNamespace(completions=FakeCompletions())),
    )

    text, mode = nodes._call_llm("user payload", role="detective", system_prompt="system rules")
    assert mode == "live"
    assert text == '{"status":"resolved"}'
    assert captured[0] == [
        {"role": "system", "content": "system rules"},
        {"role": "user", "content": "user payload"},
    ]
