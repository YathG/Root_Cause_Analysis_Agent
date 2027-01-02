# Root Cause Analysis (RCA) AI Agent and Data Pipeline Project

This repository contains a prototype Root Cause Analysis (RCA) AI Agent that works with PySpark medallion pipelines. The codebase uses a standard Python package (`rca_agent`) with local and Databricks adapters. The AI agent is built using LangGraph.

---

## Architecture & Package Structure

The project is structured as follows:

```
.
├── config.yaml                  # Global configuration (Local vs Databricks profiles)
├── .env.example                 # Template for environment variables (API keys)
├── .gitignore                   # Excludes runtime data and logs from version control
├── requirements.txt             # Project dependencies
├── run_orchestrator.py          # Entrypoint script to run registered data pipelines
├── run_agent.py                 # Entrypoint script to run the LangGraph RCA Agent
│
├── rca_agent/                   # Core Python Package
│   ├── __init__.py
│   │
│   ├── config/                  # Configuration Management
│   │   ├── __init__.py
│   │   └── settings.py          # Unified config/env variable loader
│   │
│   ├── utils/                   # Spark Utilities
│   │   ├── __init__.py
│   │   └── spark.py             # Local/Remote SparkSession builder with Delta Lake patching
│   │
│   ├── observability/           # DataOps Telemetry
│   │   ├── __init__.py
│   │   ├── telemetry.py         # JSON logger (lineage, schema drift, anomalies)
│   │   └── wrappers.py          # Observability wrappers for Bronze/Silver/Gold pipeline runs
│   │
│   ├── agent/                   # LangGraph RCA Agent
│   │   ├── __init__.py
│   │   ├── state.py             # PipelineState schema definition
│   │   ├── nodes.py             # Agent node operations (investigate, move upstream)
│   │   └── graph.py             # LangGraph compiler
│   │
│   └── pipelines/               # PySpark Data Pipelines (Extensible)
│       ├── __init__.py
│       ├── base.py              # Base class/registration interface for pipelines
│       ├── ecommerce_dim/       # E-Commerce dimensions pipeline (Bronze -> Silver -> Gold)
│       └── ecommerce_fact/      # E-Commerce facts pipeline (Bronze -> Silver -> Gold)
│
└── tests/                       # Pytest unit tests
    ├── conftest.py
    └── test_pipelines.py
```

---

## Getting Started

### 1. Installation
Clone the repository and install dependencies locally:
```bash
pip install -r requirements.txt
```

### 2. Configure Environment Variables
Copy `.env.example` to `.env`:
```bash
cp .env.example .env
```
Choose the LLM mode appropriate to your environment:

- **Mock:** Set `RCA_MOCK_MODE=true` for deterministic offline responses.
- **aXet.flows live:** Enable aXet LLM on the Python Agent node, select the approved project and model, and set `RCA_MOCK_MODE=false` and `RCA_LLM_PROVIDER=axet`. The aXet runtime must provide `axet_enabler`. The node's model selection is used; `RCA_LLM_MODEL` does not override it.
- **OpenRouter live (only where explicitly approved):** Set `RCA_MOCK_MODE=false`, `RCA_LLM_PROVIDER=openrouter`, and `OPENROUTER_API_KEY` using your approved secret-management process. Existing OpenRouter users must now explicitly select this provider. Hackathon participants should follow their platform's approved integration policy.

The default live provider is `axet`; no automatic provider or mock fallback occurs if a live call fails. Never commit credentials or put them in flow messages.

### aXet.flows live integration check

Set the Python Agent entrypoint to `axet_entrypoint.py`, select aXet LLM in the node, and configure its environment variables:

```json
{"RCA_MOCK_MODE":"false","RCA_LLM_PROVIDER":"axet","RCA_ENVIRONMENT":"local"}
```

Deploy the current Git revision and test with **synthetic, non-sensitive telemetry**. In the observed Python Agent runtime, inspect `msg.payload.rca_result`: `llm_mode: "live"` indicates the handler completed using a live provider; `status: "error"` indicates a failure. Confirm actual model usage and auditing with platform records. The flow may make multiple sequential model calls, so its timeout must cover the complete investigation.

The agent sends incident telemetry and, when available, source code to the selected LLM. Confirm that the data and runtime comply with platform policy before using real incidents. Verification and status handling remain prototype functionality; human review is required.

### 3. Profile Setup (`config.yaml`)
Review `config.yaml`.
* **Local Run**: Set `environment: local`. Local directories will be created under `RCA_Logging_Artifacts/` and `./data/spark-warehouse/` for Delta/Parquet tables.
* **Databricks Run**: Set `environment: databricks`. The codebase automatically routes paths to Unity Catalog (`catalog_name.schema.table`) and loads keys using Databricks Secrets scope.

---

## Executing the Code

### Running Data Pipelines
Run the orchestrator script to execute a registered medallion data pipeline (e.g. `ecommerce_dimensions` or `ecommerce_facts`):
```bash
python run_orchestrator.py --pipeline ecommerce_dimensions
```
For Databricks jobs, you can pass parameters or use Databricks widgets `pipeline` and `batch_id`.

### Running the RCA AI Agent
Once your data pipeline has generated telemetry logs (schema changes, execution details, quarantine, lineage), you can run the LangGraph RCA Agent:
```bash
python run_agent.py
```
The agent automatically:
1. Scans telemetry logs for the latest failure or anomaly.
2. Formulates a graph traversal queue mapping upstream dependencies using lineage logs.
3. Queries the LLM investigator to decide whether to check upstream tables.
4. Stops and returns a final diagnosis once the root cause is isolated.

---

## How to Register Custom Data Pipelines

This project is built to be **fully extensible**. You can add any custom pipeline and run the RCA agent on it out of the box.

1. **Inherit `BasePipeline`**: Create a subclass of `BasePipeline` from `rca_agent.pipelines.base`.
2. **Implement Medallion Stages**: Implement `run_bronze`, `run_silver`, and `run_gold` using the observability wrappers under `rca_agent.observability.wrappers`.
3. **Register**: Annotate your class with `@register_pipeline`.

Example:
```python
from rca_agent.pipelines import BasePipeline, register_pipeline

@register_pipeline
class MyCustomPipeline(BasePipeline):
    @property
    def name(self) -> str:
        return "my_custom_pipeline"

    def run_bronze(self, spark, batch_id, stage_run_id):
        # Ingest raw files with observability wrappers
        pass

    def run_silver(self, spark, batch_id, stage_run_id):
        # Transform/clean tables
        pass

    def run_gold(self, spark, batch_id, stage_run_id):
        # Create final business metrics
        pass
```

---

## Local Spark session Monkey-Patching

To allow 100% compatibility with Databricks Unity Catalog 3-level namespaces (`catalog.database.table`) during local development, `rca_agent/utils/spark.py` monkey-patches PySpark's table resolution methods:
- `spark.table("catalog.schema.table")` translates to local database namespace `schema.table`.
- `spark.sql(...)` replaces catalog paths dynamically.
- `df.write.saveAsTable("catalog.schema.table")` saves locally to `schema.table`.
This allows the same business logic to run locally or in the cloud without modifying query strings.
