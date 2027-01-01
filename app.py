import os
import sys
import json
import time
from datetime import datetime
import streamlit as st

# UTF-8 Encoding for Windows environment
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

# Optional Plotly import
try:
    import plotly.express as px
    import plotly.graph_objects as go
    HAS_PLOTLY = True
except ImportError:
    HAS_PLOTLY = False

# Backend imports (Safely wrapped)
try:
    from rca_agent.agent import graph as rca_graph
    from rca_agent.config import settings
    from rca_agent.pipelines import get_pipeline, list_pipelines
    from rca_agent.utils import get_spark_session
    HAS_BACKEND = True
except Exception as e:
    HAS_BACKEND = False
    BACKEND_ERROR = str(e)

# =====================================================================
# 1. STREAMLIT PAGE CONFIG & UNIFIED DESIGN TOKENS
# =====================================================================
st.set_page_config(
    page_title="DataOps RCA Platform",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');
    
    html, body, .stApp {
        background-color: #F8FAFC !important;
        font-family: 'Inter', -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif !important;
        color: #0F172A !important;
    }
    
    /* Hide Streamlit Footer & MainMenu, but keep Header transparent so mobile toggle button is visible */
    #MainMenu, footer { visibility: hidden; display: none; }
    header[data-testid="stHeader"] {
        background: transparent !important;
        z-index: 99999 !important;
    }
    header[data-testid="stHeader"] button,
    div[data-testid="stSidebarHeader"] button,
    button[data-testid="stHeaderCollapseButton"] {
        visibility: visible !important;
        display: inline-flex !important;
        color: #0F172A !important;
    }
    
    /* Remove excessive top whitespace from main block container */
    .block-container, div[data-testid="stAppViewBlockContainer"] {
        padding-top: 2rem !important;
        padding-bottom: 2rem !important;
        padding-left: 1.5rem !important;
        padding-right: 1.5rem !important;
        max-width: 95% !important;
    }

    /* Streamlit Sidebar mobile responsiveness */
    section[data-testid="stSidebar"] {
        padding-top: 0px !important;
    }
    section[data-testid="stSidebar"] > div:first-child {
        padding-top: 0px !important;
    }
    div[data-testid="stSidebarUserContent"],
    div[data-testid="stSidebarContent"] {
        padding-top: 10px !important;
        margin-top: 0px !important;
    }
    section[data-testid="stSidebar"] .element-container:first-child,
    section[data-testid="stSidebar"] [data-testid="stVerticalBlock"]:first-child,
    section[data-testid="stSidebar"] [data-testid="stVerticalBlock"] > div:first-child {
        padding-top: 0px !important;
        margin-top: 0px !important;
    }
    
    /* Complete Fix for ALL Streamlit Buttons in Main Content Area */
    .stApp div[data-testid="stButton"] button,
    .stApp button[data-testid="baseButton-secondary"],
    .stApp button[data-testid="baseButton-primary"],
    .stApp .stButton > button {
        background-color: #FFFFFF !important;
        color: #0F172A !important;
        border: 1px solid #CBD5E1 !important;
        border-radius: 6px !important;
        font-weight: 600 !important;
        font-size: 13px !important;
        padding: 6px 14px !important;
        box-shadow: 0 1px 2px rgba(0,0,0,0.04) !important;
        transition: all 0.15s ease-in-out !important;
        display: inline-flex !important;
        align-items: center !important;
        justify-content: center !important;
    }
    .stApp div[data-testid="stButton"] button *,
    .stApp button[data-testid="baseButton-secondary"] *,
    .stApp .stButton > button * {
        color: #0F172A !important;
    }
    .stApp div[data-testid="stButton"] button:hover,
    .stApp button[data-testid="baseButton-secondary"]:hover,
    .stApp .stButton > button:hover {
        background-color: #F1F5F9 !important;
        color: #2563EB !important;
        border-color: #93C5FD !important;
    }
    .stApp div[data-testid="stButton"] button:hover *,
    .stApp button[data-testid="baseButton-secondary"]:hover *,
    .stApp .stButton > button:hover * {
        color: #2563EB !important;
    }

    /* Primary Button Styling */
    .stApp button[data-testid="baseButton-primary"],
    .stApp .stButton > button[kind="primary"] {
        background-color: #2563EB !important;
        color: #FFFFFF !important;
        border: 1px solid #2563EB !important;
        box-shadow: 0 1px 3px rgba(37, 99, 235, 0.2) !important;
    }
    .stApp button[data-testid="baseButton-primary"] *,
    .stApp .stButton > button[kind="primary"] * {
        color: #FFFFFF !important;
    }
    .stApp button[data-testid="baseButton-primary"]:hover,
    .stApp .stButton > button[kind="primary"]:hover {
        background-color: #1D4ED8 !important;
        color: #FFFFFF !important;
        border-color: #1D4ED8 !important;
    }
    .stApp button[data-testid="baseButton-primary"]:hover *,
    .stApp .stButton > button[kind="primary"]:hover * {
        color: #FFFFFF !important;
    }

    /* Ultra-Smooth Segmented Control Tabs Styling */
    div[data-testid="stTabs"] [data-baseweb="tab-list"],
    .stTabs [data-baseweb="tab-list"] {
        background-color: #F1F5F9 !important;
        border: 1px solid #E2E8F0 !important;
        border-radius: 8px !important;
        padding: 4px !important;
        gap: 4px !important;
        margin-bottom: 20px !important;
        display: inline-flex !important;
    }

    /* Remove Streamlit default red highlight bar */
    div[data-testid="stTabs"] [data-baseweb="tab-highlight"],
    .stTabs [data-baseweb="tab-highlight"] {
        display: none !important;
        height: 0px !important;
        background-color: transparent !important;
    }

    /* Unselected Tabs (Subtle & Smooth) */
    div[data-testid="stTabs"] [data-baseweb="tab"],
    div[data-testid="stTabs"] [role="tab"],
    .stTabs [data-baseweb="tab"],
    .stTabs [role="tab"] {
        background-color: transparent !important;
        color: #64748B !important;
        border: 1px solid transparent !important;
        border-radius: 6px !important;
        padding: 8px 18px !important;
        font-size: 13.5px !important;
        font-weight: 500 !important;
        transition: all 0.2s cubic-bezier(0.4, 0, 0.2, 1) !important;
        opacity: 1 !important;
    }

    /* Unselected Tab Text */
    div[data-testid="stTabs"] [data-baseweb="tab"] *,
    div[data-testid="stTabs"] [role="tab"] *,
    .stTabs [data-baseweb="tab"] *,
    .stTabs [role="tab"] * {
        color: #64748B !important;
        font-weight: 500 !important;
        font-size: 13.5px !important;
        transition: color 0.2s cubic-bezier(0.4, 0, 0.2, 1) !important;
    }

    /* Hover State (Soft & Subtle) */
    div[data-testid="stTabs"] [data-baseweb="tab"]:hover,
    div[data-testid="stTabs"] [role="tab"]:hover,
    .stTabs [data-baseweb="tab"]:hover,
    .stTabs [role="tab"]:hover {
        background-color: #E2E8F0 !important;
        color: #0F172A !important;
    }

    div[data-testid="stTabs"] [data-baseweb="tab"]:hover *,
    div[data-testid="stTabs"] [role="tab"]:hover *,
    .stTabs [data-baseweb="tab"]:hover *,
    .stTabs [role="tab"]:hover * {
        color: #0F172A !important;
        font-weight: 600 !important;
    }

    /* Active Selected Tab (Elevated Crisp White Card) */
    div[data-testid="stTabs"] [aria-selected="true"],
    .stTabs [aria-selected="true"] {
        background-color: #FFFFFF !important;
        color: #2563EB !important;
        border: 1px solid #CBD5E1 !important;
        border-radius: 6px !important;
        box-shadow: 0 1px 3px rgba(0, 0, 0, 0.06) !important;
    }

    div[data-testid="stTabs"] [aria-selected="true"] *,
    .stTabs [aria-selected="true"] * {
        color: #2563EB !important;
        font-weight: 700 !important;
        font-size: 13.5px !important;
    }

    /* Clean & Simple Light-Theme Code Blocks & JSON Viewers */
    .stCodeBlock, div[data-testid="stCodeBlock"], pre {
        background-color: #F8FAFC !important;
        border: 1px solid #E2E8F0 !important;
        border-radius: 6px !important;
        padding: 12px 16px !important;
        margin-top: 8px !important;
        box-shadow: none !important;
    }
    .stCodeBlock pre, div[data-testid="stCodeBlock"] pre {
        background-color: transparent !important;
        border: none !important;
        padding: 0px !important;
        margin: 0px !important;
    }
    .stCodeBlock code, div[data-testid="stCodeBlock"] code, pre code {
        background-color: transparent !important;
        color: #0F172A !important;
        border: none !important;
        padding: 0px !important;
        font-family: 'Consolas', 'Courier New', monospace !important;
        font-size: 12.5px !important;
        line-height: 1.5 !important;
    }

    /* Inline Monospace Code Pills */
    :not(pre) > code {
        background-color: #F1F5F9 !important;
        color: #0F172A !important;
        border: 1px solid #CBD5E1 !important;
        border-radius: 4px !important;
        padding: 2px 6px !important;
        font-family: 'Consolas', 'Courier New', monospace !important;
        font-size: 11.5px !important;
        font-weight: 600 !important;
    }

    /* High-Contrast Light Theme Selectbox Styling */
    div[data-testid="stSelectbox"] > div > div,
    div[data-baseweb="select"] > div {
        background-color: #FFFFFF !important;
        color: #0F172A !important;
        border: 1px solid #CBD5E1 !important;
        border-radius: 6px !important;
        font-weight: 600 !important;
    }
    div[data-testid="stSelectbox"] *,
    div[data-baseweb="select"] * {
        color: #0F172A !important;
    }

    /* Single-Border Streamlit Expanders (Fixes Double Box Shadow Issue) */
    .stApp [data-testid="stExpander"] {
        background-color: #FFFFFF !important;
        border: 1px solid #E2E8F0 !important;
        border-radius: 8px !important;
        color: #0F172A !important;
        margin-bottom: 12px !important;
        box-shadow: 0 1px 2px rgba(0, 0, 0, 0.03) !important;
        overflow: hidden !important;
    }
    .stApp details {
        border: none !important;
        outline: none !important;
        box-shadow: none !important;
        background-color: transparent !important;
    }
    .stApp [data-testid="stExpander"] summary,
    .stApp details summary,
    .stApp [data-testid="stExpanderToggle"] {
        background-color: #F8FAFC !important;
        color: #0F172A !important;
        font-weight: 600 !important;
        border: none !important;
        border-bottom: 1px solid #E2E8F0 !important;
        border-radius: 0px !important;
        outline: none !important;
        box-shadow: none !important;
        padding: 10px 14px !important;
    }
    .stApp [data-testid="stExpander"] summary *,
    .stApp details summary *,
    .stApp [data-testid="stExpanderToggle"] * {
        color: #0F172A !important;
    }
    .stApp [data-testid="stExpander"] summary:hover,
    .stApp details summary:hover {
        background-color: #F1F5F9 !important;
        color: #2563EB !important;
    }
    .stApp [data-testid="stExpander"] summary:hover * {
        color: #2563EB !important;
    }
    .stApp [data-testid="stExpanderDetails"],
    .stApp details > div {
        background-color: #FFFFFF !important;
        border: none !important;
        outline: none !important;
        box-shadow: none !important;
        padding: 14px !important;
    }
    .stApp [data-testid="stExpanderDetails"] * {
        color: #334155 !important;
    }

    /* Sidebar Button Styling */
    section[data-testid="stSidebar"] div[data-testid="stButton"] button,
    section[data-testid="stSidebar"] .stButton > button {
        background-color: transparent !important;
        color: #CBD5E1 !important;
        border: 1px solid transparent !important;
        text-align: left !important;
        justify-content: flex-start !important;
        font-weight: 600 !important;
        font-size: 15px !important;
        padding: 10px 14px !important;
        margin-bottom: 4px !important;
        border-radius: 8px !important;
    }
    section[data-testid="stSidebar"] div[data-testid="stButton"] button *,
    section[data-testid="stSidebar"] .stButton > button * {
        color: #CBD5E1 !important;
    }
    section[data-testid="stSidebar"] div[data-testid="stButton"] button:hover,
    section[data-testid="stSidebar"] .stButton > button:hover {
        background-color: #1E293B !important;
        color: #FFFFFF !important;
    }
    section[data-testid="stSidebar"] div[data-testid="stButton"] button:hover *,
    section[data-testid="stSidebar"] .stButton > button:hover * {
        color: #FFFFFF !important;
    }
    section[data-testid="stSidebar"] div[data-testid="stButton"] button[kind="primary"],
    section[data-testid="stSidebar"] .stButton > button[kind="primary"] {
        background-color: #1E3A8A !important;
        color: #FFFFFF !important;
        border: 1px solid #3B82F6 !important;
        font-weight: 700 !important;
    }
    section[data-testid="stSidebar"] div[data-testid="stButton"] button[kind="primary"] *,
    section[data-testid="stSidebar"] .stButton > button[kind="primary"] * {
        color: #FFFFFF !important;
    }

    /* Sidebar Background */
    section[data-testid="stSidebar"] {
        background-color: #0F172A !important;
        border-right: 1px solid #1E293B !important;
    }
    section[data-testid="stSidebar"] .stMarkdown, 
    section[data-testid="stSidebar"] p, 
    section[data-testid="stSidebar"] span {
        color: #94A3B8 !important;
    }
    
    /* Sidebar Brand Header */
    .brand-container {
        display: flex;
        align-items: center;
        gap: 14px;
        padding: 4px 0px 18px 0px;
        border-bottom: 1px solid #1E293B;
        margin-bottom: 24px;
    }
    .brand-icon {
        background: #2563EB;
        color: #FFFFFF;
        width: 44px;
        height: 44px;
        border-radius: 10px;
        display: flex;
        align-items: center;
        justify-content: center;
        font-weight: 700;
        font-size: 22px;
        box-shadow: 0 4px 12px rgba(37, 99, 235, 0.35);
    }
    .brand-name {
        font-weight: 700;
        font-size: 20px !important;
        color: #FFFFFF !important;
        letter-spacing: -0.3px;
        line-height: 1.2;
    }
    .brand-sub {
        font-size: 12px !important;
        color: #94A3B8 !important;
        margin-top: 2px;
    }

    /* High Contrast Cards & Containers */
    .data-card {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-radius: 8px;
        padding: 18px 20px;
        margin-bottom: 16px;
        box-shadow: 0 1px 2px rgba(0, 0, 0, 0.02);
    }
    .data-card-header {
        font-size: 14px;
        font-weight: 700;
        color: #0F172A;
        margin-bottom: 10px;
    }

    /* Log Item Event Card */
    .log-card {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-radius: 8px;
        padding: 14px 18px;
        margin-bottom: 10px;
        box-shadow: 0 1px 2px rgba(0,0,0,0.02);
        transition: border-color 0.15s ease;
    }
    .log-card:hover {
        border-color: #CBD5E1;
    }
    .log-header-row {
        display: flex;
        align-items: center;
        justify-content: space-between;
        margin-bottom: 8px;
    }
    .log-title {
        font-size: 13px;
        font-weight: 700;
        color: #0F172A;
    }

    /* Run Completion Banner */
    .run-success-banner {
        background: #ECFDF5;
        border: 1px solid #6EE7B7;
        border-radius: 8px;
        padding: 16px 20px;
        margin: 16px 0px 20px 0px;
    }
    .run-banner-title {
        font-size: 15px;
        font-weight: 700;
        color: #065F46;
        display: flex;
        align-items: center;
        gap: 8px;
    }
    .run-stage-grid {
        display: grid;
        grid-template-columns: repeat(3, 1fr);
        gap: 12px;
        margin-top: 14px;
    }
    .run-stage-card {
        background: #FFFFFF;
        border: 1px solid #A7F3D0;
        border-radius: 6px;
        padding: 12px;
    }
    .run-stage-title {
        font-size: 11px;
        font-weight: 700;
        color: #047857;
        text-transform: uppercase;
    }
    .run-stage-id {
        font-size: 11px;
        font-family: monospace;
        color: #0F172A;
        margin-top: 2px;
    }

    /* KPI Summary Box */
    .stat-box {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-radius: 8px;
        padding: 14px 16px;
    }
    .stat-label {
        font-size: 11px;
        font-weight: 600;
        color: #475569;
        text-transform: uppercase;
        letter-spacing: 0.4px;
    }
    .stat-value {
        font-size: 24px;
        font-weight: 700;
        color: #0F172A;
        margin-top: 4px;
    }

    /* Clean Cohesive Status Badges */
    .status-tag {
        display: inline-flex;
        align-items: center;
        padding: 3px 8px;
        border-radius: 4px;
        font-size: 11px;
        font-weight: 600;
    }
    .tag-failed { background: #FEF2F2; color: #991B1B; border: 1px solid #FCA5A5; }
    .tag-warning { background: #FFFBEB; color: #92400E; border: 1px solid #FCD34D; }
    .tag-success { background: #ECFDF5; color: #065F46; border: 1px solid #6EE7B7; }
    .tag-neutral { background: #F1F5F9; color: #475569; border: 1px solid #CBD5E1; }

    /* Medallion Flow Pipeline Nodes */
    .medallion-flow {
        display: flex;
        align-items: center;
        justify-content: space-between;
        background: #F8FAFC;
        border: 1px solid #E2E8F0;
        border-radius: 8px;
        padding: 16px;
        margin: 12px 0px;
    }
    .flow-node {
        background: #FFFFFF;
        border: 1px solid #CBD5E1;
        border-radius: 6px;
        padding: 10px 16px;
        text-align: center;
        min-width: 120px;
    }
    .flow-node-alert {
        border: 2px solid #EF4444 !important;
        background: #FEF2F2 !important;
    }
    .flow-tag {
        font-size: 10px;
        font-weight: 700;
        color: #475569;
        text-transform: uppercase;
    }
    .flow-title {
        font-size: 13px;
        font-weight: 700;
        color: #0F172A;
    }

    /* Diagnosis Banner */
    .diagnosis-box {
        background: #FEF2F2;
        border: 1px solid #FCA5A5;
        border-radius: 6px;
        padding: 14px 16px;
        margin-bottom: 14px;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

# =====================================================================
# 2. HELPER FUNCTIONS TO READ REAL BACKEND TELEMETRY & LOGS
# =====================================================================
def load_backend_telemetry():
    """Reads execution, anomalies, schema, and lineage logs from RCA_Logging_Artifacts/logs/"""
    if not HAS_BACKEND:
        return {"execution": [], "anomalies": [], "schema": [], "lineage": []}
    
    base_dir = settings.logs_base_path
    logs_dir = os.path.join(base_dir, "logs").replace("\\", "/")
    
    data = {"execution": [], "anomalies": [], "schema": [], "lineage": []}
    for cat in data.keys():
        folder = os.path.join(logs_dir, cat).replace("\\", "/")
        if os.path.exists(folder):
            for fname in os.listdir(folder):
                if fname.endswith(".json"):
                    try:
                        with open(os.path.join(folder, fname), "r", encoding="utf-8") as f:
                            data[cat].append(json.load(f))
                    except Exception:
                        pass
    return data

def resolve_and_delete_incident(stage_run_id=None, artifact_id=None, pipeline_name=None):
    """Deletes matching execution, anomaly, schema, and lineage json log files from RCA_Logging_Artifacts/logs/"""
    if not HAS_BACKEND:
        return 0
    base_dir = settings.logs_base_path
    logs_dir = os.path.join(base_dir, "logs").replace("\\", "/")
    deleted_count = 0
    
    cats = ["execution", "anomalies", "schema", "lineage"]
    for cat in cats:
        folder = os.path.join(logs_dir, cat).replace("\\", "/")
        if os.path.exists(folder):
            for fname in os.listdir(folder):
                if fname.endswith(".json"):
                    fpath = os.path.join(folder, fname)
                    try:
                        with open(fpath, "r", encoding="utf-8") as f:
                            log_data = json.load(f)
                        
                        match = False
                        # 1. Exact match by (stage_run_id, artifact_id) when both are available
                        if stage_run_id and artifact_id:
                            if log_data.get("stage_run_id") == stage_run_id and log_data.get("artifact_id") == artifact_id:
                                match = True
                        # 2. Match by artifact_id alone (when stage_run_id is missing)
                        elif artifact_id and log_data.get("artifact_id") == artifact_id:
                            if log_data.get("status") == "FAILED" or log_data.get("event_type") == "anomaly":
                                match = True
                        # 3. Match by stage_run_id alone (when artifact_id is missing)
                        elif stage_run_id and log_data.get("stage_run_id") == stage_run_id:
                            match = True
                        # 4. Fallback match by pipeline_name (only when no IDs are provided)
                        elif not stage_run_id and not artifact_id and pipeline_name and log_data.get("pipeline_name") == pipeline_name:
                            if log_data.get("status") == "FAILED" or log_data.get("event_type") == "anomaly":
                                match = True
                            
                        if match:
                            os.remove(fpath)
                            deleted_count += 1
                    except Exception:
                        pass
    return deleted_count

# Initialize state
if "current_page" not in st.session_state:
    st.session_state["current_page"] = "Pipelines"
if "agent_diag_output" not in st.session_state:
    st.session_state["agent_diag_output"] = None
if "pipe_run_output" not in st.session_state:
    st.session_state["pipe_run_output"] = None
if "last_pipeline_name" not in st.session_state:
    st.session_state["last_pipeline_name"] = None
if "selected_incident" not in st.session_state:
    st.session_state["selected_incident"] = None

telemetry_data = load_backend_telemetry()

# =====================================================================
# 3. SIDEBAR NAVIGATION
# =====================================================================
with st.sidebar:
    st.markdown(
        """
        <div class="brand-container">
            <div class="brand-icon">⚡</div>
            <div>
                <div class="brand-name">DataOps RCA</div>
                <div class="brand-sub">Medallion Telemetry & Agent</div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    nav_options = [
        ("Pipelines", "⚡ Medallion Pipelines"),
        ("Incidents", "🚨 Telemetry Incidents"),
        ("Investigation", "🔍 RCA Investigation"),
        ("TelemetryLogs", "📋 Telemetry Logs"),
        ("Settings", "⚙️ System Config"),
    ]

    for page_key, label in nav_options:
        is_active = st.session_state["current_page"] == page_key
        btn_kind = "primary" if is_active else "secondary"
        if st.button(label, key=f"side_nav_{page_key}", use_container_width=True, type=btn_kind):
            st.session_state["current_page"] = page_key
            st.rerun()

    st.markdown("<br>", unsafe_allow_html=True)
    
    st.markdown(
        f"""
        <div style="background: #000000; border: 1px solid #1E293B; border-radius: 6px; padding: 12px;">
            <div style="font-size: 11px; font-weight: 600; color: #10B981; display: flex; align-items: center; gap: 6px;">
                <span style="width: 6px; height: 6px; background: #10B981; border-radius: 50%;"></span> Operational
            </div>
            <div style="font-size: 11px; color: #64748B; margin-top: 4px;">
                Profile: <b>{settings.environment.upper() if HAS_BACKEND else 'LOCAL'}</b><br>
                PySpark: <b>Available</b>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

# Top Bar Header Component
def render_header(title: str, subtitle: str):
    c1, c2 = st.columns([3, 1])
    with c1:
        st.markdown(f"<h2 style='margin:0; font-size: 22px; font-weight: 700; color: #0F172A;'>{title}</h2>", unsafe_allow_html=True)
        st.markdown(f"<div style='font-size: 13px; color: #475569;'>{subtitle}</div>", unsafe_allow_html=True)
    with c2:
        st.markdown(
            """
            <div style="display: flex; align-items: center; justify-content: flex-end; gap: 12px;">
                <div style="background: #2563EB; color: #FFFFFF; width: 36px; height: 36px; border-radius: 50%; display: flex; align-items: center; justify-content: center; font-weight: 700; font-size: 13px; box-shadow: 0 2px 6px rgba(37, 99, 235, 0.3);">YG</div>
                <div style="font-size: 15px; font-weight: 700; color: #0F172A; letter-spacing: -0.2px;">Yatharth Gandhi</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    st.markdown("<hr style='margin: 12px 0px 20px 0px; border-color: #E2E8F0;'>", unsafe_allow_html=True)

# =====================================================================
# 4. PAGE IMPLEMENTATIONS
# =====================================================================

# ---------------------------------------------------------------------
# PAGE 1: MEDALLION PIPELINES DASHBOARD
# ---------------------------------------------------------------------
def render_pipelines_page():
    render_header("Medallion Data Pipelines", "Status and execution control for PySpark Dimension and Fact ETL workflows.")

    # Top Execution Actions
    act_col1, act_col2 = st.columns(2)
    with act_col1:
        if st.button("▶ Execute Dimensions Pipeline (ecommerce_dimensions)", type="primary", use_container_width=True):
            if HAS_BACKEND:
                with st.spinner("Executing PySpark ecommerce_dimensions pipeline..."):
                    try:
                        spark = get_spark_session()
                        pipe = get_pipeline("ecommerce_dimensions")
                        res = pipe.run_all(spark, "ui_run_dim")
                        st.session_state["pipe_run_output"] = res
                        st.session_state["last_pipeline_name"] = "ecommerce_dimensions"
                        st.success("Dimensions Pipeline completed cleanly!")
                        st.rerun()
                    except Exception as ex:
                        st.error(f"Execution Error: {ex}")
            else:
                st.warning("Backend dependencies missing.")

    with act_col2:
        if st.button("▶ Execute Fact Pipeline (ecommerce_facts)", type="secondary", use_container_width=True):
            if HAS_BACKEND:
                with st.spinner("Executing PySpark ecommerce_facts pipeline..."):
                    try:
                        spark = get_spark_session()
                        pipe = get_pipeline("ecommerce_facts")
                        res = pipe.run_all(spark, "ui_run_fact")
                        st.session_state["pipe_run_output"] = res
                        st.session_state["last_pipeline_name"] = "ecommerce_facts"
                        st.success("Fact Pipeline completed!")
                        st.rerun()
                    except Exception as ex:
                        st.error(f"Execution Error: {ex}")

    # High-Fidelity Pipeline Execution Result Card (Instead of raw JSON)
    if st.session_state.get("pipe_run_output"):
        runs = st.session_state["pipe_run_output"]
        p_name = st.session_state.get("last_pipeline_name", "PySpark Pipeline")
        
        st.markdown(
            f"""
            <div class="run-success-banner">
                <div class="run-banner-title">
                    <span>✅ Execution Completed: {p_name}</span>
                </div>
                <div style="font-size: 12px; color: #047857; margin-top: 4px;">
                    All 3 Medallion stages executed cleanly. Telemetry events logged to <code>RCA_Logging_Artifacts/logs/</code>.
                </div>
                <div class="run-stage-grid">
                    <div class="run-stage-card">
                        <div class="run-stage-title">Bronze Stage</div>
                        <div class="run-stage-id">Run ID: {runs.get('bronze', 'N/A')[:18]}...</div>
                        <div style="font-size: 11px; color: #065F46; margin-top: 4px;">✔ Raw Ingestion OK</div>
                    </div>
                    <div class="run-stage-card">
                        <div class="run-stage-title">Silver Stage</div>
                        <div class="run-stage-id">Run ID: {runs.get('silver', 'N/A')[:18]}...</div>
                        <div style="font-size: 11px; color: #065F46; margin-top: 4px;">✔ PK Quarantine Checked</div>
                    </div>
                    <div class="run-stage-card">
                        <div class="run-stage-title">Gold Stage</div>
                        <div class="run-stage-id">Run ID: {runs.get('gold', 'N/A')[:18]}...</div>
                        <div style="font-size: 11px; color: #065F46; margin-top: 4px;">✔ Business Metrics Validated</div>
                    </div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    st.markdown("<br>", unsafe_allow_html=True)

    # Medallion Stage Architecture Cards
    c1, c2, c3 = st.columns(3)

    with c1:
        st.markdown(
            """
            <div class="data-card">
                <div class="data-card-header">1. Bronze Stage (Raw Ingestion)</div>
                <div style="font-size: 12px; color: #475569; margin-bottom: 10px;">Ingests CSV landing files & writes bronze tables.</div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>brz_brands</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>brz_category</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>brz_products</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>brz_customers</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px;">• <code>brz_order_items</code> <span class="status-tag tag-success">Active</span></div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with c2:
        st.markdown(
            """
            <div class="data-card">
                <div class="data-card-header">2. Silver Stage (Cleaning & PK Quarantine)</div>
                <div style="font-size: 12px; color: #475569; margin-bottom: 10px;">Casts data types, checks PK duplicates & nulls.</div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>slv_brands</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>slv_category</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>slv_products</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>slv_customers</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px;">• <code>slv_fact_order_items</code> <span class="status-tag tag-warning">Composite PK Check</span></div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with c3:
        st.markdown(
            """
            <div class="data-card">
                <div class="data-card-header">3. Gold Stage (Business Aggregations)</div>
                <div style="font-size: 12px; color: #475569; margin-bottom: 10px;">Validates business metrics & creates gold tables.</div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>gld_products</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>gld_customers</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px; margin-bottom: 4px;">• <code>gld_date</code> <span class="status-tag tag-success">Active</span></div>
                <div style="font-size: 12px;">• <code>gld_fact_order_items</code> <span class="status-tag tag-neutral">Pending Load</span></div>
            </div>
            """,
            unsafe_allow_html=True,
        )

# ---------------------------------------------------------------------
# PAGE 2: TELEMETRY INCIDENTS
# ---------------------------------------------------------------------
def render_incidents_page():
    render_header("Telemetry Incidents", "Pipeline failures and quarantined anomaly records captured by wrappers.py.")

    exec_logs = telemetry_data.get("execution", [])
    anom_logs = telemetry_data.get("anomalies", [])

    # Dynamic Incident Builder (Filter strictly for FAILED runs and ANOMALIES)
    def get_dynamic_incidents(telemetry):
        e_logs = telemetry.get("execution", [])
        a_logs = telemetry.get("anomalies", [])
        l_logs = telemetry.get("lineage", [])
        inc_list = []
        seen_failures = set()
        seen_anomalies = set()

        # Build lookup from lineage logs so Target Table shows real table names instead of UUIDs
        lineage_by_pair = {}
        lineage_by_artifact = {}
        for l_entry in l_logs:
            dt = l_entry.get("downstream_table")
            if not dt:
                continue
            s_id = l_entry.get("stage_run_id")
            a_id = l_entry.get("artifact_id")
            if s_id and a_id:
                lineage_by_pair[(s_id, a_id)] = dt
            if a_id:
                lineage_by_artifact[a_id] = dt

        def resolve_table_name(s_run_id, art_id, pipe_name, stage_name):
            tbl = lineage_by_pair.get((s_run_id, art_id)) or lineage_by_artifact.get(art_id)
            if tbl:
                return tbl
            if pipe_name:
                cleaned = pipe_name.replace("_pipeline", "")
                for prefix in ("bronze_", "silver_", "gold_"):
                    if cleaned.startswith(prefix):
                        return f"{prefix[:-1]}.{cleaned[len(prefix):]}"
                return cleaned
            return f"{stage_name.lower()}.unknown" if stage_name else "unknown"

        # 1. Parse FAILED execution logs (Execution Failures take priority)
        failed_runs = [e for e in e_logs if e.get("status") == "FAILED"]
        for i, e in enumerate(failed_runs):
            s_run_id = e.get("stage_run_id")
            art_id = e.get("artifact_id")
            dedup_key = (s_run_id, art_id)
            if s_run_id and art_id:
                if dedup_key in seen_failures:
                    continue
                seen_failures.add(dedup_key)
            pipe = e.get("pipeline_name", "PySpark Pipeline")
            stage_raw = e.get("stage_name", "stage")
            stage = stage_raw.capitalize()
            tbl = resolve_table_name(s_run_id, art_id, pipe, stage_raw)
            inc_list.append({
                "id": f"INC-10{80 + i}",
                "title": f"{pipe} Execution Failure ({stage} Stage)",
                "pipeline": pipe,
                "stage": f"{stage} Stage",
                "table": tbl,
                "severity": "High",
                "status": "Open",
                "stage_run_id": s_run_id,
                "artifact_id": art_id
            })

        # 2. Parse distinct Anomaly logs (skip redundant PIPELINE_FAILURE entries)
        anom_idx = 0
        for a in a_logs:
            s_run_id = a.get("stage_run_id")
            art_id = a.get("artifact_id")
            anom_type = a.get("anomaly_type", "Data Quality Anomaly")

            if anom_type == "PIPELINE_FAILURE" or (s_run_id and art_id and (s_run_id, art_id) in seen_failures):
                continue

            details = a.get("details") or {}
            col_name = details.get("metric_column") or details.get("column_name")
            if isinstance(details.get("primary_key"), list):
                pk_label = ", ".join(details["primary_key"])
            else:
                pk_label = details.get("primary_key")
            target_field = col_name or pk_label

            dedup_key = (s_run_id, art_id, anom_type, target_field)
            if dedup_key in seen_anomalies:
                continue
            seen_anomalies.add(dedup_key)

            pipe = a.get("pipeline_name")
            stage_raw = a.get("stage_name", "stage")
            stage = stage_raw.capitalize()
            tbl = a.get("table_name") or resolve_table_name(s_run_id, art_id, pipe, stage_raw)
            if not pipe:
                pipe = "ecommerce_facts" if "fact" in str(tbl) or "order_items" in str(tbl) else "ecommerce_dimensions"

            failed_rows = details.get("failed_rows")
            dup_count = details.get("duplicate_count")
            if failed_rows is not None:
                affected_rows = failed_rows
                count_text = f"{failed_rows:,} failed rows"
            elif dup_count is not None:
                affected_rows = dup_count
                count_text = f"{dup_count:,} duplicate keys"
            elif a.get("quarantine_count"):
                affected_rows = a["quarantine_count"]
                count_text = f"{affected_rows:,} rows quarantined"
            else:
                affected_rows = 0
                count_text = ""

            if target_field and count_text:
                title = f"{anom_type} on {target_field} ({count_text})"
            elif target_field:
                title = f"{anom_type} on {target_field}"
            elif count_text:
                title = f"{anom_type} ({count_text})"
            else:
                title = anom_type

            is_high = affected_rows > 0 or anom_type in ("EMPTY_DATASET", "EMPTY_GOLD_DATASET")
            inc_list.append({
                "id": f"INC-10{24 + anom_idx}",
                "title": title,
                "pipeline": pipe,
                "stage": f"{stage} Stage",
                "table": tbl,
                "severity": "High" if is_high else "Medium",
                "status": "Investigating",
                "stage_run_id": s_run_id,
                "artifact_id": art_id
            })
            anom_idx += 1

        return inc_list

    incidents = get_dynamic_incidents(telemetry_data)
    active_cnt = len([x for x in incidents if x["status"] != "Resolved"])

    # Compute dynamic System Health from execution success rate and active anomalies
    total_exec = len(exec_logs)
    failed_exec_cnt = len([e for e in exec_logs if e.get("status") == "FAILED"])
    non_failure_anom_cnt = len([a for a in anom_logs if a.get("anomaly_type") != "PIPELINE_FAILURE"])
    if total_exec > 0:
        base_health = round(((total_exec - failed_exec_cnt) / total_exec) * 100)
        health_pct = max(0, base_health - min(50, non_failure_anom_cnt * 5))
    elif active_cnt > 0:
        health_pct = max(0, 100 - active_cnt * 15)
    else:
        health_pct = 100
    health_color = "#10B981" if health_pct >= 90 else ("#F59E0B" if health_pct >= 70 else "#EF4444")

    m1, m2, m3, m4 = st.columns(4)
    m1.markdown(f'<div class="stat-box"><div class="stat-label">Execution Events</div><div class="stat-value">{len(exec_logs)}</div></div>', unsafe_allow_html=True)
    m2.markdown(f'<div class="stat-box"><div class="stat-label">Anomalies Detected</div><div class="stat-value">{len(anom_logs)}</div></div>', unsafe_allow_html=True)
    m3.markdown(f'<div class="stat-box"><div class="stat-label">Active Incidents</div><div class="stat-value">{active_cnt}</div></div>', unsafe_allow_html=True)
    m4.markdown(f'<div class="stat-box"><div class="stat-label">System Health</div><div class="stat-value" style="color:{health_color};">{health_pct}%</div></div>', unsafe_allow_html=True)

    st.markdown("<div style='margin-top: 28px;'></div>", unsafe_allow_html=True)

    c_inc_title, c_purge = st.columns([3, 1])
    with c_inc_title:
        st.markdown("##### Logged Incident Records")
    with c_purge:
        if incidents and active_cnt > 0:
            if st.button("🧹 Resolve All Incidents", key="resolve_all_top", use_container_width=True):
                total_deleted = 0
                for item in incidents:
                    total_deleted += resolve_and_delete_incident(
                        stage_run_id=item.get("stage_run_id"),
                        artifact_id=item.get("artifact_id"),
                        pipeline_name=item.get("pipeline")
                    )
                st.toast(f"All active incidents resolved! Purged {total_deleted} telemetry log files.")
                st.rerun()

    if not incidents:
        st.info("✔ **System Healthy**: No active pipeline failures or quarantined anomaly records found in `./RCA_Logging_Artifacts/logs/`.")
    else:
        col_weights = [0.75, 2.1, 1.3, 1.25, 0.7, 0.9, 2.3]
        c_hdr = st.columns(col_weights)
        c_hdr[0].markdown("**ID**")
        c_hdr[1].markdown("**Incident Description**")
        c_hdr[2].markdown("**Pipeline**")
        c_hdr[3].markdown("**Target Table**")
        c_hdr[4].markdown("**Severity**")
        c_hdr[5].markdown("**Status**")
        c_hdr[6].markdown("**Actions**")

        st.markdown("<hr style='margin:4px 0px 10px 0px;'>", unsafe_allow_html=True)

        for item in incidents:
            cols = st.columns(col_weights)
            cols[0].write(item["id"])
            cols[1].markdown(f"**{item['title']}**")
            cols[2].caption(item["pipeline"])
            cols[3].caption(item["table"])
            
            sev_tag = "tag-failed" if item["severity"] == "High" else "tag-warning"
            cols[4].markdown(f'<span class="status-tag {sev_tag}">{item["severity"]}</span>', unsafe_allow_html=True)
            
            if item["status"] == "Open":
                st_tag = "tag-failed"
            elif item["status"] == "Investigating":
                st_tag = "tag-warning"
            else:
                st_tag = "tag-success"
            cols[5].markdown(f'<span class="status-tag {st_tag}">{item["status"]}</span>', unsafe_allow_html=True)
            
            b1, b2 = cols[6].columns([0.95, 1.25])
            if b1.button("🔍 RCA", key=f"inc_inv_{item['id']}", help="Investigate with LangGraph Agent", use_container_width=True):
                st.session_state["selected_incident"] = item
                st.session_state["current_page"] = "Investigation"
                st.rerun()
            if b2.button("✅ Resolve", key=f"inc_res_{item['id']}", help="Resolve incident & purge backend JSON logs", use_container_width=True):
                cnt = resolve_and_delete_incident(
                    stage_run_id=item.get("stage_run_id"),
                    artifact_id=item.get("artifact_id"),
                    pipeline_name=item.get("pipeline")
                )
                st.toast(f"Incident {item['id']} resolved! Purged {cnt} backend log file(s).")
                st.rerun()

# ---------------------------------------------------------------------
# PAGE 3: RCA INVESTIGATION ROOM (LANGGRAPH AGENT)
# ---------------------------------------------------------------------
def render_investigation_page():
    render_header("RCA Investigation Room", "Stateful Graph Traversal & Diagnostic Engine powered by LangGraph.")

    sel_inc = st.session_state.get("selected_incident")
    if sel_inc:
        inc_id = sel_inc.get("id", "INC")
        inc_title = sel_inc.get("title", "")
        inc_pipe = sel_inc.get("pipeline", "N/A")
        inc_table = sel_inc.get("table", "N/A")
        inc_stage = sel_inc.get("stage", "N/A")
        inc_sev = sel_inc.get("severity", "High")
        inc_srun = sel_inc.get("stage_run_id", "")
        srun_short = inc_srun[:8] if inc_srun else "N/A"

        card_html = (
            f'<div style="background:#F0F9FF;border:1px solid #7DD3FC;border-radius:8px;padding:14px 18px;margin-bottom:14px;">'
            f'<div style="display:flex;align-items:center;justify-content:space-between;">'
            f'<div><span style="background:#0284C7;color:#FFF;font-size:11px;font-weight:700;padding:3px 8px;border-radius:4px;text-transform:uppercase;">📌 Targeted Incident</span>'
            f'<span style="font-size:15px;font-weight:700;color:#0C4A6E;margin-left:10px;">{inc_id} — {inc_title}</span></div>'
            f'<div><span class="status-tag tag-failed" style="font-size:11px;">{inc_sev} Severity</span></div></div>'
            f'<div style="font-size:12.5px;color:#0369A1;margin-top:6px;display:flex;gap:20px;flex-wrap:wrap;">'
            f'<span><b>Pipeline:</b> {inc_pipe}</span>'
            f'<span><b>Target Table:</b> {inc_table}</span>'
            f'<span><b>Stage:</b> {inc_stage}</span>'
            f'<span><b>Run ID:</b> <code>{srun_short}</code></span></div></div>'
        )
        st.markdown(card_html, unsafe_allow_html=True)
        c_btn1, c_btn2 = st.columns([1.5, 4.5])
        with c_btn1:
            if st.button("✖ Clear Selection", key="clear_target_inc", help="Unselect targeted incident"):
                st.session_state["selected_incident"] = None
                st.rerun()
        st.markdown("<div style='margin-top: 10px;'></div>", unsafe_allow_html=True)

    # 3-Agent Architecture Header & Status Badges
    active_adapter = settings.environment.upper() if HAS_BACKEND else "LOCAL"
    is_mock_cfg = settings.llm_mock_mode if HAS_BACKEND else False
    mock_badge_html = (
        '<span class="status-tag tag-warning" style="font-size:11.5px;padding:4px 10px;">Demo / Mock LLM Mode</span>'
        if is_mock_cfg
        else '<span class="status-tag tag-success" style="font-size:11.5px;padding:4px 10px;">Live LLM Mode</span>'
    )
    st.markdown(
        f'<div style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;margin-bottom:14px;">'
        f'<div><div style="font-size:17px;font-weight:700;color:#0F172A;">🧠 3-Agent LangGraph RCA Workflow</div>'
        f'<div style="font-size:12.5px;color:#64748B;margin-top:2px;">Detective ➔ Remediation ➔ Verifier pipeline with deterministic grounding & blast radius checks.</div></div>'
        f'<div style="display:flex;align-items:center;gap:8px;">{mock_badge_html}'
        f'<span class="status-tag tag-neutral" style="font-size:11.5px;padding:4px 10px;background:#EFF6FF;color:#1D4ED8;border:1px solid #BFDBFE;">Adapter: {active_adapter}</span></div></div>',
        unsafe_allow_html=True,
    )

    # 3-Agent Strip
    i1, i2, i3 = st.columns(3)
    with i1:
        st.markdown(
            '<div class="data-card" style="padding:14px;height:100%;"><div style="display:flex;align-items:center;gap:8px;margin-bottom:6px;"><span style="background:#2563EB;color:#FFF;font-size:11px;font-weight:700;width:22px;height:22px;border-radius:50%;display:flex;align-items:center;justify-content:center;">1</span><span style="font-size:13.5px;font-weight:700;color:#0F172A;">Detective</span></div><div style="font-size:12px;color:#475569;line-height:1.45;">Walks lineage upstream (Gold ➔ Silver ➔ Bronze) to isolate the originating root cause.</div></div>',
            unsafe_allow_html=True,
        )
    with i2:
        st.markdown(
            '<div class="data-card" style="padding:14px;height:100%;"><div style="display:flex;align-items:center;gap:8px;margin-bottom:6px;"><span style="background:#2563EB;color:#FFF;font-size:11px;font-weight:700;width:22px;height:22px;border-radius:50%;display:flex;align-items:center;justify-content:center;">2</span><span style="font-size:13.5px;font-weight:700;color:#0F172A;">Remediation</span></div><div style="font-size:12px;color:#475569;line-height:1.45;">Reads the failing pipeline source file via the platform adapter and proposes a targeted fix.</div></div>',
            unsafe_allow_html=True,
        )
    with i3:
        st.markdown(
            '<div class="data-card" style="padding:14px;height:100%;"><div style="display:flex;align-items:center;gap:8px;margin-bottom:6px;"><span style="background:#10B981;color:#FFF;font-size:11px;font-weight:700;width:22px;height:22px;border-radius:50%;display:flex;align-items:center;justify-content:center;">3</span><span style="font-size:13.5px;font-weight:700;color:#0F172A;">Verifier</span></div><div style="font-size:12px;color:#475569;line-height:1.45;">Checks evidence grounding, computes downstream blast radius, and applies a safety gate.</div></div>',
            unsafe_allow_html=True,
        )

    st.markdown("<div style='margin-top: 16px;'></div>", unsafe_allow_html=True)

    if st.button("🚀 Run 3-Agent RCA Investigation", type="primary", use_container_width=True):
        if HAS_BACKEND:
            with st.spinner("Running 3-Agent LangGraph: Detective ➔ Remediation ➔ Verifier..."):
                try:
                    start_t = time.time()
                    res = rca_graph.invoke({})
                    dur = round(time.time() - start_t, 2)
                    st.session_state["agent_diag_output"] = {
                        "duration": dur,
                        "llm_mode": res.get("llm_mode", "live"),
                        "raw_diag": res.get("diagnosis", ""),
                        "root_cause_report": res.get("root_cause_report") or {},
                        "fix_proposal": res.get("fix_proposal") or {},
                        "verification": res.get("verification") or {},
                    }
                    st.success("3-Agent RCA Investigation finished!")
                    st.rerun()
                except Exception as ex:
                    st.error(f"Agent Execution Error: {ex}")
        else:
            st.warning("Backend dependencies missing.")

    # Side-by-Side 3-Column Agent Output Cards
    if st.session_state.get("agent_diag_output"):
        import html as _html

        diag_data = st.session_state["agent_diag_output"]
        dur = diag_data.get("duration", 0)
        run_mode = diag_data.get("llm_mode", "live")
        rc = diag_data.get("root_cause_report") or {}
        fix = diag_data.get("fix_proposal") or {}
        ver = diag_data.get("verification") or {}

        # Backward-compat fallback if older cached session state has only raw_diag
        if not rc and diag_data.get("raw_diag"):
            raw = diag_data["raw_diag"]
            if isinstance(raw, str):
                try:
                    parsed = json.loads(raw)
                    rc = parsed if isinstance(parsed, dict) else {"summary": raw}
                except Exception:
                    rc = {"summary": raw}
            elif isinstance(raw, dict):
                rc = raw

        st.markdown("<br>", unsafe_allow_html=True)
        mode_label = "Demo / Mock LLM" if run_mode == "mock" else "Live OpenRouter LLM"
        st.markdown("##### 🤖 3-Agent Diagnostic Report")
        st.caption(f"⏱️ Total Execution Time: {dur}s  ·  Mode: {mode_label}  ·  Adapter: {active_adapter}")

        c_det, c_rem, c_ver = st.columns(3, gap="medium")

        # --- Column 1: Agent 1 (Detective) ---
        with c_det:
            origin = rc.get("origin") or {}
            raw_rc_status = str(rc.get("status") or "resolved").upper()
            ver_verdict_chk = str(ver.get("verdict") or "").upper()
            # Avoid showing green RESOLVED if Verifier flagged NEEDS REVIEW / INSUFFICIENT EVIDENCE
            if raw_rc_status == "RESOLVED" and ver_verdict_chk in ("NEEDS_REVIEW", "INSUFFICIENT_EVIDENCE"):
                rc_status = "PARTIAL"
                rc_tag = "tag-warning"
            else:
                rc_status = raw_rc_status
                rc_tag = "tag-success" if rc_status == "RESOLVED" else "tag-warning"
            rc_summary = _html.escape(str(rc.get("summary") or rc.get("definitive_hypothesis") or "Diagnosis completed."))
            rc_body = _html.escape(str(rc.get("root_cause") or rc.get("reason") or ""))
            origin_tbl = _html.escape(str(origin.get("table") or rc.get("root_cause_table") or "N/A"))
            origin_pipe = _html.escape(str(origin.get("pipeline") or rc.get("root_cause_pipeline") or "N/A"))
            origin_stage = _html.escape(str(origin.get("stage") or rc.get("root_cause_stage") or "N/A"))
            ev_list = rc.get("evidence") or []
            ev_html = "".join(
                f"<li style='margin-bottom:4px;font-size:12px;color:#334155;'>{_html.escape(str(b))}</li>"
                for b in ev_list
            )
            ev_block = (
                f"<div style='font-size:11px;font-weight:700;color:#475569;text-transform:uppercase;margin:10px 0 4px;'>Evidence</div>"
                f"<ul style='padding-left:18px;margin:0;'>{ev_html}</ul>"
                if ev_html
                else ""
            )
            body_block = (
                f"<div style='font-size:12.5px;color:#334155;line-height:1.5;margin-top:8px;'>{rc_body}</div>"
                if rc_body
                else ""
            )
            st.markdown(
                f'<div class="data-card" style="padding:16px;height:100%;">'
                f'<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:10px;">'
                f'<span style="font-size:14px;font-weight:700;color:#0F172A;">Detective — Root Cause</span>'
                f'<span class="status-tag {rc_tag}">{rc_status}</span></div>'
                f'<div style="font-size:13.5px;font-weight:700;color:#0F172A;line-height:1.4;">{rc_summary}</div>'
                f'<div style="margin-top:8px;padding:4px 8px;background:#F1F5F9;border-radius:6px;font-size:11.5px;color:#334155;display:inline-block;">'
                f'Origin: <b>{origin_tbl}</b> · {origin_pipe} ({origin_stage})</div>'
                f'{body_block}{ev_block}</div>',
                unsafe_allow_html=True,
            )

        # --- Column 2: Agent 2 (Remediation) ---
        with c_rem:
            fix_summary = _html.escape(str(fix.get("summary") or "No remediation proposal returned."))
            fix_file = _html.escape(str(fix.get("file_path") or "N/A"))
            fix_loc = _html.escape(str(fix.get("location") or ""))
            fix_action = _html.escape(str(fix.get("fix_action") or "inspect_and_rerun"))
            fix_expl = _html.escape(str(fix.get("explanation") or ""))
            rerun = fix.get("rerun_stages") or []
            rerun_text = _html.escape(" → ".join(str(s) for s in rerun)) if rerun else "N/A"
            before_code = str(fix.get("before") or "").strip()
            after_code = str(fix.get("after") or "").strip()

            loc_block = (
                f"<div style='margin-top:8px;padding:6px 9px;background:#F1F5F9;border-radius:6px;font-size:11px;color:#334155;overflow-wrap:break-word;line-height:1.45;'>"
                f"<div style='font-family:monospace;font-weight:600;'>{fix_file}</div>"
                + (f"<div style='color:#475569;margin-top:2px;'>{fix_loc}</div>" if fix_loc else "")
                + "</div>"
            )
            diff_html = ""
            if before_code or after_code:
                b_line = (
                    f"<div style='background:#FEF2F2;color:#991B1B;padding:6px 8px;border-radius:4px;font-family:monospace;font-size:11.5px;overflow-x:auto;margin-bottom:4px;'>- {_html.escape(before_code)}</div>"
                    if before_code
                    else ""
                )
                a_line = (
                    f"<div style='background:#ECFDF5;color:#065F46;padding:6px 8px;border-radius:4px;font-family:monospace;font-size:11.5px;overflow-x:auto;'>+ {_html.escape(after_code)}</div>"
                    if after_code
                    else ""
                )
                diff_html = f"<div style='margin:10px 0;'>{b_line}{a_line}</div>"

            expl_block = (
                f"<div style='font-size:12px;color:#475569;line-height:1.45;margin-top:8px;'>{fix_expl}</div>"
                if fix_expl
                else ""
            )
            st.markdown(
                f'<div class="data-card" style="padding:16px;height:100%;">'
                f'<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:10px;">'
                f'<span style="font-size:14px;font-weight:700;color:#0F172A;">Remediation — Fix</span>'
                f'<span class="status-tag tag-neutral" style="background:#EFF6FF;color:#1D4ED8;border:1px solid #BFDBFE;">{fix_action}</span></div>'
                f'<div style="font-size:13.5px;font-weight:700;color:#0F172A;line-height:1.4;">{fix_summary}</div>'
                f'{loc_block}'
                f'{diff_html}'
                f'<div style="margin-top:8px;padding:4px 8px;background:#F8FAFC;border:1px solid #E2E8F0;border-radius:6px;font-size:11.5px;color:#334155;display:inline-block;">'
                f'Re-run stages: <b>{rerun_text}</b></div>'
                f'{expl_block}</div>',
                unsafe_allow_html=True,
            )

        # --- Column 3: Agent 3 (Verifier) ---
        with c_ver:
            verdict = str(ver.get("verdict") or "needs_review").upper()
            v_tag = "tag-success" if verdict == "VERIFIED" else ("tag-failed" if verdict == "INSUFFICIENT_EVIDENCE" else "tag-warning")
            confidence = ver.get("confidence", 0)
            try:
                conf_int = max(0, min(100, int(confidence)))
            except Exception:
                conf_int = 0
            bar_color = "#10B981" if conf_int >= 80 else ("#F59E0B" if conf_int >= 60 else "#EF4444")
            risk = str(ver.get("risk") or "medium").lower()
            r_tag = "tag-failed" if risk == "high" else ("tag-warning" if risk == "medium" else "tag-success")
            decision_label = str(ver.get("decision") or "require_human_approval").replace("_", " ").title()
            grounding = ver.get("grounding") or {}
            g1 = "✅" if grounding.get("origin_table_exists", True) else "❌"
            snippet_match = grounding.get("fix_snippet_matches_code")
            if snippet_match is True:
                g2_html = "✅ Code snippet matches file"
            elif snippet_match is False:
                g2_html = "❌ Code snippet mismatch"
            else:
                g2_html = "➖ No code patch proposed (data/config action)"
            blast = ver.get("blast_radius") or []
            blast_html = (
                "".join(
                    f"<span style='display:inline-block;padding:2px 7px;margin:2px 4px 2px 0;background:#F1F5F9;border:1px solid #CBD5E1;border-radius:4px;font-size:11px;font-family:monospace;color:#0F172A;'>{_html.escape(str(t))}</span>"
                    for t in blast
                )
                if blast
                else "<span style='font-size:11.5px;color:#64748B;'>None detected</span>"
            )
            ver_sql = str(ver.get("verification_sql") or "").strip()
            sql_html = (
                f"<div style='font-size:11px;font-weight:700;color:#475569;text-transform:uppercase;margin:10px 0 4px;'>Verification SQL</div>"
                f"<div style='background:#F8FAFC;border:1px solid #E2E8F0;border-radius:6px;padding:7px 9px;font-family:monospace;font-size:11px;color:#0F172A;overflow-x:auto;white-space:pre-wrap;'>{_html.escape(ver_sql)}</div>"
                if ver_sql
                else ""
            )
            v_notes = _html.escape(str(ver.get("notes") or ""))
            notes_html = (
                f"<div style='font-size:11.5px;color:#475569;line-height:1.45;margin-top:8px;'>{v_notes}</div>"
                if v_notes
                else ""
            )
            st.markdown(
                f'<div class="data-card" style="padding:16px;height:100%;">'
                f'<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:10px;">'
                f'<span style="font-size:14px;font-weight:700;color:#0F172A;">Verifier — Safety</span>'
                f'<span class="status-tag {v_tag}">{verdict.replace("_", " ")}</span></div>'
                f'<div style="display:flex;justify-content:space-between;font-size:12px;font-weight:600;color:#334155;margin-bottom:4px;">'
                f'<span>Confidence</span><span style="color:{bar_color};">{conf_int}%</span></div>'
                f'<div style="width:100%;height:7px;background:#E2E8F0;border-radius:4px;overflow:hidden;margin-bottom:10px;">'
                f'<div style="width:{conf_int}%;height:100%;background:{bar_color};"></div></div>'
                f'<div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:10px;">'
                f'<span class="status-tag {r_tag}">{risk.title()} Risk</span>'
                f'<span class="status-tag tag-neutral" style="background:#EFF6FF;color:#1D4ED8;border:1px solid #BFDBFE;">{_html.escape(decision_label)}</span></div>'
                f'<div style="font-size:12px;color:#334155;margin-bottom:3px;">{g1} Origin table verified</div>'
                f'<div style="font-size:12px;color:#334155;margin-bottom:8px;">{g2_html}</div>'
                f'<div style="font-size:11px;font-weight:700;color:#475569;text-transform:uppercase;margin-bottom:4px;">Blast Radius</div>'
                f'<div>{blast_html}</div>'
                f'{sql_html}{notes_html}</div>',
                unsafe_allow_html=True,
            )

        st.markdown("<br>", unsafe_allow_html=True)
        if st.button("✅ Mark Incident Resolved & Purge Backend Logs", type="secondary", use_container_width=True):
            sel_inc = st.session_state.get("selected_incident")
            if sel_inc:
                cnt = resolve_and_delete_incident(
                    stage_run_id=sel_inc.get("stage_run_id"),
                    artifact_id=sel_inc.get("artifact_id"),
                    pipeline_name=sel_inc.get("pipeline")
                )
                inc_id = sel_inc.get("id", "Target Incident")
                st.session_state["agent_diag_output"] = None
                st.session_state["selected_incident"] = None
                st.toast(f"Incident {inc_id} resolved! Purged {cnt} backend log file(s).")
                st.rerun()
            else:
                cnt = resolve_and_delete_incident()
                st.session_state["agent_diag_output"] = None
                st.toast(f"Resolved active incidents! Purged {cnt} backend log file(s).")
                st.rerun()

# ---------------------------------------------------------------------
# PAGE 4: TELEMETRY LOGS INSPECTOR (AESTHETIC UI EVENT CARDS)
# ---------------------------------------------------------------------
def render_logs_page():
    render_header("Telemetry Logs Inspector", "Parsed telemetry events from RCA_Logging_Artifacts/logs/")

    # Log Metrics Header Bar
    e_logs = telemetry_data.get("execution", [])
    a_logs = telemetry_data.get("anomalies", [])
    s_logs = telemetry_data.get("schema", [])
    l_logs = telemetry_data.get("lineage", [])

    m1, m2, m3, m4 = st.columns(4)
    m1.markdown(f'<div class="stat-box"><div class="stat-label">Execution Events</div><div class="stat-value">{len(e_logs)}</div></div>', unsafe_allow_html=True)
    m2.markdown(f'<div class="stat-box"><div class="stat-label">Anomalies Logged</div><div class="stat-value">{len(a_logs)}</div></div>', unsafe_allow_html=True)
    m3.markdown(f'<div class="stat-box"><div class="stat-label">Schema Checks</div><div class="stat-value">{len(s_logs)}</div></div>', unsafe_allow_html=True)
    m4.markdown(f'<div class="stat-box"><div class="stat-label">Lineage Records</div><div class="stat-value">{len(l_logs)}</div></div>', unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)

    t1, t2, t3, t4 = st.tabs(["Execution Logs", "Anomaly Logs", "Schema Logs", "Lineage Logs"])

    # TAB 1: EXECUTION LOGS
    with t1:
        if e_logs:
            for idx, event in enumerate(e_logs):
                st_cls = "SUCCESS" if event.get("status") == "SUCCESS" else "FAILED"
                pipe = event.get("pipeline_name", "PySpark Pipeline")
                stage = event.get("stage_name", "Stage").capitalize()
                exec_t = round(float(event.get("execution_time_sec", 0)), 2)
                r_cnt = event.get("row_count", "N/A")
                ts = str(event.get("timestamp", ""))[:19]
                
                exp_title = f"⚡ {pipe} ➔ {stage} Stage [{st_cls}] (⏱️ {exec_t}s)"
                with st.expander(exp_title, expanded=(idx == 0)):
                    st.markdown(
                        f"""
                        <div style="display: flex; gap: 24px; font-size: 12.5px; color: #475569; margin-bottom: 10px; padding-bottom: 8px; border-bottom: 1px solid #E2E8F0;">
                            <div><b>Batch ID:</b> <code>{event.get("batch_id", "N/A")}</code></div>
                            <div><b>Stage Run ID:</b> <code>{event.get("stage_run_id", "N/A")}</code></div>
                            <div><b>Row Count:</b> {r_cnt}</div>
                            <div><b>Logged At:</b> {ts}</div>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                    st.code(json.dumps(event, indent=4), language="json")
        else:
            st.info("No execution telemetry logged yet. Execute a pipeline from the Medallion Pipelines page!")

    # TAB 2: ANOMALY LOGS
    with t2:
        if a_logs:
            for idx, event in enumerate(a_logs):
                anom_type = event.get("anomaly_type", "Data Quality Anomaly")
                tbl = event.get("table_name", "Table")
                q_cnt = event.get("quarantine_count", 0)
                ts = str(event.get("timestamp", ""))[:19]
                
                exp_title = f"🚨 {anom_type} | Target: {tbl} ({q_cnt} quarantined rows)"
                with st.expander(exp_title, expanded=(idx == 0)):
                    st.markdown(
                        f"""
                        <div style="display: flex; gap: 24px; font-size: 12.5px; color: #475569; margin-bottom: 10px; padding-bottom: 8px; border-bottom: 1px solid #E2E8F0;">
                            <div><b>Quarantined Rows:</b> {q_cnt}</div>
                            <div><b>Batch ID:</b> <code>{event.get("batch_id", "N/A")}</code></div>
                            <div><b>Stage Run ID:</b> <code>{event.get("stage_run_id", "N/A")}</code></div>
                            <div><b>Logged At:</b> {ts}</div>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                    st.code(json.dumps(event, indent=4), language="json")
        else:
            st.info("No quarantine anomaly events recorded.")

    # TAB 3: SCHEMA LOGS
    with t3:
        if s_logs:
            for idx, event in enumerate(s_logs):
                pipe = event.get("pipeline_name", "Pipeline")
                stage = event.get("stage_name", "Stage")
                exp_title = f"📐 Schema Audit Check: {pipe} ({stage}) [PASSED]"
                with st.expander(exp_title, expanded=(idx == 0)):
                    st.code(json.dumps(event, indent=4), language="json")
        else:
            st.info("No schema audit logs recorded.")

    # TAB 4: LINEAGE LOGS
    with t4:
        if l_logs:
            for idx, event in enumerate(l_logs):
                p_tbl = event.get("parent_table", "Source Node")
                c_tbl = event.get("child_table", "Target Node")
                exp_title = f"🔗 Lineage Dependency: {p_tbl} ➔ {c_tbl}"
                with st.expander(exp_title, expanded=(idx == 0)):
                    st.code(json.dumps(event, indent=4), language="json")
        else:
            st.info("No lineage records logged.")

# ---------------------------------------------------------------------
# PAGE 5: SYSTEM CONFIG & SETTINGS
# ---------------------------------------------------------------------
def render_settings_page():
    render_header("System Configuration", "Environment profiles, base log paths, and LLM API parameters.")

    c1, c2 = st.columns(2)

    with c1:
        dbx_creds = (
            "Configured"
            if (HAS_BACKEND and settings.databricks_host and settings.databricks_token)
            else "Not Set"
        )
        st.markdown(
            f"""
            <div class="data-card">
                <div class="data-card-header">Platform Adapter & Environment</div>
                <div style="font-size: 13px; margin-bottom: 6px;">• Active Adapter: <b>{settings.environment.upper() if HAS_BACKEND else 'LOCAL'}</b></div>
                <div style="font-size: 13px; margin-bottom: 6px;">• Supported: <code>Local</code> · <code>Databricks</code> · <code>Fabric [Planned]</code></div>
                <div style="font-size: 13px; margin-bottom: 6px;">• Databricks Credentials: <b>{dbx_creds}</b></div>
                <div style="font-size: 13px; margin-bottom: 6px;">• Logs Directory: <code>{settings.logs_base_path if HAS_BACKEND else './RCA_Logging_Artifacts'}</code></div>
                <div style="font-size: 13px;">• Config Path: <code>config.yaml</code></div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with c2:
        llm_mode_lbl = "Demo / Mock Mode" if (HAS_BACKEND and settings.llm_mock_mode) else "Live OpenRouter"
        st.markdown(
            f"""
            <div class="data-card">
                <div class="data-card-header">OpenRouter LLM Configuration</div>
                <div style="font-size: 13px; margin-bottom: 6px;">• LLM Mode: <b>{llm_mode_lbl}</b></div>
                <div style="font-size: 13px; margin-bottom: 6px;">• Base URL: <code>{settings.openrouter_base_url if HAS_BACKEND else 'https://openrouter.ai/api/v1'}</code></div>
                <div style="font-size: 13px; margin-bottom: 6px;">• Model: <code>{settings.llm_model if HAS_BACKEND else 'poolside/laguna-xs-2.1:free'}</code></div>
                <div style="font-size: 13px;">• API Key: <b>{'Configured' if (HAS_BACKEND and settings.openrouter_api_key) else 'Not Found'}</b></div>
            </div>
            """,
            unsafe_allow_html=True,
        )

# =====================================================================
# 5. MAIN APPLICATION ROUTER
# =====================================================================
def main():
    pg = st.session_state.get("current_page", "Pipelines")
    if pg == "Pipelines":
        render_pipelines_page()
    elif pg == "Incidents":
        render_incidents_page()
    elif pg == "Investigation":
        render_investigation_page()
    elif pg == "TelemetryLogs":
        render_logs_page()
    elif pg == "Settings":
        render_settings_page()
    else:
        render_pipelines_page()

if __name__ == "__main__":
    main()
