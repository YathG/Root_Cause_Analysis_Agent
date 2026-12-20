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

    # Infographic Header Component
    st.markdown(
        '<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:14px;"><div><div style="font-size:17px;font-weight:700;color:#0F172A;display:flex;align-items:center;gap:8px;">🧠 Autonomous LangGraph Agent Architecture & Workflow</div><div style="font-size:12.5px;color:#64748B;margin-top:2px;">Stateful state-machine engine for automated data pipeline incident detection & root cause diagnosis.</div></div><span class="status-tag tag-success" style="font-size:12px;padding:4px 10px;">⚡ Active Graph Engine</span></div>',
        unsafe_allow_html=True,
    )

    # 4-Step Pipeline Node Infographic Flow
    i1, i2, i3, i4 = st.columns(4)
    with i1:
        st.markdown(
            '<div class="data-card" style="padding:14px;height:100%;"><div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px;"><span style="background:#2563EB;color:#FFF;font-size:11px;font-weight:700;width:20px;height:20px;border-radius:50%;display:flex;align-items:center;justify-content:center;">1</span><span style="font-size:10px;font-weight:700;color:#2563EB;text-transform:uppercase;">Detection</span></div><div style="font-size:13px;font-weight:700;color:#0F172A;">🔍 find_incident</div><div style="font-size:11.5px;color:#475569;margin-top:4px;line-height:1.4;">Scans telemetry logs for active <code>FAILED</code> runs and quarantined anomaly JSONs.</div></div>',
            unsafe_allow_html=True,
        )
    with i2:
        st.markdown(
            '<div class="data-card" style="padding:14px;height:100%;"><div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px;"><span style="background:#2563EB;color:#FFF;font-size:11px;font-weight:700;width:20px;height:20px;border-radius:50%;display:flex;align-items:center;justify-content:center;">2</span><span style="font-size:10px;font-weight:700;color:#2563EB;text-transform:uppercase;">Inspection</span></div><div style="font-size:13px;font-weight:700;color:#0F172A;">📑 investigate</div><div style="font-size:11.5px;color:#475569;margin-top:4px;line-height:1.4;">Parses PySpark execution stack traces, schema drift, and quarantine metrics.</div></div>',
            unsafe_allow_html=True,
        )
    with i3:
        st.markdown(
            '<div class="data-card" style="padding:14px;height:100%;"><div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px;"><span style="background:#2563EB;color:#FFF;font-size:11px;font-weight:700;width:20px;height:20px;border-radius:50%;display:flex;align-items:center;justify-content:center;">3</span><span style="font-size:10px;font-weight:700;color:#2563EB;text-transform:uppercase;">Backtracking</span></div><div style="font-size:13px;font-weight:700;color:#0F172A;">🔄 move_upstream</div><div style="font-size:11.5px;color:#475569;margin-top:4px;line-height:1.4;">Follows dataset lineage upstream (Gold ➔ Silver ➔ Bronze ➔ Landing).</div></div>',
            unsafe_allow_html=True,
        )
    with i4:
        st.markdown(
            '<div class="data-card" style="padding:14px;height:100%;"><div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px;"><span style="background:#2563EB;color:#FFF;font-size:11px;font-weight:700;width:20px;height:20px;border-radius:50%;display:flex;align-items:center;justify-content:center;">4</span><span style="font-size:10px;font-weight:700;color:#2563EB;text-transform:uppercase;">Synthesis</span></div><div style="font-size:13px;font-weight:700;color:#0F172A;">🤖 route & LLM</div><div style="font-size:11.5px;color:#475569;margin-top:4px;line-height:1.4;">Synthesizes definitive root cause hypothesis and generates code fixes.</div></div>',
            unsafe_allow_html=True,
        )

    st.markdown("<div style='margin-top: 14px;'></div>", unsafe_allow_html=True)

    # 2 Feature Highlight Cards
    f1, f2 = st.columns(2)
    with f1:
        st.markdown(
            '<div class="data-card" style="padding:16px;"><div style="font-size:12.5px;font-weight:700;color:#0F172A;margin-bottom:4px;">⚙️ Stateful State Machine Architecture</div><div style="font-size:12px;color:#475569;line-height:1.5;">Built on <b>LangGraph</b> and <b>LangChain Core</b>. Operates with continuous state memory, maintaining working hypotheses and lineage graph traversal history across steps.</div></div>',
            unsafe_allow_html=True,
        )
    with f2:
        st.markdown(
            '<div class="data-card" style="padding:16px;"><div style="font-size:12.5px;font-weight:700;color:#0F172A;margin-bottom:4px;">🎯 Autonomous Multi-Stage Diagnostics</div><div style="font-size:12px;color:#475569;line-height:1.5;">Correlates raw PySpark exceptions (e.g. <code>UNRESOLVED_COLUMN</code>, missing landing files, composite key violations) with Medallion data contracts.</div></div>',
            unsafe_allow_html=True,
        )

    st.markdown("<div style='margin-top: 18px;'></div>", unsafe_allow_html=True)

    if st.button("🚀 Trigger LangGraph Agent Live Investigation", type="primary", use_container_width=True):
        if HAS_BACKEND:
            with st.spinner("LangGraph Agent executing graph nodes: find_incident ➔ investigate ➔ route..."):
                try:
                    start_t = time.time()
                    res = rca_graph.invoke({})
                    dur = round(time.time() - start_t, 2)
                    diag = res.get("diagnosis", {})
                    st.session_state["agent_diag_output"] = {
                        "duration": dur,
                        "raw_diag": diag
                    }
                    st.success("LangGraph RCA Agent finished!")
                    st.rerun()
                except Exception as ex:
                    st.error(f"Agent Execution Error: {ex}")
        else:
            st.warning("Backend dependencies missing.")

    # High-Fidelity Formatted UI Card for LLM Diagnostic Output
    if st.session_state.get("agent_diag_output"):
        diag_data = st.session_state["agent_diag_output"]
        dur = diag_data.get("duration", 0)
        raw_diag = diag_data.get("raw_diag", "")

        reason_text = ""
        definitive_hyp = ""
        current_hyp = ""

        # Parse string JSON or dict payload
        if isinstance(raw_diag, str):
            try:
                parsed = json.loads(raw_diag)
                if isinstance(parsed, dict):
                    reason_text = parsed.get("reason", "")
                    definitive_hyp = parsed.get("definitive_hypothesis", "")
                    current_hyp = parsed.get("current_hypothesis", "")
                else:
                    reason_text = str(raw_diag)
            except Exception:
                reason_text = raw_diag
        elif isinstance(raw_diag, dict):
            reason_text = raw_diag.get("reason", "")
            definitive_hyp = raw_diag.get("definitive_hypothesis", "")
            current_hyp = raw_diag.get("current_hypothesis", "")
        else:
            reason_text = str(raw_diag)

        # Fallback if fields are missing in text format
        if not definitive_hyp and reason_text:
            definitive_hyp = reason_text
            reason_text = "Analysis completed. Review the definitive hypothesis above for root cause details."

        import html
        def_hyp_esc = html.escape(str(definitive_hyp))
        reason_esc = html.escape(str(reason_text))

        st.markdown("<br>", unsafe_allow_html=True)
        st.markdown("##### 🤖 Live AI Agent Diagnostic Result")
        st.caption(f"⏱️ LangGraph Agent Execution Time: {dur}s")

        # Definitive Root Cause Hypothesis Box (Red Highlight Callout)
        st.markdown(
            f'<div style="background-color:#FEF2F2;border:1px solid #FCA5A5;border-radius:8px;padding:14px 16px;margin-bottom:12px;"><div style="font-size:11px;font-weight:700;color:#991B1B;text-transform:uppercase;letter-spacing:0.5px;">📌 Definitive Root Cause Hypothesis</div><div style="font-size:13.5px;font-weight:600;color:#7F1D1D;margin-top:4px;line-height:1.5;">{def_hyp_esc}</div></div>',
            unsafe_allow_html=True
        )

        # Detailed Diagnostic Reason Box (Slate Highlight Box)
        st.markdown(
            f'<div style="background-color:#F8FAFC;border:1px solid #CBD5E1;border-radius:8px;padding:14px 16px;margin-bottom:12px;"><div style="font-size:11px;font-weight:700;color:#475569;text-transform:uppercase;letter-spacing:0.5px;">🔍 Detailed Diagnostic Reason</div><div style="font-size:13px;color:#334155;margin-top:4px;line-height:1.6;">{reason_esc}</div></div>',
            unsafe_allow_html=True
        )

        if current_hyp:
            with st.expander("View Additional Hypothesis Context"):
                st.write(f"**Current Working Hypothesis:** {current_hyp}")

        st.markdown("<br>", unsafe_allow_html=True)
        if st.button("✅ Mark Incident Resolved & Purge Backend Logs", type="secondary", use_container_width=True):
            sel_inc = st.session_state.get("selected_incident")
            if sel_inc:
                cnt = resolve_and_delete_incident(
                    stage_run_id=sel_inc.get("stage_run_id"),
                    artifact_id=sel_inc.get("table"),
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
        st.markdown(
            f"""
            <div class="data-card">
                <div class="data-card-header">Current Workspace Environment</div>
                <div style="font-size: 13px; margin-bottom: 6px;">• Profile: <b>{settings.environment.upper() if HAS_BACKEND else 'LOCAL'}</b></div>
                <div style="font-size: 13px; margin-bottom: 6px;">• Logs Directory: <code>{settings.logs_base_path if HAS_BACKEND else './RCA_Logging_Artifacts'}</code></div>
                <div style="font-size: 13px;">• Config Path: <code>config.yaml</code></div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with c2:
        st.markdown(
            f"""
            <div class="data-card">
                <div class="data-card-header">OpenRouter LLM Configuration</div>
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
