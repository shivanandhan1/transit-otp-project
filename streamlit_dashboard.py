"""
Live Streamlit dashboard — queries TRANSIT_OTP.DBT_DEV.MART_OTP_BY_STOP
and TRANSIT_OTP.RAW.OTP_RESULTS directly from Snowflake on every load,
so the dashboard always reflects the latest Airflow pipeline run.

Install dependencies (already in your .venv from earlier):
    pip install streamlit snowflake-connector-python pandas plotly

Run with:
    cd ~/transit-otp-project
    streamlit run streamlit_dashboard.py

The dashboard reads Snowflake credentials from environment variables,
the same pattern used throughout this project — no password in code.
Set these before running (or add to your shell profile):
    export SNOWFLAKE_ACCOUNT="sngwtye-vr40878"
    export SNOWFLAKE_USER="SHIVANANDHAN1"
    export SNOWFLAKE_PASSWORD="your-password"
    export SNOWFLAKE_WAREHOUSE="COMPUTE_WH"
    export SNOWFLAKE_DATABASE="TRANSIT_OTP"
    export SNOWFLAKE_ROLE="ACCOUNTADMIN"
"""

import os
from datetime import datetime

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import snowflake.connector
import streamlit as st

# ── Page config ──────────────────────────────────────────────────────────────

st.set_page_config(
    page_title="NYC L train · On-time performance",
    page_icon="🚇",
    layout="wide",
)

# ── Styling ───────────────────────────────────────────────────────────────────

st.markdown("""
<style>
  [data-testid="stAppViewContainer"] { background: #f5f4f0; }
  [data-testid="stHeader"] { background: transparent; }
  .kpi-label { font-size: 12px; font-weight: 500; color: #5f5e5a; margin: 0; }
  .kpi-value { font-size: 32px; font-weight: 500; margin: 0; line-height: 1.1; }
  .kpi-sub   { font-size: 12px; color: #888780; margin: 4px 0 0; }
</style>
""", unsafe_allow_html=True)

# ── Snowflake connection ──────────────────────────────────────────────────────

@st.cache_resource
def get_connection():
    """
    Cache the Snowflake connection across reruns so the dashboard doesn't
    open a new connection on every filter interaction — just on cold start
    or when the user explicitly clicks 'Refresh data'.
    """
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "TRANSIT_OTP"),
        role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    )


@st.cache_data(ttl=1800)  # re-query Snowflake at most every 30 minutes
def load_mart() -> pd.DataFrame:
    conn = get_connection()
    df = pd.read_sql("""
        SELECT
            stop_id,
            total_predictions,
            on_time_count,
            avg_delay_seconds,
            min_delay_seconds,
            max_delay_seconds,
            on_time_pct
        FROM TRANSIT_OTP.DBT_DEV.MART_OTP_BY_STOP
        ORDER BY on_time_pct ASC
    """, conn)
    df.columns = df.columns.str.lower()
    return df


@st.cache_data(ttl=1800)
def load_raw() -> pd.DataFrame:
    conn = get_connection()
    df = pd.read_sql("""
        SELECT
            stop_id,
            delay_seconds,
            on_time,
            loaded_at,
            TO_TIMESTAMP_NTZ(predicted_epoch) AS predicted_at
        FROM TRANSIT_OTP.RAW.OTP_RESULTS
    """, conn)
    df.columns = df.columns.str.lower()
    return df


@st.cache_data(ttl=1800)
def load_last_run_time() -> str:
    conn = get_connection()
    df = pd.read_sql("""
        SELECT MAX(loaded_at) AS last_loaded
        FROM TRANSIT_OTP.RAW.OTP_RESULTS
    """, conn)
    # Snowflake returns column names uppercased by default
    col = df.columns[0]
    val = df[col].iloc[0]
    if val is None:
        return "No data yet"
    return pd.Timestamp(val).strftime("%Y-%m-%d %H:%M UTC")

# ── Header ────────────────────────────────────────────────────────────────────

col_title, col_refresh = st.columns([4, 1])
with col_title:
    st.markdown("## 🚇 NYC L train · On-time performance")
    st.caption("Live data from GTFS-realtime pipeline · Snowflake + dbt + Airflow")

with col_refresh:
    st.write("")
    if st.button("↻ Refresh data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

# ── Load data ─────────────────────────────────────────────────────────────────

with st.spinner("Querying Snowflake..."):
    try:
        mart_df = load_mart()
        raw_df = load_raw()
        last_run = load_last_run_time()
    except Exception as e:
        st.error(f"Could not connect to Snowflake: {e}")
        st.info("Make sure your SNOWFLAKE_* environment variables are set and the warehouse is running.")
        st.stop()

st.caption(f"Last pipeline run: {last_run}")

# ── KPI cards ─────────────────────────────────────────────────────────────────

if mart_df.empty:
    st.warning("No data in the mart table yet — trigger an Airflow pipeline run first.")
    st.stop()

total_preds = int(mart_df["total_predictions"].sum())
overall_otp = round(
    (mart_df["on_time_pct"] * mart_df["total_predictions"]).sum()
    / mart_df["total_predictions"].sum(), 1
)
avg_delay = round(
    (mart_df["avg_delay_seconds"] * mart_df["total_predictions"]).sum()
    / mart_df["total_predictions"].sum(), 1
)
worst_stop = mart_df.iloc[0]["stop_id"]
worst_pct = mart_df.iloc[0]["on_time_pct"]

c1, c2, c3, c4 = st.columns(4)

with c1:
    st.markdown(f"""
    <div style="background:#E1F5EE;padding:1rem 1.25rem;border-radius:12px;border:0.5px solid #C8EBE0">
      <p class="kpi-label" style="color:#0F6E56">On-time %</p>
      <p class="kpi-value" style="color:#04342C">{overall_otp}%</p>
    </div>""", unsafe_allow_html=True)

with c2:
    direction = "early" if avg_delay < 0 else "late"
    color = "#185FA5" if avg_delay < 0 else "#854F0B"
    bg = "#E6F1FB" if avg_delay < 0 else "#FAEEDA"
    border = "#C3DCEF" if avg_delay < 0 else "#F0D9B3"
    st.markdown(f"""
    <div style="background:{bg};padding:1rem 1.25rem;border-radius:12px;border:0.5px solid {border}">
      <p class="kpi-label" style="color:{color}">Avg delay</p>
      <p class="kpi-value" style="color:{color}">{avg_delay:+.1f}s</p>
      <p class="kpi-sub">running {direction}</p>
    </div>""", unsafe_allow_html=True)

with c3:
    st.markdown(f"""
    <div style="background:#FFF8EC;padding:1rem 1.25rem;border-radius:12px;border:0.5px solid #F0D9B3">
      <p class="kpi-label" style="color:#854F0B">Total predictions</p>
      <p class="kpi-value" style="color:#412402">{total_preds:,}</p>
    </div>""", unsafe_allow_html=True)

with c4:
    st.markdown(f"""
    <div style="background:#FCEBEB;padding:1rem 1.25rem;border-radius:12px;border:0.5px solid #F5CCCC">
      <p class="kpi-label" style="color:#A32D2D">Worst stop</p>
      <p class="kpi-value" style="color:#501313">{worst_stop}</p>
      <p class="kpi-sub">{worst_pct}% on-time</p>
    </div>""", unsafe_allow_html=True)

st.write("")

# ── Charts ────────────────────────────────────────────────────────────────────

col_bar, col_scatter = st.columns([1.3, 1])

with col_bar:
    st.markdown("**On-time % by stop (worst 15)**")
    worst15 = mart_df.head(15).copy()
    worst15["color"] = worst15["on_time_pct"].apply(
        lambda p: "#E24B4A" if p < 85 else "#EF9F27" if p < 95 else "#1D9E75"
    )
    fig_bar = px.bar(
        worst15,
        x="on_time_pct",
        y="stop_id",
        orientation="h",
        color="color",
        color_discrete_map="identity",
        hover_data={"total_predictions": True, "avg_delay_seconds": ":.1f", "color": False},
        labels={"on_time_pct": "On-time %", "stop_id": "Stop", "total_predictions": "Predictions", "avg_delay_seconds": "Avg delay (s)"},
    )
    fig_bar.update_layout(
        showlegend=False,
        plot_bgcolor="white",
        paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=0, r=20, t=10, b=30),
        xaxis=dict(range=[0, 100], ticksuffix="%"),
        yaxis=dict(autorange="reversed"),
        height=380,
    )
    st.plotly_chart(fig_bar, use_container_width=True)
    st.caption("Red < 85% · Amber 85–95% · Green ≥ 95%")

with col_scatter:
    st.markdown("**Delay distribution (all predictions)**")
    scatter_df = raw_df.copy()
    scatter_df["color"] = scatter_df["delay_seconds"].apply(
        lambda d: "#E24B4A" if abs(d) > 120 else "#378ADD"
    )
    fig_scatter = px.scatter(
        scatter_df,
        x=scatter_df.index,
        y="delay_seconds",
        color="color",
        color_discrete_map="identity",
        hover_data={"stop_id": True, "delay_seconds": True, "color": False},
        labels={"delay_seconds": "Delay (seconds)", "stop_id": "Stop"},
    )
    fig_scatter.add_hline(y=120, line_dash="dot", line_color="#E24B4A", opacity=0.5, annotation_text="+2 min")
    fig_scatter.add_hline(y=-120, line_dash="dot", line_color="#E24B4A", opacity=0.5, annotation_text="−2 min")
    fig_scatter.update_layout(
        showlegend=False,
        plot_bgcolor="white",
        paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=0, r=20, t=10, b=30),
        xaxis=dict(showticklabels=False, title=""),
        height=380,
    )
    st.plotly_chart(fig_scatter, use_container_width=True)
    st.caption("Red = outside ±2 min threshold · Blue = on-time window")

# ── Stop detail table ─────────────────────────────────────────────────────────

st.divider()
st.markdown("**All stops — detailed breakdown**")

display_df = mart_df.rename(columns={
    "stop_id": "Stop",
    "total_predictions": "Predictions",
    "on_time_count": "On-time",
    "on_time_pct": "On-time %",
    "avg_delay_seconds": "Avg delay (s)",
    "min_delay_seconds": "Min delay (s)",
    "max_delay_seconds": "Max delay (s)",
}).reset_index(drop=True)

st.dataframe(
    display_df,
    use_container_width=True,
    hide_index=True,
    column_config={
        "On-time %": st.column_config.ProgressColumn(
            "On-time %",
            min_value=0,
            max_value=100,
            format="%.1f%%",
        ),
    }
)
