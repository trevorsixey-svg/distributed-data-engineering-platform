"""Streamlit dashboard for the synthetic event lakehouse."""
from __future__ import annotations
import json
from pathlib import Path
import pandas as pd
import plotly.express as px
import streamlit as st
from data_platform.pipeline import run_pipeline
from data_platform.warehouse import query_category_performance, query_hourly_activity

ROOT=Path(__file__).resolve().parent
DATA=ROOT/"data"; REPORTS=ROOT/"reports"
st.set_page_config(page_title="Distributed Data Intelligence",page_icon="🛰️",layout="wide")
st.markdown("""<style>
.stApp,[data-testid="stAppViewContainer"],[data-testid="stMain"]{background:#f4f7fb!important;color:#17243a!important}
.block-container{max-width:1450px;padding-top:1.4rem}
[data-testid="stMarkdownContainer"],[data-testid="stMarkdownContainer"] p,[data-testid="stMarkdownContainer"] h1,[data-testid="stMarkdownContainer"] h2,[data-testid="stMarkdownContainer"] h3,[data-testid="stWidgetLabel"],[data-testid="stMetricLabel"],[data-testid="stMetricValue"]{color:#17243a!important}
[data-testid="stMetric"]{background:#fff!important;border:1px solid #e2e9f1;border-radius:14px;padding:14px}
.hero{padding:2rem;border-radius:20px;color:white;background:linear-gradient(115deg,#14243d,#245b70);margin-bottom:1rem}
.hero h1{color:white!important;font-size:2.6rem}.hero p{color:#e0ebf5!important}
</style>""",unsafe_allow_html=True)
required=[DATA/"gold"/"category"/"category.parquet",DATA/"gold"/"hourly"/"hourly.parquet",REPORTS/"run_summary.json"]
if not all(p.exists() for p in required):
    with st.spinner("Generating synthetic events and building the Bronze-Silver-Gold lakehouse..."):
        run_pipeline(50000,42)
summary=json.loads((REPORTS/"run_summary.json").read_text())
category=query_category_performance(DATA/"gold"); hourly=query_hourly_activity(DATA/"gold")
st.markdown("<section class='hero'><div>DATA ENGINEERING · STREAMING · LAKEHOUSE ANALYTICS</div><h1>Distributed Data<br>Intelligence Platform</h1><p>Event ingestion, medallion data processing, analytical SQL and pipeline-quality observability.</p></section>",unsafe_allow_html=True)
st.caption("Synthetic retail event workload · Parquet medallion storage · DuckDB analytical queries")
m=st.columns(4);m[0].metric("Raw events",f"{summary['raw_events']:,}");m[1].metric("Valid events",f"{summary['valid_events']:,}");m[2].metric("Rejected events",f"{summary['rejected_events']:,}");m[3].metric("Pipeline duration",f"{summary['pipeline_duration_seconds']:.2f}s")
st.warning("Synthetic data only. Local mode is a single-process reference pipeline; Kafka and Spark are optional integration paths and are not required for this dashboard.")
tabs=st.tabs(["Platform overview","Gold analytics","Data quality","Architecture & run metadata"])
with tabs[0]:
    a,b=st.columns(2)
    a.plotly_chart(px.bar(category,x="category",y="events",color="category",title="Events by product category",template="plotly_white"),use_container_width=True)
    b.plotly_chart(px.line(hourly,x="event_hour",y="events",title="Hourly event volume",template="plotly_white"),use_container_width=True)
    st.markdown("### Medallion layers")
    st.dataframe(pd.DataFrame([{"Layer":"Bronze","Purpose":"Immutable raw events","Path":summary["bronze_path"]},{"Layer":"Silver","Purpose":"Validated, typed and deduplicated records","Path":summary["silver_path"]},{"Layer":"Gold","Purpose":"Curated analytical aggregates","Path":"data/gold/"}]),use_container_width=True,hide_index=True)
with tabs[1]:
    st.markdown("### Category performance (DuckDB over Parquet)")
    st.dataframe(category.round(2),use_container_width=True,hide_index=True)
    st.download_button("Download category aggregates",category.to_csv(index=False),"category_aggregates.csv","text/csv")
    st.plotly_chart(px.bar(category,x="category",y="gross_value",color="category",title="Gross event value by category",template="plotly_white"),use_container_width=True)
with tabs[2]:
    st.json(summary)
    st.metric("Rejection rate",f"{summary['rejection_rate']:.2%}")
    st.metric("Duplicate event IDs after Silver deduplication",summary["duplicate_event_ids"])
with tabs[3]:
    st.markdown("Bronze → Silver → Gold → DuckDB / Parquet → Streamlit")
    st.markdown("Optional services: Kafka KRaft for streaming ingestion, MinIO for S3-compatible object storage, Spark for distributed aggregation, and Airflow for scheduled orchestration.")
    st.download_button("Download run summary",json.dumps(summary,indent=2),"run_summary.json","application/json")
