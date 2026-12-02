"""Streamlit operations console for the synthetic event lakehouse."""
from __future__ import annotations
import copy
import json
from pathlib import Path
import pandas as pd
import plotly.express as px
import plotly.io as pio
import streamlit as st
from data_platform.pipeline import run_pipeline
from data_platform.warehouse import query_category_performance, query_hourly_activity

ROOT=Path(__file__).resolve().parent
DATA=ROOT/"data"
REPORTS=ROOT/"reports"

# Branded Plotly template used by all analytical charts.
_modern_template = copy.deepcopy(pio.templates["plotly_white"])
_modern_template.layout.update(
    paper_bgcolor="rgba(255,255,255,0)",
    plot_bgcolor="rgba(255,255,255,0)",
    font={"family": "DM Sans, Inter, sans-serif", "size": 12, "color": "#526176"},
    colorway=["#20B8A7", "#1E3A5F", "#27A9C0", "#D8AC58", "#9278D6", "#5E9F84"],
    title={
        "font": {"family": "Manrope, DM Sans, sans-serif", "size": 16, "color": "#17243A"},
        "x": 0.025,
        "xanchor": "left",
    },
    xaxis={
        "showgrid": True,
        "gridcolor": "#E8EEF5",
        "zeroline": False,
        "linecolor": "#DCE5EE",
        "ticks": "outside",
        "tickfont": {"color": "#718096", "size": 11},
    },
    yaxis={
        "showgrid": True,
        "gridcolor": "#E8EEF5",
        "zeroline": False,
        "linecolor": "#DCE5EE",
        "ticks": "outside",
        "tickfont": {"color": "#718096", "size": 11},
    },
    legend={"bgcolor": "rgba(255,255,255,0)", "font": {"size": 11, "color": "#526176"}},
    hoverlabel={
        "bgcolor": "#14243A",
        "bordercolor": "#20B8A7",
        "font": {"color": "#F8FAFC", "family": "DM Sans, sans-serif", "size": 12},
    },
    margin={"l": 48, "r": 24, "t": 62, "b": 46},
)
pio.templates["portfolio_modern"] = _modern_template
pio.templates.default = "portfolio_modern"

st.set_page_config(page_title="Distributed Data Intelligence",page_icon="🛰️",layout="wide",initial_sidebar_state="expanded")
st.markdown("""
<style>
@import url("https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700;800&family=Manrope:wght@500;600;700&display=swap");

:root{--ink:#17243a;--muted:#64748b;--line:#e3eaf1;--blue:#315b91;--teal:#16877f;--gold:#d69e36;--canvas:#f3f6fa}
.stApp,[data-testid="stAppViewContainer"],[data-testid="stMain"]{background:var(--canvas)!important;color:var(--ink)!important}
.block-container{max-width:1480px;padding-top:1.35rem;padding-bottom:3rem}
[data-testid="stSidebar"]{background:#fff;border-right:1px solid var(--line)}
[data-testid="stMarkdownContainer"],[data-testid="stMarkdownContainer"] p,[data-testid="stMarkdownContainer"] li,[data-testid="stMarkdownContainer"] h1,[data-testid="stMarkdownContainer"] h2,[data-testid="stMarkdownContainer"] h3,[data-testid="stWidgetLabel"],[data-testid="stMetricLabel"],[data-testid="stMetricValue"],label{color:var(--ink)!important}
.hero{padding:2.1rem 2.3rem;border-radius:22px;color:#fff;background:linear-gradient(118deg,#13263c 0%,#1f5367 58%,#16877f 100%);margin-bottom:1.15rem;box-shadow:0 14px 34px rgba(25,48,78,.12);position:relative;overflow:hidden}
.hero:after{content:"";position:absolute;width:270px;height:270px;right:-85px;top:-155px;border:1px solid rgba(255,255,255,.18);border-radius:50%;box-shadow:0 0 0 30px rgba(255,255,255,.04),0 0 0 65px rgba(255,255,255,.025)}
.hero .eyebrow{font-size:.72rem;font-weight:800;letter-spacing:.14em;text-transform:uppercase;color:#cfe8e7}
.hero h1{color:#fff!important;font-size:clamp(2rem,4vw,3rem);line-height:1.08;letter-spacing:-.04em;margin:.65rem 0}
.hero p{color:#e1edf5!important;max-width:850px;line-height:1.65;margin:0}
.section-kicker{font-size:.69rem;font-weight:800;letter-spacing:.14em;text-transform:uppercase;color:var(--teal);margin:.3rem 0 .2rem}
.section-title{font-size:1.4rem;font-weight:760;letter-spacing:-.025em;color:var(--ink);margin:0}
.section-copy{color:var(--muted);font-size:.9rem;margin:.2rem 0 1rem}
[data-testid="stMetric"]{background:#fff!important;border:1px solid var(--line);border-radius:15px;padding:15px 17px;box-shadow:0 4px 14px rgba(25,48,78,.035)}
[data-testid="stMetricLabel"]{color:var(--muted)!important}[data-testid="stMetricValue"]{color:var(--ink)!important;font-weight:760}
[data-testid="stPlotlyChart"],[data-testid="stDataFrame"]{background:#fff;border:1px solid var(--line);border-radius:14px;padding:8px}
[data-testid="stTabs"] [data-baseweb="tab-list"]{gap:7px;border-bottom:1px solid var(--line)}
[data-testid="stTabs"] button[role="tab"]{padding:.72rem .9rem;font-weight:650;color:#41536a!important}
[data-testid="stTabs"] button[role="tab"][aria-selected="true"]{color:var(--blue)!important}
.stButton>button,.stDownloadButton>button{border-radius:10px;font-weight:650}
div[data-testid="stExpander"]{background:#fff;border:1px solid var(--line);border-radius:12px}
.layer-card{height:100%;padding:1rem 1.1rem;border:1px solid var(--line);border-radius:14px;background:#fff}
.layer-label{font-size:.68rem;font-weight:800;letter-spacing:.12em;text-transform:uppercase;margin-bottom:.45rem}
.layer-card h3{font-size:1.08rem;margin:0 0 .35rem;color:#17243a}
.layer-card p{font-size:.83rem;color:#64748b;margin:0;line-height:1.5}
.layer-dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px}
.footer{border-top:1px solid var(--line);margin-top:2rem;padding-top:1rem;color:#718096;font-size:.78rem}

@media(max-width:900px){.block-container{padding-left:1rem;padding-right:1rem}.hero{padding:1.55rem}}
@media(max-width:600px){.block-container{padding-top:.8rem}.hero h1{font-size:1.9rem}.section-title{font-size:1.2rem}[data-testid="stMetric"]{padding:11px}}
[data-testid="stMetric"],[data-testid="stPlotlyChart"],[data-testid="stDataFrame"],.layer-card{transition:box-shadow .18s ease,border-color .18s ease,transform .18s ease}
[data-testid="stMetric"]:hover,[data-testid="stPlotlyChart"]:hover,.layer-card:hover{box-shadow:0 10px 26px rgba(20,36,61,.08);border-color:#cbd8e6;transform:translateY(-1px)}
.stButton>button,.stDownloadButton>button{min-height:2.55rem;transition:all .16s ease}
.stButton>button:hover,.stDownloadButton>button:hover{transform:translateY(-1px);box-shadow:0 7px 18px rgba(20,36,61,.13)}
button:focus-visible,input:focus-visible{outline:3px solid rgba(22,135,127,.35)!important;outline-offset:2px}

/* Premium product-shell design system */
:root{--brand-accent:#20B8A7;--brand-accent-rgb:32,184,167;--brand-dark:#0D202B;--brand-mid:#174456;--brand-deep:#126D67}
.stApp,[data-testid="stAppViewContainer"],[data-testid="stMain"]{background:radial-gradient(ellipse at 92% 0%,rgba(32,184,167,.075),transparent 31%),linear-gradient(180deg,#f8faff 0%,#f2f5fa 100%)!important}
[data-testid="stHeader"]{background:rgba(248,250,255,.78)!important;backdrop-filter:blur(14px)}
.block-container{max-width:1580px!important;padding-top:1.15rem!important;padding-bottom:3.2rem!important}
[data-testid="stSidebar"]{background:linear-gradient(180deg,#0D202B 0%,#174456 58%,#126D67 100%)!important;border-right:1px solid rgba(255,255,255,.08)!important}
[data-testid="stSidebar"] [data-testid="stSidebarContent"]{background:transparent!important}
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"],[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p,[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] strong,[data-testid="stSidebar"] label,[data-testid="stSidebar"] [data-testid="stWidgetLabel"],[data-testid="stSidebar"] [data-testid="stCaptionContainer"],[data-testid="stSidebar"] [data-testid="stCaptionContainer"] p{color:#d9e4f2!important}
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] strong{color:#fff!important}
[data-testid="stSidebar"] hr{border-color:rgba(255,255,255,.12)!important}
.product-brand{display:flex;align-items:center;gap:12px;padding:13px 12px;margin:0 0 15px;border:1px solid rgba(255,255,255,.13);border-radius:16px;background:linear-gradient(135deg,rgba(255,255,255,.11),rgba(255,255,255,.035));box-shadow:0 12px 28px rgba(0,0,0,.12)}
.product-mark{display:grid;place-items:center;flex:0 0 42px;height:42px;border-radius:13px;color:#fff;font-size:22px;font-weight:800;background:linear-gradient(145deg,var(--brand-accent),var(--brand-deep));box-shadow:0 7px 18px rgba(32,184,167,.25)}
.product-copy{display:flex;flex:1;min-width:0;flex-direction:column;gap:3px}.product-copy strong{font-size:.78rem;letter-spacing:.09em;line-height:1.2;color:#fff}.product-copy span{font-size:.62rem;letter-spacing:.12em;text-transform:uppercase;color:#aebed1}.product-index{font-size:.7rem;font-weight:800;color:#cbd8e8;border-left:1px solid rgba(255,255,255,.14);padding-left:10px}
[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"]{gap:6px}
[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"]>label{width:100%;padding:9px 11px;border:1px solid transparent;border-radius:11px;background:rgba(255,255,255,.035);transition:all .16s ease}
[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"]>label:hover{background:rgba(255,255,255,.09);border-color:rgba(255,255,255,.1)}
[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"]>label:has(input:checked){background:linear-gradient(100deg,rgba(32,184,167,.28),rgba(255,255,255,.075));border-color:rgba(32,184,167,.48);box-shadow:inset 3px 0 0 var(--brand-accent)}
[data-testid="stSidebar"] [data-testid="stRadio"] label p{font-size:.84rem;font-weight:620;color:#dce8f5!important}
[data-testid="stSidebar"] [data-testid="stRadio"] label:has(input:checked) p{color:#fff!important}
[data-testid="stSidebar"] [data-baseweb="select"]>div{background:rgba(255,255,255,.09)!important;border-color:rgba(255,255,255,.18)!important;color:#fff!important}
[data-testid="stSidebar"] [data-baseweb="select"] input{color:#fff!important}
[data-testid="stSidebar"] .stButton>button{border:1px solid rgba(255,255,255,.18)!important;border-radius:11px!important;background:rgba(255,255,255,.085)!important;color:#f7fbff!important;font-weight:680;transition:all .16s ease}
[data-testid="stSidebar"] .stButton>button:hover{background:rgba(32,184,167,.22)!important;border-color:rgba(32,184,167,.48)!important;transform:translateY(-1px)}
.hero{position:relative;isolation:isolate;overflow:hidden;border:1px solid rgba(255,255,255,.12)!important;border-radius:25px!important;padding:2.35rem 2.55rem!important;background:radial-gradient(circle at 83% 22%,rgba(32,184,167,.34),transparent 27%),linear-gradient(118deg,#0D202B 0%,#174456 58%,#126D67 100%)!important;box-shadow:0 22px 55px rgba(17,31,53,.18)!important}
.hero:before{content:"";position:absolute;inset:0;z-index:-1;pointer-events:none;opacity:.18;background-image:linear-gradient(rgba(255,255,255,.22) 1px,transparent 1px),linear-gradient(90deg,rgba(255,255,255,.22) 1px,transparent 1px);background-size:34px 34px;mask-image:linear-gradient(90deg,transparent 5%,#000 100%)}
.hero:after{content:"";position:absolute;z-index:-1;width:310px;height:310px;right:-95px;top:-180px;border:1px solid rgba(255,255,255,.23);border-radius:50%;box-shadow:0 0 0 32px rgba(255,255,255,.045),0 0 0 70px rgba(255,255,255,.025)}
.hero h1{font-size:clamp(2.25rem,4.5vw,3.55rem)!important;letter-spacing:-.055em!important;line-height:1.02!important;color:#fff!important}
.hero p{font-size:.98rem!important;max-width:900px!important;color:#e5eef8!important}
.hero .eyebrow{font-size:.68rem!important;letter-spacing:.19em!important;color:#c8dcf3!important}
.section-title{font-size:1.5rem!important;letter-spacing:-.04em!important;font-weight:790!important}
.section-copy{font-size:.92rem!important;line-height:1.55!important;color:#697b91!important}
.section-kicker{letter-spacing:.17em!important;font-size:.67rem!important;color:var(--brand-accent)!important}
[data-testid="stMetric"]{position:relative;overflow:hidden;background:linear-gradient(180deg,#fff 0%,#fbfcff 100%)!important;border:1px solid #e1e8f1!important;border-radius:17px!important;padding:17px 18px!important;box-shadow:0 8px 22px rgba(22,42,70,.055)!important;transition:transform .18s ease,box-shadow .18s ease,border-color .18s ease}
[data-testid="stMetric"]:before{content:"";position:absolute;left:0;top:0;bottom:0;width:3px;background:linear-gradient(180deg,var(--brand-accent),var(--brand-deep))}
[data-testid="stMetric"]:hover{transform:translateY(-2px);box-shadow:0 15px 30px rgba(22,42,70,.1)!important;border-color:#cbd8e8!important}
[data-testid="stMetricLabel"] p{font-size:.76rem!important;font-weight:680!important;color:#708096!important}
[data-testid="stMetricValue"]{font-size:1.65rem!important;font-weight:790!important;letter-spacing:-.04em;color:#15263d!important}
[data-testid="stPlotlyChart"],[data-testid="stDataFrame"]{background:#fff!important;border:1px solid #e2e9f1!important;border-radius:17px!important;padding:9px!important;box-shadow:0 7px 20px rgba(22,42,70,.04)!important}
[data-testid="stTabs"] [data-baseweb="tab-list"]{gap:7px;border-bottom:1px solid #e3eaf2}
[data-testid="stTabs"] button[role="tab"]{border-radius:10px 10px 0 0;font-weight:680;padding:.75rem 1rem}
[data-testid="stTabs"] button[role="tab"][aria-selected="true"]{color:var(--brand-accent)!important;border-bottom-color:var(--brand-accent)!important}
div[data-testid="stExpander"]{background:#fff;border:1px solid #e2e9f1;border-radius:13px;overflow:hidden}
[data-testid="stTextInput"] input,[data-testid="stNumberInput"] input,[data-testid="stTextArea"] textarea{border-radius:10px!important;border-color:#dbe4ee!important;background:#fff!important}
[data-baseweb="select"]>div{border-radius:10px!important;border-color:#dbe4ee!important}
.stButton>button,.stDownloadButton>button{min-height:2.65rem;border-radius:11px!important;font-weight:720!important;transition:transform .16s ease,box-shadow .16s ease,filter .16s ease}
.stButton>button[kind="primary"],.stButton>button[data-testid="stBaseButton-primary"]{background:linear-gradient(110deg,var(--brand-accent),var(--brand-deep))!important;color:#fff!important;border:0!important;box-shadow:0 7px 18px rgba(32,184,167,.2)!important}
.stButton>button[kind="primary"]:hover,.stButton>button[data-testid="stBaseButton-primary"]:hover{filter:brightness(1.06);transform:translateY(-1px);box-shadow:0 11px 24px rgba(32,184,167,.26)!important}
.stDownloadButton>button{background:#fff!important;border:1px solid #d9e3ee!important;color:#304761!important}
.stDownloadButton>button:hover{border-color:var(--brand-accent)!important;transform:translateY(-1px)}
[data-testid="stAlert"]{border-radius:13px!important}
[data-testid="stProgressBar"]>div>div{background:linear-gradient(90deg,var(--brand-accent),var(--brand-deep))!important}
.footer{border-top:1px solid #e0e7f0;margin-top:2.2rem;padding-top:1.15rem;color:#75849a;font-size:.78rem}
button:focus-visible,input:focus-visible,textarea:focus-visible{outline:3px solid rgba(32,184,167,.34)!important;outline-offset:2px}
@media(max-width:900px){.block-container{padding-left:1rem!important;padding-right:1rem!important}.hero{padding:1.65rem!important}}
@media(max-width:600px){.block-container{padding-top:.75rem!important}.hero{border-radius:17px!important;padding:1.35rem!important}.hero h1{font-size:2rem!important}.section-title{font-size:1.2rem!important}[data-testid="stMetric"]{padding:11px!important}}


/* Modern product refinement: typography, surfaces, motion and responsive spacing */
html,body,[class*="css"]{font-family:"DM Sans","Inter",system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif!important}
h1,h2,h3,h4,[data-testid="stMetricValue"]{font-family:"Manrope","DM Sans",sans-serif!important}
[data-testid="stMain"]{background-image:radial-gradient(ellipse at 5% 18%,rgba(32,184,167,.045),transparent 28%)}
.product-topbar{
  position:relative;display:flex;align-items:center;justify-content:space-between;gap:14px;
  overflow:hidden;padding:11px 15px;margin:0 0 15px;border:1px solid rgba(218,228,240,.92);
  border-radius:16px;background:rgba(255,255,255,.78);
  box-shadow:0 8px 24px rgba(18,38,63,.045);backdrop-filter:blur(18px)
}
.product-topbar:after{content:"";position:absolute;right:-45px;top:-85px;width:180px;height:180px;border-radius:50%;background:radial-gradient(circle,rgba(32,184,167,.12),transparent 68%);pointer-events:none}
.product-topbar__left{display:flex;align-items:center;gap:11px;min-width:0}
.product-topbar__mark{display:grid;place-items:center;width:34px;height:34px;flex:0 0 34px;border-radius:11px;color:#fff;font-size:18px;font-weight:800;background:linear-gradient(145deg,#20B8A7,#20B8A799);box-shadow:0 5px 14px rgba(32,184,167,.22)}
.product-topbar__identity{display:flex;flex-direction:column;gap:2px;min-width:0}
.product-topbar__identity strong{font-size:.72rem;letter-spacing:.1em;color:#182b43;line-height:1.2}
.product-topbar__identity small{font-size:.62rem;letter-spacing:.105em;text-transform:uppercase;color:#8290a3;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.product-topbar__right{display:flex;align-items:center;gap:10px;z-index:1}
.product-topbar__tag{display:inline-flex;align-items:center;gap:7px;border:1px solid rgba(32,184,167,.2);border-radius:999px;padding:6px 10px;background:rgba(32,184,167,.07);font-size:.61rem;font-weight:800;letter-spacing:.1em;color:#3d526b;white-space:nowrap}
.product-topbar__dot{width:6px;height:6px;border-radius:50%;background:#20B8A7;box-shadow:0 0 0 4px rgba(32,184,167,.12)}
.product-topbar__index{font-size:.62rem;font-weight:800;letter-spacing:.1em;color:#8a97a8;white-space:nowrap}
.hero{transition:box-shadow .22s ease,transform .22s ease}
.hero:hover{box-shadow:0 25px 62px rgba(17,31,53,.21)!important}
.hero h1{font-family:"Manrope","DM Sans",sans-serif!important}
.hero .chips span,.hero .hero-chip{backdrop-filter:blur(10px);transition:background .16s ease,border-color .16s ease,transform .16s ease}
.hero .chips span:hover,.hero .hero-chip:hover{background:rgba(255,255,255,.16);border-color:rgba(255,255,255,.36);transform:translateY(-1px)}
.section-title{font-family:"Manrope","DM Sans",sans-serif!important}
[data-testid="stVerticalBlockBorderWrapper"]{border-radius:17px!important;border-color:#e1e8f1!important;background:rgba(255,255,255,.7)!important}
[data-testid="stForm"]{padding:16px 17px!important;border:1px solid #e2e9f1!important;border-radius:17px!important;background:rgba(255,255,255,.76)!important;box-shadow:0 7px 22px rgba(22,42,70,.035)!important}
[data-testid="stPlotlyChart"]{transition:transform .18s ease,box-shadow .18s ease}
[data-testid="stPlotlyChart"]:hover{transform:translateY(-1px);box-shadow:0 13px 28px rgba(22,42,70,.075)!important}
[data-testid="stDataFrame"]{overflow:hidden}
[data-testid="stDataFrame"] iframe{border-radius:11px}
[data-testid="stTabs"] button[role="tab"]{transition:color .16s ease,background .16s ease}
[data-testid="stTabs"] button[role="tab"]:hover{background:rgba(32,184,167,.055)}
[data-testid="stExpander"] summary{font-weight:650}
.stButton>button,.stDownloadButton>button{letter-spacing:.005em}
.stButton>button:active,.stDownloadButton>button:active{transform:translateY(1px) scale(.995)}
[data-testid="stFileUploader"] section{border-radius:14px;border-color:#d7e2ed;background:rgba(255,255,255,.72)}
[data-testid="stAlert"]{box-shadow:0 4px 14px rgba(22,42,70,.035)}
[data-testid="stCaptionContainer"] p{letter-spacing:.005em}
@media(max-width:760px){
 .product-topbar{align-items:flex-start;padding:10px 11px}
 .product-topbar__right{flex-direction:column;align-items:flex-end;gap:5px}
 .product-topbar__index{font-size:.55rem}
 .product-topbar__tag{font-size:.55rem;padding:5px 8px}
 .product-topbar__identity small{max-width:180px}
}
@media(prefers-reduced-motion:reduce){
 *,*::before,*::after{scroll-behavior:auto!important;transition:none!important;animation:none!important}
}


/* GradeHelperAI-inspired premium product experience */
:root{
  --gh-navy:#123B70;
  --gh-blue:#2878D0;
  --gh-blue-deep:#1E5FA8;
  --gh-gold:#F4A62A;
  --gh-ink:#26384D;
  --gh-muted:#697B90;
  --gh-line:#E3EBF4;
  --gh-canvas:#F4F7FB;
}
html,body,[class*="css"]{font-family:"DM Sans",Inter,Arial,sans-serif!important}
h1,h2,h3,h4,[data-testid="stMarkdownContainer"] h1,[data-testid="stMarkdownContainer"] h2,[data-testid="stMarkdownContainer"] h3{font-family:"Manrope","DM Sans",sans-serif!important;letter-spacing:-.025em}
.stApp,[data-testid="stAppViewContainer"],[data-testid="stMain"]{
  background:radial-gradient(ellipse at 92% 0%,rgba(40,120,208,.055),transparent 30%),linear-gradient(180deg,#F8FBFF 0%,var(--gh-canvas) 100%)!important;
  color:var(--gh-ink)!important;
}
[data-testid="stHeader"]{background:rgba(248,251,255,.88)!important;border-bottom:1px solid rgba(227,235,244,.72)!important;backdrop-filter:blur(14px)}
.block-container{max-width:1560px!important;padding:1.25rem clamp(1rem,2.2vw,2.15rem) 3.2rem!important}
[data-testid="stSidebar"]{
  background:#FFFFFF!important;
  border-right:1px solid var(--gh-line)!important;
  box-shadow:8px 0 24px rgba(18,59,112,.035)!important;
}
[data-testid="stSidebar"] [data-testid="stSidebarContent"]{background:#FFFFFF!important}
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"],
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p,
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] strong,
[data-testid="stSidebar"] [data-testid="stWidgetLabel"],
[data-testid="stSidebar"] label,
[data-testid="stSidebar"] [data-testid="stCaptionContainer"],
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] p,
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] li{
  color:var(--gh-ink)!important;
}
[data-testid="stSidebar"] [data-testid="stCaptionContainer"],
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] p{color:var(--gh-muted)!important}
[data-testid="stSidebar"] hr{border-color:var(--gh-line)!important}
[data-testid="stSidebar"] .product-brand{
  background:linear-gradient(135deg,#FFFFFF 0%,#F4F8FD 100%)!important;
  border:1px solid var(--gh-line)!important;
  border-radius:16px!important;
  box-shadow:0 8px 22px rgba(18,59,112,.055)!important;
}
[data-testid="stSidebar"] .product-mark{
  background:linear-gradient(145deg,var(--gh-blue),var(--gh-navy))!important;
  color:#FFFFFF!important;
  box-shadow:0 7px 18px rgba(40,120,208,.22)!important;
}
[data-testid="stSidebar"] .product-copy strong{color:var(--gh-navy)!important;font-family:"Manrope","DM Sans",sans-serif!important}
[data-testid="stSidebar"] .product-copy span{color:var(--gh-muted)!important}
[data-testid="stSidebar"] .product-index{color:var(--gh-blue)!important;border-left-color:var(--gh-line)!important}
[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"]{gap:5px!important}
[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"]>label{
  width:100%!important;
  padding:9px 11px!important;
  margin:1px 0!important;
  border:1px solid transparent!important;
  border-radius:11px!important;
  background:transparent!important;
  transition:background .16s ease,border-color .16s ease,transform .16s ease!important;
}
[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"]>label:hover{
  background:#F4F8FD!important;border-color:#E5EEF8!important;transform:translateX(1px)
}
[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"]>label:has(input:checked){
  background:#EAF3FF!important;
  border-color:#D7E8FA!important;
  box-shadow:inset 3px 0 0 var(--gh-blue)!important;
}
[data-testid="stSidebar"] [data-testid="stRadio"] label p{color:#52677F!important;font-size:.84rem!important;font-weight:620!important}
[data-testid="stSidebar"] [data-testid="stRadio"] label:has(input:checked) p{color:var(--gh-navy)!important;font-weight:760!important}
[data-testid="stSidebar"] [data-baseweb="select"]>div{
  background:#FFFFFF!important;border:1px solid #DCE6F0!important;border-radius:10px!important;color:var(--gh-ink)!important
}
[data-testid="stSidebar"] .stButton>button,
[data-testid="stSidebar"] .stDownloadButton>button{
  background:#F1F6FC!important;color:var(--gh-navy)!important;border:1px solid #D7E5F4!important;border-radius:11px!important;font-weight:700!important
}
[data-testid="stSidebar"] .stButton>button:hover,
[data-testid="stSidebar"] .stDownloadButton>button:hover{
  background:#E6F1FD!important;border-color:#BFD7F1!important;box-shadow:0 6px 16px rgba(40,120,208,.10)!important
}
.hero{
  position:relative!important;isolation:isolate!important;overflow:hidden!important;
  border:1px solid rgba(255,255,255,.22)!important;border-radius:24px!important;
  padding:2.15rem 2.35rem!important;margin-bottom:1.15rem!important;
  background:radial-gradient(circle at 88% 18%,rgba(244,166,42,.22),transparent 24%),linear-gradient(118deg,#123B70 0%,#1D5794 66%,#2878D0 115%)!important;
  box-shadow:0 18px 42px rgba(18,59,112,.15)!important;
}
.hero .eyebrow{color:#F8D99F!important;font-weight:800!important;letter-spacing:.16em!important}
.hero h1{font-family:"Manrope","DM Sans",sans-serif!important;color:#FFFFFF!important;letter-spacing:-.045em!important;line-height:1.08!important}
.hero p{color:#E5EFFA!important;line-height:1.68!important}
.hero .chips span,.hero .hero-chip{border-color:rgba(255,255,255,.25)!important;background:rgba(255,255,255,.09)!important;backdrop-filter:blur(10px)}
.product-topbar{
  background:rgba(255,255,255,.94)!important;border:1px solid var(--gh-line)!important;border-radius:15px!important;
  box-shadow:0 7px 20px rgba(18,59,112,.045)!important;
}
.product-topbar__mark{background:linear-gradient(145deg,var(--gh-blue),var(--gh-navy))!important;color:#FFFFFF!important}
.product-topbar__identity strong{color:var(--gh-navy)!important}
.product-topbar__identity small{color:var(--gh-muted)!important}
.section-kicker,.kicker{color:var(--gh-blue)!important;letter-spacing:.14em!important}
.section-title{font-family:"Manrope","DM Sans",sans-serif!important;color:var(--gh-navy)!important}
.section-copy{color:var(--gh-muted)!important}
[data-testid="stMetric"]{
  background:#FFFFFF!important;border:1px solid var(--gh-line)!important;border-radius:17px!important;
  padding:15px 17px!important;box-shadow:0 5px 17px rgba(18,59,112,.045)!important;
  transition:transform .18s ease,box-shadow .18s ease,border-color .18s ease!important;
}
[data-testid="stMetric"]:hover{
  transform:translateY(-2px);border-color:#C9DDF2!important;box-shadow:0 12px 26px rgba(18,59,112,.085)!important
}
[data-testid="stMetricLabel"],[data-testid="stMetricLabel"] p{color:var(--gh-muted)!important;font-weight:650!important}
[data-testid="stMetricValue"]{color:var(--gh-navy)!important;font-family:"Manrope","DM Sans",sans-serif!important;font-weight:800!important}
[data-testid="stPlotlyChart"],[data-testid="stDataFrame"],[data-testid="stTable"]{
  background:#FFFFFF!important;border:1px solid var(--gh-line)!important;border-radius:16px!important;
  box-shadow:0 5px 18px rgba(18,59,112,.035)!important;
}
[data-testid="stTabs"] [data-baseweb="tab-list"]{
  gap:6px!important;padding:5px!important;background:#EAF1F8!important;border:0!important;border-radius:13px!important
}
[data-testid="stTabs"] button[role="tab"]{
  border:0!important;border-radius:9px!important;padding:.62rem .95rem!important;
  color:#60758C!important;font-weight:680!important;transition:background .16s ease,color .16s ease!important
}
[data-testid="stTabs"] button[role="tab"][aria-selected="true"]{
  background:#FFFFFF!important;color:var(--gh-navy)!important;box-shadow:0 2px 8px rgba(18,59,112,.09)!important
}
.stButton>button,.stDownloadButton>button{
  min-height:2.55rem!important;border-radius:11px!important;font-weight:700!important;
  border:1px solid #D5E4F3!important;background:#F1F6FC!important;color:var(--gh-navy)!important;
  transition:transform .16s ease,box-shadow .16s ease,background .16s ease!important
}
.stButton>button[kind="primary"],.stButton>button[data-testid="stBaseButton-primary"]{
  background:linear-gradient(110deg,#2878D0,#1F5FA8)!important;color:#FFFFFF!important;border:0!important;
  box-shadow:0 7px 18px rgba(40,120,208,.19)!important
}
.stButton>button:hover,.stDownloadButton>button:hover{
  transform:translateY(-1px)!important;box-shadow:0 8px 19px rgba(18,59,112,.12)!important;border-color:#BFD6EE!important
}
.stButton>button[kind="primary"]:hover,.stButton>button[data-testid="stBaseButton-primary"]:hover{
  background:linear-gradient(110deg,#1F6CBF,#174F91)!important;color:#FFFFFF!important
}
[data-testid="stTextInput"] input,[data-testid="stTextArea"] textarea,[data-testid="stNumberInput"] input,
[data-testid="stDateInput"] input,[data-baseweb="select"]>div{
  border-radius:10px!important;border-color:#D9E4EF!important;background:#FFFFFF!important
}
[data-testid="stTextInput"] input:focus,[data-testid="stTextArea"] textarea:focus,[data-testid="stNumberInput"] input:focus{
  border-color:var(--gh-blue)!important;box-shadow:0 0 0 3px rgba(40,120,208,.12)!important
}
div[data-testid="stExpander"],[data-testid="stForm"]{
  background:#FFFFFF!important;border:1px solid var(--gh-line)!important;border-radius:14px!important
}
.notice,.callout{
  border:1px solid #D7E7F7!important;background:#EEF6FF!important;color:#31516F!important;border-radius:13px!important
}
.footer{border-top:1px solid var(--gh-line)!important;color:var(--gh-muted)!important}
button:focus-visible,input:focus-visible,textarea:focus-visible{outline:3px solid rgba(40,120,208,.30)!important;outline-offset:2px}
@media(max-width:900px){
  .block-container{padding-left:1rem!important;padding-right:1rem!important}
  .hero{padding:1.55rem!important;border-radius:18px!important}
}
@media(max-width:600px){
  .block-container{padding-top:.8rem!important}
  .hero h1{font-size:1.95rem!important}
  .section-title{font-size:1.2rem!important}
  [data-testid="stMetric"]{padding:11px!important}
  [data-testid="stTabs"] [data-baseweb="tab-list"]{overflow-x:auto!important}
}
@media(prefers-reduced-motion:reduce){
  *,*::before,*::after{scroll-behavior:auto!important;transition:none!important;animation:none!important}
}


/* Accessibility contrast repair: keep every label readable on the light workspace. */
:root{
  --gh-ink:#1f2f43;
  --gh-muted:#53657a;
  --gh-subtle:#5d6f83;
}
.stApp,[data-testid="stAppViewContainer"],[data-testid="stMain"]{
  color:#26384d!important;
}
[data-testid="stCaptionContainer"],
[data-testid="stCaptionContainer"] *,
[data-testid="stSidebar"] [data-testid="stCaptionContainer"],
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] *{
  color:#53657a!important;
  opacity:1!important;
  filter:none!important;
}
[data-testid="stSidebar"]{
  background:#ffffff!important;
  color:#26384d!important;
}
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"],
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p,
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] li,
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] a,
[data-testid="stSidebar"] [data-testid="stWidgetLabel"],
[data-testid="stSidebar"] [data-testid="stWidgetLabel"] *,
[data-testid="stSidebar"] label,
[data-testid="stSidebar"] label p,
[data-testid="stSidebar"] [data-testid="stRadio"] label p,
[data-testid="stSidebar"] [data-testid="stSlider"] label,
[data-testid="stSidebar"] [data-testid="stNumberInput"] label,
[data-testid="stSidebar"] [data-testid="stSelectbox"] label,
[data-testid="stSidebar"] [data-testid="stTextInput"] label{
  color:#33465c!important;
  opacity:1!important;
}
[data-testid="stSidebar"] .product-copy strong{
  color:#123b70!important;
}
[data-testid="stSidebar"] .product-copy span{
  color:#53657a!important;
  opacity:1!important;
}
[data-testid="stSidebar"] .product-index{
  color:#2878d0!important;
}
[data-testid="stSidebar"] .product-mark{
  color:#ffffff!important;
}
[data-testid="stSidebar"] [data-baseweb="select"]>div{
  background:#ffffff!important;
  border-color:#d6e1ec!important;
  color:#26384d!important;
}
[data-testid="stSidebar"] [data-baseweb="select"] *{
  color:#26384d!important;
}
[data-testid="stSidebar"] input,
[data-testid="stSidebar"] textarea{
  color:#26384d!important;
  -webkit-text-fill-color:#26384d!important;
}
[data-testid="stSidebar"] input::placeholder,
[data-testid="stSidebar"] textarea::placeholder{
  color:#718096!important;
  -webkit-text-fill-color:#718096!important;
  opacity:1!important;
}
/* Primary actions always use white text on a saturated blue surface. */
.stButton>button[kind="primary"],
.stButton>button[data-testid*="primary"],
.stFormSubmitButton>button[kind="primary"],
.stFormSubmitButton>button[data-testid*="primary"],
[data-testid="stBaseButton-primary"],
button[data-testid*="BaseButton-primary"],
[data-testid="stSidebar"] .stButton>button[kind="primary"],
[data-testid="stSidebar"] .stButton>button[data-testid*="primary"]{
  background:linear-gradient(110deg,#2878d0,#174f91)!important;
  color:#ffffff!important;
  -webkit-text-fill-color:#ffffff!important;
  border:1px solid transparent!important;
  font-weight:750!important;
}
.stButton>button[kind="primary"] *,
.stButton>button[data-testid*="primary"] *,
.stFormSubmitButton>button[kind="primary"] *,
[data-testid="stBaseButton-primary"] *,
button[data-testid*="BaseButton-primary"] *{
  color:inherit!important;
  -webkit-text-fill-color:inherit!important;
}
.stButton>button[kind="primary"]:hover,
.stButton>button[data-testid*="primary"]:hover,
[data-testid="stBaseButton-primary"]:hover{
  background:linear-gradient(110deg,#1f6bbd,#123f78)!important;
  color:#ffffff!important;
}
/* Secondary buttons remain pale with dark, readable labels. */
.stButton>button:not([kind="primary"]):not([data-testid*="primary"]),
.stDownloadButton>button,
.stFormSubmitButton>button:not([kind="primary"]):not([data-testid*="primary"]){
  color:#23466b!important;
  -webkit-text-fill-color:#23466b!important;
}
.stButton>button:not([kind="primary"]):not([data-testid*="primary"]) *,
.stDownloadButton>button *,
.stFormSubmitButton>button:not([kind="primary"]):not([data-testid*="primary"]) *{
  color:inherit!important;
  -webkit-text-fill-color:inherit!important;
}
/* Form values, placeholders, dropdowns, radios and checkboxes. */
[data-testid="stTextInput"] input,
[data-testid="stTextArea"] textarea,
[data-testid="stNumberInput"] input,
[data-testid="stDateInput"] input,
[data-testid="stTimeInput"] input,
[data-baseweb="select"]>div{
  color:#26384d!important;
  -webkit-text-fill-color:#26384d!important;
  opacity:1!important;
}
[data-testid="stTextInput"] input::placeholder,
[data-testid="stTextArea"] textarea::placeholder,
[data-testid="stNumberInput"] input::placeholder{
  color:#718096!important;
  -webkit-text-fill-color:#718096!important;
  opacity:1!important;
}
[data-testid="stRadio"] label,
[data-testid="stRadio"] label p,
[data-testid="stCheckbox"] label,
[data-testid="stCheckbox"] label p,
[data-testid="stSelectbox"] label,
[data-testid="stMultiSelect"] label,
[data-testid="stSlider"] label,
[data-testid="stNumberInput"] label,
[data-testid="stTextInput"] label,
[data-testid="stTextArea"] label{
  color:#33465c!important;
  opacity:1!important;
}
/* Tables and dataframe cells use dark text on light surfaces. */
[data-testid="stDataFrame"],
[data-testid="stTable"]{
  color:#26384d!important;
  --gdg-text-dark:#26384d;
  --gdg-text-medium:#53657a;
  --gdg-bg-cell:#ffffff;
  --gdg-bg-header:#edf3f9;
  --gdg-accent-color:#2878d0;
}
/* Alerts, expanders and code blocks have explicit foreground colours. */
[data-testid="stAlert"] [data-testid="stMarkdownContainer"],
[data-testid="stAlert"] [data-testid="stMarkdownContainer"] *{
  color:#33465c!important;
  opacity:1!important;
}
[data-testid="stExpander"] summary,
[data-testid="stExpander"] summary *{
  color:#26384d!important;
}
[data-testid="stCode"] pre,
[data-testid="stCode"] code{
  color:#e7eff8!important;
}
[data-testid="stMarkdownContainer"] a{
  color:#1f65ad!important;
  text-decoration-color:rgba(31,101,173,.45);
}
[data-testid="stMarkdownContainer"] a:hover{
  color:#12477f!important;
}
[data-testid="stTabs"] button[role="tab"]{
  color:#53657a!important;
  opacity:1!important;
}
[data-testid="stTabs"] button[role="tab"][aria-selected="true"]{
  color:#123b70!important;
}


/* Final portfolio accessibility layer: explicit light-surface contrast for Streamlit widgets. */
:root { color-scheme: light; }
.stApp, [data-testid="stAppViewContainer"], [data-testid="stMain"] { color: #26384D !important; }
[data-testid="stMain"] [data-testid="stMarkdownContainer"] p,
[data-testid="stMain"] [data-testid="stMarkdownContainer"] li,
[data-testid="stMain"] [data-testid="stMarkdownContainer"] blockquote,
[data-testid="stMain"] [data-testid="stWidgetLabel"],
[data-testid="stMain"] [data-testid="stCaptionContainer"],
[data-testid="stMain"] [data-testid="stCaptionContainer"] *,
[data-testid="stMain"] label { color: #33465C !important; opacity: 1 !important; }
[data-testid="stMain"] .hero h1, [data-testid="stMain"] .hero h2,
[data-testid="stMain"] .hero h3, [data-testid="stMain"] .hero p,
[data-testid="stMain"] .hero span, [data-testid="stMain"] .hero strong,
[data-testid="stMain"] .hero small, [data-testid="stMain"] .hero li { color: #FFFFFF !important; }
[data-testid="stSidebar"], [data-testid="stSidebar"] [data-testid="stSidebarContent"] { background: #FFFFFF !important; color: #26384D !important; }
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"], [data-testid="stSidebar"] [data-testid="stMarkdownContainer"] *,
[data-testid="stSidebar"] [data-testid="stWidgetLabel"], [data-testid="stSidebar"] [data-testid="stWidgetLabel"] *,
[data-testid="stSidebar"] label, [data-testid="stSidebar"] label *,
[data-testid="stSidebar"] [data-testid="stCaptionContainer"], [data-testid="stSidebar"] [data-testid="stCaptionContainer"] * { color: #33465C !important; opacity: 1 !important; }
[data-baseweb="select"] > div { background: #FFFFFF !important; color: #26384D !important; border-color: #D6E1EC !important; }
[data-baseweb="select"] input, [data-baseweb="select"] [role="combobox"], [data-baseweb="select"] span, [data-baseweb="select"] div { color: #26384D !important; -webkit-text-fill-color: #26384D !important; opacity: 1 !important; }
[data-baseweb="select"] svg { fill: #53657A !important; color: #53657A !important; }
[data-baseweb="popover"], [data-baseweb="popover"] > div, [data-baseweb="menu"], [role="listbox"] { background: #FFFFFF !important; color: #26384D !important; }
[role="option"], [role="listbox"] [role="option"] { background: #FFFFFF !important; color: #26384D !important; -webkit-text-fill-color: #26384D !important; opacity: 1 !important; }
[role="option"]:hover, [role="option"][aria-selected="true"], [role="option"][data-highlighted="true"] { background: #EAF3FF !important; color: #123B70 !important; -webkit-text-fill-color: #123B70 !important; }
[role="option"] * { color: inherit !important; -webkit-text-fill-color: inherit !important; }
[data-testid="stTextInput"] input, [data-testid="stNumberInput"] input, [data-testid="stTextArea"] textarea,
[data-testid="stDateInput"] input, [data-testid="stTimeInput"] input { background: #FFFFFF !important; color: #26384D !important; -webkit-text-fill-color: #26384D !important; border-color: #D6E1EC !important; }
[data-testid="stTextInput"] input::placeholder, [data-testid="stNumberInput"] input::placeholder, [data-testid="stTextArea"] textarea::placeholder { color: #718096 !important; -webkit-text-fill-color: #718096 !important; opacity: 1 !important; }
[data-testid="stAlert"], [data-testid="stAlert"] > div { background: #EEF6FF !important; color: #24425E !important; border-color: #CFE0F2 !important; }
[data-testid="stAlert"] [data-testid="stMarkdownContainer"], [data-testid="stAlert"] [data-testid="stMarkdownContainer"] *,
[data-testid="stAlert"] p, [data-testid="stAlert"] span { color: #24425E !important; -webkit-text-fill-color: #24425E !important; opacity: 1 !important; }
.notice, .callout { background: #EEF6FF !important; color: #31516F !important; border: 1px solid #D7E7F7 !important; }
.notice *, .callout * { color: #31516F !important; opacity: 1 !important; }
[data-testid="stExpander"], [data-testid="stExpander"] details, [data-testid="stForm"] { background: #FFFFFF !important; color: #26384D !important; }
[data-testid="stExpander"] summary, [data-testid="stExpander"] summary *, [data-testid="stExpander"] [data-testid="stMarkdownContainer"], [data-testid="stExpander"] [data-testid="stMarkdownContainer"] * { color: #26384D !important; opacity: 1 !important; }
.stButton > button[kind="primary"], .stButton > button[data-testid*="primary"], .stFormSubmitButton > button[kind="primary"], [data-testid="stBaseButton-primary"] { background: #2878D0 !important; color: #FFFFFF !important; -webkit-text-fill-color: #FFFFFF !important; border-color: #2878D0 !important; }
.stButton > button:not([kind="primary"]), .stDownloadButton > button, .stFormSubmitButton > button:not([kind="primary"]) { background: #F1F6FC !important; color: #23466B !important; -webkit-text-fill-color: #23466B !important; border-color: #D5E4F3 !important; }
.stButton > button:disabled, .stDownloadButton > button:disabled { background: #F1F4F7 !important; color: #718096 !important; -webkit-text-fill-color: #718096 !important; }
[data-testid="stDataFrame"], [data-testid="stTable"] { --gdg-text-dark: #26384D; --gdg-text-medium: #53657A; --gdg-bg-cell: #FFFFFF; --gdg-bg-header: #EDF3F9; --gdg-accent-color: #2878D0; }


/* Portfolio-wide accessibility repair: explicit contrast for Streamlit and BaseWeb widgets. */
:root {
  color-scheme: light;
  --portfolio-ink: #26384D;
  --portfolio-muted: #53657A;
  --portfolio-surface: #FFFFFF;
  --portfolio-border: #D9E4EF;
}
html, body, [data-testid="stAppViewContainer"], [data-testid="stMain"], .stApp {
  color: var(--portfolio-ink) !important;
}
[data-testid="stMarkdownContainer"],
[data-testid="stMarkdownContainer"] p,
[data-testid="stMarkdownContainer"] li,
[data-testid="stWidgetLabel"],
[data-testid="stWidgetLabel"] *,
[data-testid="stCaptionContainer"],
[data-testid="stCaptionContainer"] p,
[data-testid="stMetricLabel"],
[data-testid="stMetricValue"],
label {
  color: var(--portfolio-ink) !important;
  opacity: 1 !important;
}
/* Branded hero panels intentionally retain white text on dark gradients. */
.hero, .hero * { color: #FFFFFF; }
.hero p { color: #E5EFFA !important; }
.hero .eyebrow { color: #F8D99F !important; }
/* Light sidebar: readable labels, captions, radio items and controls. */
[data-testid="stSidebar"],
[data-testid="stSidebar"] [data-testid="stSidebarContent"] {
  background: #FFFFFF !important;
  color: var(--portfolio-ink) !important;
}
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"],
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] *,
[data-testid="stSidebar"] [data-testid="stWidgetLabel"],
[data-testid="stSidebar"] [data-testid="stWidgetLabel"] *,
[data-testid="stSidebar"] label,
[data-testid="stSidebar"] label *,
[data-testid="stSidebar"] [data-testid="stCaptionContainer"],
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] * {
  color: var(--portfolio-ink) !important;
  opacity: 1 !important;
}
[data-testid="stSidebar"] [data-testid="stCaptionContainer"],
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] * {
  color: var(--portfolio-muted) !important;
}
[data-testid="stSidebar"] .product-copy strong { color: #123B70 !important; }
[data-testid="stSidebar"] .product-copy span { color: #53657A !important; }
[data-testid="stSidebar"] .product-index { color: #2878D0 !important; }
[data-testid="stSidebar"] [data-testid="stRadio"] label p { color: #33465C !important; }
[data-testid="stSidebar"] [data-testid="stRadio"] label:has(input:checked) p { color: #123B70 !important; }
/* Select boxes: selected value, placeholder, clear icon and dropdown options. */
[data-testid="stSelectbox"] [data-baseweb="select"] > div,
[data-testid="stMultiSelect"] [data-baseweb="select"] > div,
[data-baseweb="select"] > div {
  background: #FFFFFF !important;
  color: var(--portfolio-ink) !important;
  border-color: var(--portfolio-border) !important;
}
[data-testid="stSelectbox"] [data-baseweb="select"] *,
[data-testid="stMultiSelect"] [data-baseweb="select"] *,
[data-baseweb="select"] input,
[data-baseweb="select"] [role="combobox"] {
  color: var(--portfolio-ink) !important;
  -webkit-text-fill-color: var(--portfolio-ink) !important;
}
[data-baseweb="popover"],
[data-baseweb="popover"] > div,
[data-baseweb="menu"],
ul[role="listbox"] {
  background: #FFFFFF !important;
  color: var(--portfolio-ink) !important;
}
[data-baseweb="popover"] *,
[data-baseweb="menu"] *,
[role="listbox"] *,
[role="option"] {
  color: var(--portfolio-ink) !important;
  -webkit-text-fill-color: var(--portfolio-ink) !important;
}
[role="option"]:hover,
[role="option"][aria-selected="true"] {
  background: #EAF3FF !important;
  color: #123B70 !important;
}
/* Text inputs, numeric inputs, text areas and placeholders. */
[data-testid="stTextInput"] input,
[data-testid="stNumberInput"] input,
[data-testid="stTextArea"] textarea,
[data-testid="stDateInput"] input {
  background: #FFFFFF !important;
  color: var(--portfolio-ink) !important;
  -webkit-text-fill-color: var(--portfolio-ink) !important;
  border-color: var(--portfolio-border) !important;
}
[data-testid="stTextInput"] input::placeholder,
[data-testid="stNumberInput"] input::placeholder,
[data-testid="stTextArea"] textarea::placeholder {
  color: #718096 !important;
  -webkit-text-fill-color: #718096 !important;
  opacity: 1 !important;
}
/* Native Streamlit alerts: light backgrounds with readable text. */
[data-testid="stAlert"] {
  background: #EEF6FF !important;
  border: 1px solid #CFE0F2 !important;
  color: #294967 !important;
}
[data-testid="stAlert"] [data-testid="stMarkdownContainer"],
[data-testid="stAlert"] [data-testid="stMarkdownContainer"] *,
[data-testid="stAlert"] p,
[data-testid="stAlert"] span {
  color: #294967 !important;
  -webkit-text-fill-color: #294967 !important;
  opacity: 1 !important;
}
/* Explicit light notice/callout surfaces. */
.notice, .callout {
  background: #EEF6FF !important;
  color: #294967 !important;
  border: 1px solid #CFE0F2 !important;
}
.notice *, .callout * { color: #294967 !important; }
/* Buttons pair a defined surface with a readable foreground. */
.stButton > button,
.stDownloadButton > button,
.stFormSubmitButton > button {
  background: #F1F6FC !important;
  color: #123B70 !important;
  -webkit-text-fill-color: #123B70 !important;
  border: 1px solid #D5E4F3 !important;
}
.stButton > button[kind="primary"],
.stButton > button[data-testid*="primary"],
.stFormSubmitButton > button[kind="primary"],
[data-testid="stBaseButton-primary"] {
  background: #2878D0 !important;
  color: #FFFFFF !important;
  -webkit-text-fill-color: #FFFFFF !important;
  border-color: #2878D0 !important;
}
.stButton > button:disabled,
.stDownloadButton > button:disabled {
  background: #F1F4F7 !important;
  color: #7A8796 !important;
  -webkit-text-fill-color: #7A8796 !important;
}
/* Expanders and tabs remain legible in every state. */
[data-testid="stExpander"] summary,
[data-testid="stExpander"] summary *,
[data-testid="stTabs"] button[role="tab"] {
  color: #33465C !important;
  opacity: 1 !important;
}
[data-testid="stTabs"] button[role="tab"][aria-selected="true"] {
  color: #123B70 !important;
}
/* Data grids use the light palette. */
[data-testid="stDataFrame"], [data-testid="stTable"] {
  --gdg-text-dark: #26384D;
  --gdg-text-medium: #53657A;
  --gdg-bg-cell: #FFFFFF;
  --gdg-bg-header: #EDF3F9;
  --gdg-accent-color: #2878D0;
}
/* Code remains intentionally dark, with light text. */
[data-testid="stCode"] pre, [data-testid="stCode"] code {
  background: #14243A !important;
  color: #E7EFF8 !important;
}

</style>
""",unsafe_allow_html=True)

def section(kicker,title,copy):
    st.markdown(f'<div class="section-kicker">{kicker}</div><div class="section-title">{title}</div><div class="section-copy">{copy}</div>',unsafe_allow_html=True)

def style_chart(fig,height=360):
    fig.update_layout(template="portfolio_modern",height=height,margin=dict(l=12,r=12,t=54,b=12),
        paper_bgcolor="rgba(255,255,255,0)",plot_bgcolor="rgba(255,255,255,0)",
        font=dict(family="Arial, sans-serif",color="#53647a",size=12),
        title=dict(font=dict(size=14,color="#1d2c43"),x=.02,xanchor="left"))
    fig.update_xaxes(showgrid=False,linecolor="#e6ebf2")
    fig.update_yaxes(gridcolor="#edf1f6",zeroline=False)
    return fig

required=[DATA/"gold"/"category"/"category.parquet",DATA/"gold"/"hourly"/"hourly.parquet",REPORTS/"run_summary.json"]
if not all(p.exists() for p in required):
    with st.spinner("Generating synthetic events and building the Bronze-Silver-Gold lakehouse..."):
        run_pipeline(50000,42)
summary=json.loads((REPORTS/"run_summary.json").read_text())
category=query_category_performance(DATA/"gold")
hourly=query_hourly_activity(DATA/"gold")

st.markdown(
    """<div class="product-topbar">
      <div class="product-topbar__left">
        <span class="product-topbar__mark">⌁</span>
        <span class="product-topbar__identity">
          <strong>DATA PLATFORM</strong>
          <small>STREAMING & LAKEHOUSE</small>
        </span>
      </div>
      <div class="product-topbar__right">
        <span class="product-topbar__tag"><span class="product-topbar__dot"></span> INTERACTIVE WORKSPACE</span>
        <span class="product-topbar__index">PORTFOLIO / 05 OF 10</span>
      </div>
    </div>""",
    unsafe_allow_html=True,
)

st.markdown("""<section class="hero"><div class="eyebrow">DATA ENGINEERING · STREAMING · LAKEHOUSE ANALYTICS</div><h1>Distributed Data<br>Intelligence Platform</h1><p>A reproducible event-processing environment combining validated ingestion, medallion storage, analytical SQL and pipeline-quality observability.</p></section>""",unsafe_allow_html=True)
section("Platform snapshot","Pipeline execution overview","Synthetic retail event workload · Parquet medallion storage · DuckDB analytical queries")
m=st.columns(4)
m[0].metric("Raw events",f"{summary['raw_events']:,}")
m[1].metric("Valid events",f"{summary['valid_events']:,}")
m[2].metric("Rejected events",f"{summary['rejected_events']:,}")
m[3].metric("Pipeline duration",f"{summary['pipeline_duration_seconds']:.2f}s")
st.info("Synthetic data only. The public dashboard runs the lightweight local batch pipeline. Kafka, Spark, MinIO and Airflow are optional infrastructure integrations and are not running as managed services here.")

with st.sidebar:
    st.markdown(
        """<div class="product-brand"><div class="product-mark">⌁</div><div class="product-copy"><strong>DATA PLATFORM</strong><span>STREAMING & LAKEHOUSE</span></div><div class="product-index">05</div></div>""",
        unsafe_allow_html=True,
    )
    st.caption("Distributed data intelligence workspace")
    st.divider()
    st.markdown("### WORKSPACE NAVIGATION")
    page=st.radio("Navigate",["Executive overview","Gold analytics","Data quality","Pipeline architecture","Run history & lineage"],label_visibility="collapsed")
    st.divider()
    st.caption("CURRENT PIPELINE")
    st.markdown("**Bronze → Silver → Gold**")
    st.caption(f"{summary['valid_events']:,} accepted events · Seed {summary['seed']}")
    st.progress(float(summary["valid_events"]/max(summary["raw_events"],1)),text=f"Acceptance rate · {summary['valid_events']/max(summary['raw_events'],1):.1%}")
    st.divider()
    st.markdown("[GitHub repository ↗](https://github.com/trevorsixey-svg/distributed-data-engineering-platform)")

if page=="Executive overview":
    section("01 / Observe","Event activity and medallion layers","Inspect event volume patterns and follow records through the three analytical storage layers.")
    a,b=st.columns(2)
    a.plotly_chart(style_chart(px.bar(category,x="category",y="events",color="category",title="Events by product category",color_discrete_sequence=["#315b91","#16877f","#d69e36","#7b6ca8","#4b88a2","#8b9bb0"])),use_container_width=True)
    b.plotly_chart(style_chart(px.line(hourly,x="event_hour",y="events",markers=True,title="Hourly event volume",color_discrete_sequence=["#16877f"])),use_container_width=True)
    st.markdown("### Medallion architecture")
    layers=st.columns(3)
    cards=[
      ("BRONZE","Raw event preservation","Immutable source snapshot stored as Parquet.","#315b91"),
      ("SILVER","Validated and conformed","Typed, deduplicated records with rejected rows retained.","#16877f"),
      ("GOLD","Curated analytics","Business-ready aggregates queried through DuckDB.","#d69e36")]
    for col,(label,title,copy,color) in zip(layers,cards):
        with col:
            st.markdown(f'<div class="layer-card"><div class="layer-label" style="color:{color}"><span class="layer-dot" style="background:{color}"></span>{label} LAYER</div><h3>{title}</h3><p>{copy}</p></div>',unsafe_allow_html=True)
    st.dataframe(pd.DataFrame([
      {"Layer":"Bronze","Purpose":"Immutable raw events","Path":summary["bronze_path"]},
      {"Layer":"Silver","Purpose":"Validated, typed and deduplicated records","Path":summary["silver_path"]},
      {"Layer":"Gold","Purpose":"Curated analytical aggregates","Path":"data/gold/"}]),use_container_width=True,hide_index=True)
elif page=="Gold analytics":
    section("02 / Analyse","Gold-layer business intelligence","Explore category-level aggregates produced from curated Parquet data using DuckDB.")
    st.dataframe(category.round(2),use_container_width=True,hide_index=True)
    a,b=st.columns(2)
    a.plotly_chart(style_chart(px.bar(category,x="category",y="gross_value",color="category",title="Gross event value by category",color_discrete_sequence=["#315b91","#16877f","#d69e36","#7b6ca8","#4b88a2","#8b9bb0"])),use_container_width=True)
    b.plotly_chart(style_chart(px.bar(category,x="category",y="customers",color_discrete_sequence=["#16877f"],title="Distinct synthetic customers by category")),use_container_width=True)
    st.download_button("Download category aggregates",category.to_csv(index=False),"category_aggregates.csv","text/csv")
elif page=="Data quality":
    section("03 / Assure","Data quality and pipeline controls","Review rejected records, event completeness and deduplication checks.")
    q=st.columns(3)
    q[0].metric("Rejection rate",f"{summary['rejection_rate']:.2%}")
    q[1].metric("Duplicate IDs after Silver",f"{summary['duplicate_event_ids']:,}")
    q[2].metric("Null cells in valid data",f"{summary['null_cells_valid']:,}")
    quality=pd.DataFrame([
      {"Quality indicator":"Raw events","Value":summary["raw_events"]},
      {"Quality indicator":"Accepted Silver events","Value":summary["valid_events"]},
      {"Quality indicator":"Rejected events","Value":summary["rejected_events"]},
      {"Quality indicator":"Unique event identifiers","Value":summary["unique_event_ids"]},
      {"Quality indicator":"Duplicate IDs after Silver","Value":summary["duplicate_event_ids"]}])
    st.dataframe(quality,use_container_width=True,hide_index=True)
    with st.expander("Inspect complete pipeline quality report"):
        st.json(summary)
elif page=="Pipeline architecture":
    section("04 / Engineer","Architecture and run metadata","Review the execution metadata and optional infrastructure integration points.")
    st.markdown("**Data flow:** Bronze → Silver → Gold → DuckDB / Parquet → Streamlit")
    st.markdown("**Optional infrastructure:** Kafka KRaft for streaming ingestion, MinIO for S3-compatible object storage, Spark for distributed aggregation and Airflow for scheduled orchestration.")
    st.json({"seed":summary["seed"],"pipeline_duration_seconds":summary["pipeline_duration_seconds"],"gold_tables":summary["gold_tables"],"run_id":summary.get("run_id","Legacy run")})
    st.download_button("Download run summary",json.dumps(summary,indent=2),"run_summary.json","application/json")
else:
    section(
        "05 / Lineage",
        "Pipeline run history and artifact lineage",
        "Inspect prior synthetic pipeline executions, compare data-quality outcomes and verify the stored Bronze, Silver and Gold artifact fingerprints.",
    )
    history_path=REPORTS/"run_history.json"
    if history_path.exists():
        try:
            history_records=json.loads(history_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError,OSError):
            history_records=[]
    else:
        history_records=[]
    current_run_id=summary.get("run_id")
    if current_run_id and not any(item.get("run_id")==current_run_id for item in history_records):
        history_records.insert(0,{
            "run_id":current_run_id,
            "run_started_at":summary.get("run_started_at"),
            "seed":summary.get("seed"),
            "raw_events":summary.get("raw_events"),
            "valid_events":summary.get("valid_events"),
            "rejected_events":summary.get("rejected_events"),
            "rejection_rate":summary.get("rejection_rate"),
            "pipeline_duration_seconds":summary.get("pipeline_duration_seconds"),
            "artifact_root":summary.get("artifact_root",""),
            "artifact_count":len(summary.get("artifact_manifest",[])),
        })
    history_frame=pd.DataFrame(history_records)
    if history_frame.empty:
        st.info("No versioned run history is available yet. Execute a new pipeline run to create an immutable run snapshot.")
    else:
        history_frame["acceptance_rate"]=1-history_frame["rejection_rate"].fillna(0)
        history_frame["run_label"]=history_frame["run_started_at"].fillna("Legacy run").astype(str)
        metrics=st.columns(4)
        metrics[0].metric("Recorded runs",f"{len(history_frame):,}")
        metrics[1].metric("Latest accepted events",f"{int(history_frame.iloc[0]['valid_events']):,}")
        metrics[2].metric("Latest rejection rate",f"{float(history_frame.iloc[0]['rejection_rate']):.2%}")
        metrics[3].metric("Latest artifacts",f"{int(history_frame.iloc[0].get('artifact_count',0)):,}")
        trend_left,trend_right=st.columns(2)
        ordered=history_frame.sort_values("run_started_at")
        with trend_left:
            st.plotly_chart(
                style_chart(px.line(ordered,x="run_started_at",y="acceptance_rate",markers=True,title="Data acceptance rate by run",color_discrete_sequence=["#16877f"]),330),
                use_container_width=True,
            )
        with trend_right:
            st.plotly_chart(
                style_chart(px.line(ordered,x="run_started_at",y="pipeline_duration_seconds",markers=True,title="Pipeline duration by run",color_discrete_sequence=["#315b91"]),330),
                use_container_width=True,
            )
        st.markdown("### Execution register")
        display_columns=["run_id","run_started_at","seed","raw_events","valid_events","rejected_events","rejection_rate","pipeline_duration_seconds","artifact_count"]
        st.dataframe(history_frame[display_columns].round(4),use_container_width=True,hide_index=True)
        selected_run=st.selectbox("Select a run to inspect its lineage",history_frame["run_id"].astype(str).tolist())
        selected_path=REPORTS/"runs"/f"{selected_run}.json"
        if selected_path.exists():
            selected_summary=json.loads(selected_path.read_text(encoding="utf-8"))
        elif current_run_id==selected_run:
            selected_summary=summary
        else:
            selected_summary={}
        if selected_summary:
            st.markdown("### Selected run quality and lineage")
            a,b,c,d=st.columns(4)
            a.metric("Raw events",f"{int(selected_summary.get('raw_events',0)):,}")
            b.metric("Silver events",f"{int(selected_summary.get('valid_events',0)):,}")
            c.metric("Rejected events",f"{int(selected_summary.get('rejected_events',0)):,}")
            d.metric("Pipeline duration",f"{float(selected_summary.get('pipeline_duration_seconds',0)):.2f}s")
            manifest=pd.DataFrame(selected_summary.get("artifact_manifest",[]))
            if not manifest.empty:
                st.dataframe(manifest,use_container_width=True,hide_index=True)
                st.download_button(
                    "Download selected artifact manifest (CSV)",
                    manifest.to_csv(index=False).encode("utf-8"),
                    f"{selected_run}_artifact_manifest.csv",
                    "text/csv",
                )
            else:
                st.info("This is a legacy run without an immutable artifact manifest. New runs will retain versioned files and SHA-256 fingerprints.")
            st.download_button(
                "Download selected run report (JSON)",
                json.dumps(selected_summary,indent=2),
                f"{selected_run}_run_report.json",
                "application/json",
            )
        st.download_button(
            "Download run history (CSV)",
            history_frame.to_csv(index=False).encode("utf-8"),
            "pipeline_run_history.csv",
            "text/csv",
        )

    st.markdown("### Execute a new reproducible pipeline run")
    run_controls=st.columns(3)
    with run_controls[0]:
        new_event_count=st.number_input("Synthetic events",min_value=100,max_value=200000,value=50000,step=5000)
    with run_controls[1]:
        new_seed=st.number_input("Random seed",min_value=0,max_value=2147483647,value=42,step=1)
    with run_controls[2]:
        run_clicked=st.button("Run and preserve new snapshot",type="primary",use_container_width=True)
    if run_clicked:
        with st.spinner("Validating events and writing Bronze, Silver and Gold snapshots..."):
            try:
                run_pipeline(int(new_event_count),int(new_seed))
                st.success("Pipeline run completed. The immutable run snapshot and history record have been saved.")
                st.rerun()
            except Exception as exc:
                st.error(f"Pipeline run failed: {exc}")
st.markdown("<div class='footer'><strong>Distributed Data Intelligence Platform</strong> · Portfolio demonstration v1.1.0<br>Synthetic events · Parquet medallion architecture · Optional distributed integrations</div>",unsafe_allow_html=True)
