"""Medallion transformations: raw Bronze, conformed Silver, curated Gold."""
from __future__ import annotations
from pathlib import Path
import pandas as pd
from data_platform.contracts import validate_events

def write_bronze(raw: pd.DataFrame, root: str | Path) -> Path:
    path = Path(root) / "bronze" / "events"
    path.mkdir(parents=True, exist_ok=True)
    raw.to_parquet(path / "events.parquet", index=False)
    return path

def transform_silver(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    valid, rejected = validate_events(raw)
    valid = valid.sort_values("event_time").drop_duplicates("event_id", keep="last")
    valid["event_date"] = valid["event_time"].dt.strftime("%Y-%m-%d")
    valid["event_hour"] = valid["event_time"].dt.floor("h")
    valid["gross_value"] = valid["amount"].clip(lower=0)
    valid["refund_value"] = (-valid["amount"]).clip(lower=0)
    return valid.reset_index(drop=True), rejected

def write_silver(valid: pd.DataFrame, rejected: pd.DataFrame, root: str | Path) -> Path:
    base = Path(root) / "silver"
    events = base / "events"
    events.mkdir(parents=True, exist_ok=True)
    valid.to_parquet(events / "events.parquet", index=False)
    rejected_path = base / "rejected"
    rejected_path.mkdir(parents=True, exist_ok=True)
    rejected.to_parquet(rejected_path / "events.parquet", index=False)
    return events

def build_gold(valid: pd.DataFrame) -> dict[str, pd.DataFrame]:
    if valid.empty:
        raise ValueError("Cannot build Gold aggregates from an empty Silver dataset")
    hourly = valid.groupby("event_hour", as_index=False).agg(
        events=("event_id","count"), customers=("customer_token","nunique"),
        gross_value=("gross_value","sum"), refund_value=("refund_value","sum"))
    category = valid.groupby("category", as_index=False).agg(
        events=("event_id","count"), customers=("customer_token","nunique"),
        gross_value=("gross_value","sum"), refund_value=("refund_value","sum"),
        average_event_value=("amount","mean"))
    channel = valid.groupby("channel", as_index=False).agg(
        events=("event_id","count"), gross_value=("gross_value","sum"))
    return {"hourly":hourly,"category":category,"channel":channel}

def write_gold(tables: dict[str,pd.DataFrame], root: str | Path) -> None:
    base=Path(root)/"gold"
    for name,frame in tables.items():
        path=base/name
        path.mkdir(parents=True,exist_ok=True)
        frame.to_parquet(path/f"{name}.parquet",index=False)
