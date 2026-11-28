"""DuckDB analytical queries over the Parquet lake."""
from __future__ import annotations
from pathlib import Path
import duckdb
import pandas as pd

def query_category_performance(gold_root: str | Path) -> pd.DataFrame:
    path=(Path(gold_root)/"category"/"category.parquet").as_posix().replace("'","''")
    return duckdb.sql(f"SELECT category, events, customers, gross_value, refund_value, average_event_value FROM read_parquet('{path}') ORDER BY gross_value DESC").df()

def query_hourly_activity(gold_root: str | Path) -> pd.DataFrame:
    path=(Path(gold_root)/"hourly"/"hourly.parquet").as_posix().replace("'","''")
    return duckdb.sql(f"SELECT * FROM read_parquet('{path}') ORDER BY event_hour").df()
