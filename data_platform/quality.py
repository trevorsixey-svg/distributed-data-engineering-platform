"""Data-quality metrics and pipeline-level checks."""
from __future__ import annotations
import pandas as pd

def quality_report(valid: pd.DataFrame, rejected: pd.DataFrame, raw_count: int) -> dict:
    """Summarise completeness, validity, uniqueness and rejection counts."""
    duplicate_ids = int(valid["event_id"].duplicated().sum()) if not valid.empty else 0
    return {
        "raw_events": int(raw_count),
        "valid_events": int(len(valid)),
        "rejected_events": int(len(rejected)),
        "rejection_rate": float(len(rejected)/raw_count) if raw_count else 0.0,
        "duplicate_event_ids": duplicate_ids,
        "unique_event_ids": int(valid["event_id"].nunique()) if not valid.empty else 0,
        "null_cells_valid": int(valid.isna().sum().sum()),
        "event_time_min": str(valid["event_time"].min()) if not valid.empty else None,
        "event_time_max": str(valid["event_time"].max()) if not valid.empty else None,
    }

def assert_quality_gates(report: dict, maximum_rejection_rate: float = 0.05) -> None:
    if report["rejection_rate"] > maximum_rejection_rate:
        raise ValueError(f"Rejected event rate {report['rejection_rate']:.2%} exceeds {maximum_rejection_rate:.2%}")
    if report["duplicate_event_ids"] > 0:
        raise ValueError("Duplicate event identifiers remain after deduplication")
