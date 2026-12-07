"""Event schema, typing and validation contracts."""
from __future__ import annotations
import pandas as pd

REQUIRED_COLUMNS = ["event_id", "event_time", "customer_token", "event_type", "category", "channel", "amount", "quantity", "region"]
CATEGORICAL_COLUMNS = ["customer_token", "event_type", "category", "channel", "region"]

def validate_events(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (valid, rejected) records; preserve rejected rows for audit."""
    if not isinstance(frame, pd.DataFrame):
        raise TypeError("frame must be a pandas DataFrame")
    missing = sorted(set(REQUIRED_COLUMNS) - set(frame.columns))
    if missing:
        raise ValueError(f"Missing required event columns: {', '.join(missing)}")
    data = frame[REQUIRED_COLUMNS].copy()
    data["event_time"] = pd.to_datetime(data["event_time"], format="mixed", utc=True, errors="coerce")
    data["amount"] = pd.to_numeric(data["amount"], errors="coerce")
    data["quantity"] = pd.to_numeric(data["quantity"], errors="coerce")
    reasons = pd.Series("", index=data.index, dtype="string")
    checks = {
        "invalid_event_time": data["event_time"].isna(),
        "invalid_amount": data["amount"].isna() | ((data["amount"] < 0) & data["event_type"].ne("refund")),
        "invalid_quantity": data["quantity"].isna() | (data["quantity"] < 1),
        "missing_event_id": data["event_id"].isna() | (data["event_id"].astype("string").str.len() == 0),
    }
    for reason, mask in checks.items():
        reasons.loc[mask] = reasons.loc[mask].map(lambda x: x + ";" if x else "") + reason
    for column in CATEGORICAL_COLUMNS:
        mask = data[column].isna() | (data[column].astype("string").str.len() == 0)
        reasons.loc[mask] = reasons.loc[mask].map(lambda x: x + ";" if x else "") + f"missing_{column}"
    invalid = reasons.ne("")
    rejected = data.loc[invalid].copy()
    rejected["rejection_reasons"] = reasons.loc[invalid]
    valid = data.loc[~invalid].copy()
    valid["amount"] = valid["amount"].astype(float)
    valid["quantity"] = valid["quantity"].astype(int)
    return valid.reset_index(drop=True), rejected.reset_index(drop=True)
