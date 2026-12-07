import pandas as pd
import pytest
from data_platform.contracts import validate_events
from data_platform.generator import generate_events

def test_generator_is_deterministic():
    assert generate_events(200,7).equals(generate_events(200,7))

def test_valid_events_pass_contract():
    valid,rejected=validate_events(generate_events(200))
    assert len(valid)==200
    assert rejected.empty

def test_invalid_timestamp_is_rejected():
    frame=generate_events(200)
    frame["event_time"] = frame["event_time"].astype("object")
    frame.loc[0,"event_time"]="not-a-date"
    valid,rejected=validate_events(frame)
    assert len(rejected)==1
    assert "invalid_event_time" in rejected.iloc[0]["rejection_reasons"]

def test_missing_schema_column_raises():
    with pytest.raises(ValueError,match="Missing required"):
        validate_events(pd.DataFrame({"event_id":["x"]}))


def test_negative_amount_is_valid_only_for_refund():
    frame = generate_events(200)
    frame.loc[0, "event_type"] = "refund"
    frame.loc[0, "amount"] = -12.5
    valid, rejected = validate_events(frame)
    assert len(rejected) == 0
    assert valid.loc[valid.event_id == frame.loc[0, "event_id"], "amount"].iloc[0] == -12.5


def test_negative_purchase_amount_is_rejected():
    frame = generate_events(200)
    frame.loc[0, "event_type"] = "purchase"
    frame.loc[0, "amount"] = -12.5
    valid, rejected = validate_events(frame)
    assert len(rejected) == 1
    assert "invalid_amount" in rejected.iloc[0]["rejection_reasons"]
