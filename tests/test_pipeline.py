from data_platform.generator import generate_events
from data_platform.quality import assert_quality_gates,quality_report
from data_platform.transforms import build_gold,transform_silver

def test_silver_deduplicates_event_ids():
    frame=generate_events(200)
    frame.loc[1,"event_id"]=frame.loc[0,"event_id"]
    silver,rejected=transform_silver(frame)
    assert silver.event_id.is_unique
    assert len(silver)==199

def test_gold_aggregates_reconcile_to_silver():
    silver,_=transform_silver(generate_events(300))
    gold=build_gold(silver)
    assert gold["category"]["events"].sum()==len(silver)
    assert gold["channel"]["events"].sum()==len(silver)

def test_quality_gate_accepts_clean_data():
    silver,rejected=transform_silver(generate_events(200))
    report=quality_report(silver,rejected,200)
    assert_quality_gates(report)
