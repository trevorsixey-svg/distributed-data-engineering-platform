import json

from data_platform import pipeline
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


def test_pipeline_preserves_run_scoped_artifact_lineage(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "ROOT", tmp_path)
    monkeypatch.setattr(pipeline, "DATA_ROOT", tmp_path / "data")
    monkeypatch.setattr(pipeline, "REPORT_ROOT", tmp_path / "reports")

    first = pipeline.run_pipeline(n_events=500, seed=17)
    second = pipeline.run_pipeline(n_events=600, seed=18)

    assert first["run_id"] != second["run_id"]
    assert first["artifact_manifest"]
    assert all(len(item["sha256"]) == 64 for item in first["artifact_manifest"])
    assert (tmp_path / first["artifact_root"] / "bronze" / "events" / "events.parquet").exists()
    assert (tmp_path / "reports" / "runs" / f"{first['run_id']}.json").exists()

    history = json.loads((tmp_path / "reports" / "run_history.json").read_text())
    assert [item["run_id"] for item in history] == [second["run_id"], first["run_id"]]
    assert history[0]["artifact_count"] > 0
