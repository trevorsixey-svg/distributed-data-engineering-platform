"""Run a deterministic local Bronze-Silver-Gold data pipeline."""
from __future__ import annotations
import argparse
import hashlib
import json
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from data_platform.generator import generate_events
from data_platform.quality import assert_quality_gates, quality_report
from data_platform.transforms import build_gold, transform_silver, write_bronze, write_gold, write_silver

ROOT=Path(__file__).resolve().parents[1]
DATA_ROOT=ROOT/"data"
REPORT_ROOT=ROOT/"reports"

def run_pipeline(n_events: int = 50000, seed: int = 42) -> dict:
    started=time.perf_counter()
    run_started_at=datetime.now(timezone.utc)
    run_id=run_started_at.strftime("%Y%m%dT%H%M%S%fZ")+"-"+uuid4().hex[:8]
    raw=generate_events(n_events,seed)
    bronze=write_bronze(raw,DATA_ROOT)
    silver,rejected=transform_silver(raw)
    silver_path=write_silver(silver,rejected,DATA_ROOT)
    gold=build_gold(silver)
    write_gold(gold,DATA_ROOT)
    # Duplicate IDs are checked after Silver deduplication, not in the raw source.
    report=quality_report(silver,rejected,len(raw))
    assert_quality_gates(report)
    REPORT_ROOT.mkdir(parents=True,exist_ok=True)

    # Preserve an immutable run-scoped copy while keeping the familiar latest
    # Bronze/Silver/Gold paths available to the dashboard and SQL examples.
    snapshot_root=DATA_ROOT/"runs"/run_id
    snapshot_root.mkdir(parents=True,exist_ok=True)
    for layer in ("bronze","silver","gold"):
        shutil.copytree(DATA_ROOT/layer,snapshot_root/layer)

    artifact_manifest=[]
    for path in sorted(snapshot_root.rglob("*")):
        if path.is_file():
            artifact_manifest.append({
                "path":str(path.relative_to(ROOT)),
                "size_bytes":int(path.stat().st_size),
                "sha256":hashlib.sha256(path.read_bytes()).hexdigest(),
            })

    report.update({
        "run_id":run_id,
        "run_started_at":run_started_at.isoformat(),
        "seed":seed,
        "pipeline_duration_seconds":round(time.perf_counter()-started,4),
        "bronze_path":str(bronze.relative_to(ROOT)),
        "silver_path":str(silver_path.relative_to(ROOT)),
        "gold_tables":{name:len(frame) for name,frame in gold.items()},
        "artifact_root":str(snapshot_root.relative_to(ROOT)),
        "artifact_manifest":artifact_manifest,
    })

    run_reports=REPORT_ROOT/"runs"
    run_reports.mkdir(parents=True,exist_ok=True)
    (run_reports/f"{run_id}.json").write_text(json.dumps(report,indent=2),encoding="utf-8")
    (REPORT_ROOT/"run_summary.json").write_text(json.dumps(report,indent=2),encoding="utf-8")
    (REPORT_ROOT/"quality_report.json").write_text(json.dumps(report,indent=2),encoding="utf-8")

    history_path=REPORT_ROOT/"run_history.json"
    if history_path.exists():
        try:
            history=json.loads(history_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError,OSError):
            history=[]
    else:
        history=[]
    history.insert(0,{
        "run_id":run_id,
        "run_started_at":run_started_at.isoformat(),
        "seed":seed,
        "raw_events":report["raw_events"],
        "valid_events":report["valid_events"],
        "rejected_events":report["rejected_events"],
        "rejection_rate":report["rejection_rate"],
        "pipeline_duration_seconds":report["pipeline_duration_seconds"],
        "artifact_root":report["artifact_root"],
        "artifact_count":len(artifact_manifest),
    })
    history_path.write_text(json.dumps(history[:100],indent=2),encoding="utf-8")
    return report

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events",type=int,default=50000)
    parser.add_argument("--seed",type=int,default=42)
    args=parser.parse_args()
    print(json.dumps(run_pipeline(args.events,args.seed),indent=2))

if __name__=="__main__":
    main()
