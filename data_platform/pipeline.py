"""Run a deterministic local Bronze-Silver-Gold data pipeline."""
from __future__ import annotations
import argparse
import json
import time
from pathlib import Path
from data_platform.generator import generate_events
from data_platform.quality import assert_quality_gates, quality_report
from data_platform.transforms import build_gold, transform_silver, write_bronze, write_gold, write_silver

ROOT=Path(__file__).resolve().parents[1]
DATA_ROOT=ROOT/"data"
REPORT_ROOT=ROOT/"reports"

def run_pipeline(n_events: int = 50000, seed: int = 42) -> dict:
    started=time.perf_counter()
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
    report.update({"seed":seed,"pipeline_duration_seconds":round(time.perf_counter()-started,4),
                   "bronze_path":str(bronze.relative_to(ROOT)),"silver_path":str(silver_path.relative_to(ROOT)),
                   "gold_tables":{name:len(frame) for name,frame in gold.items()}})
    (REPORT_ROOT/"run_summary.json").write_text(json.dumps(report,indent=2),encoding="utf-8")
    (REPORT_ROOT/"quality_report.json").write_text(json.dumps(report,indent=2),encoding="utf-8")
    return report

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events",type=int,default=50000)
    parser.add_argument("--seed",type=int,default=42)
    args=parser.parse_args()
    print(json.dumps(run_pipeline(args.events,args.seed),indent=2))

if __name__=="__main__":
    main()
