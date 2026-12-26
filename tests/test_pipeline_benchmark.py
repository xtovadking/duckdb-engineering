"""Validate raw ingestion benchmark receipts and exercise the regression failure gate."""
import argparse
from copy import deepcopy
import json
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmarks"))
from pipeline import STAGES,EXPECTED,summarize,compare

def validate(r):
    assert r["status"]=="passed_local_correctness"
    assert set(r["samples"])==set(STAGES)
    for stage in STAGES:
        samples=r["samples"][stage]
        assert len(samples)==r["repeats"] and summarize(samples)==r["summary"][stage]
        for s in samples:
            n,inv,net,change=EXPECTED[stage]
            assert (s["metrics"]["sales_line_count"],s["metrics"]["inventory_movement_count"],s["metrics"]["net_sales"])==(n,inv,net)
            expected_changes=r["source"]["records"] if change is None else sum(change)
            assert s["committed_business_changes"]==expected_changes
            assert abs(s["input_records"]/s["seconds"]-s["input_records_per_second"])<1e-8
            assert abs(s["input_bytes"]/s["seconds"]-s["input_bytes_per_second"])<1e-8
            assert s["spill_bytes"] is None and s["peak_sampled_tree_rss_bytes"]>0
    assert compare(r,r,.5)
    bad=deepcopy(r);bad["summary"]["initialize"]["p95_seconds"]*=2
    try:compare(r,bad,.5)
    except ValueError as e:assert "Regression" in str(e)
    else:raise AssertionError("Regression incorrectly accepted")
    bad=deepcopy(r);bad["source"]["records"]+=1
    try:compare(r,bad,.5)
    except ValueError as e:assert "Incomparable" in str(e)
    else:raise AssertionError("Different input incorrectly accepted")
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("report",type=Path,nargs="+")
    for path in p.parse_args().report:validate(json.loads(path.read_text()));print("PASS raw timing, parity, replay and negative gate",path.name)
