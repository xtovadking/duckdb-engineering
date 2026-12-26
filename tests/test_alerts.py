"""Check local alert transitions and verified release observation using a synthetic clock."""
import argparse
from datetime import datetime
import io
import json
import logging
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT),str(ROOT/"scripts")]
from api.telemetry import Metrics
from monitor_release import observe
from telemetry import emit

def run(root,output):
    output.mkdir(parents=True,exist_ok=False)
    stream=io.StringIO()
    logger=logging.getLogger("edap.alert_test");logger.setLevel(logging.INFO);logger.propagate=False
    logger.handlers=[logging.StreamHandler(stream)]
    m=Metrics(logger)
    for _ in range(9):m.request("store_sales",200,.3)
    assert not m.states["high_p95_latency"]
    m.request("store_sales",200,.3)
    assert m.states["high_p95_latency"] and not m.states["high_error_rate"]
    m.request("store_sales",503,.01)
    assert m.states["high_error_rate"]
    for _ in range(100):m.request("store_sales",200,.01)
    assert not any(m.states.values())
    for _ in range(20):m.request("store_sales",403,10)
    assert not any(m.states.values()),"4xx must not affect the eligible sample window"
    # Use the known fixture watermark, not actual production wall clock.
    fresh=observe(root,logger,86400,datetime.fromisoformat("2026-01-27T01:00:00+00:00"))
    stale=observe(root,logger,86400,datetime.fromisoformat("2026-01-29T00:00:00+00:00"))
    unavailable=observe(output/"missing",logger,86400,datetime.fromisoformat("2026-01-27T01:00:00+00:00"))
    assert (fresh,stale,unavailable)==(0,2,1)
    try:emit(logger,"http_request",authorization="SENSITIVE_SENTINEL")
    except ValueError:pass
    else:raise AssertionError("Unknown field accepted")
    raw=stream.getvalue()
    assert "SENSITIVE_SENTINEL" not in raw and str(output/"missing") not in raw
    events=[json.loads(x) for x in raw.splitlines()]
    counts=[e for e in events if e["event"]=="release_observed"]
    assert len(counts)==2 and counts[0]["sales_line_count"]==100001 and counts[0]["inventory_movement_count"]==100323
    assert [e["active"] for e in events if e["event"]=="release_freshness_alert"]==[False,True]
    report={"simulated_api_latency_and_error_inputs":True,"alert_transition_and_recovery":True,
            "verified_release_observations":counts,"freshness_synthetic_clock":True,"fresh_exit":fresh,
            "stale_exit":stale,"unavailable_exit":unavailable,"unknown_log_field_rejected":True}
    (output/"alert_evidence.json").write_text(json.dumps(report,indent=2)+"\n")
    (output/"events.jsonl").write_text(raw)
    print("PASS alert activation/recovery, actual release counts, simulated freshness and safe failure")
    return report

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.governed_root.resolve(),a.output.resolve())
