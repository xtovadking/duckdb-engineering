"""Negative controls against the executed Chapter 8 reference and candidate reports."""
import argparse
from copy import deepcopy
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from performance_gate import evaluate, metrics

def reject(fn, expected):
    try: fn()
    except ValueError as exc:
        assert expected in str(exc),str(exc)
        return str(exc)
    raise AssertionError("Expected rejection: "+expected)

def run(baseline,candidate):
    load=lambda p:json.loads(p.read_text())
    ref=load(baseline/"performance_report.json")
    actual=load(candidate/"performance_report.json")
    policy=actual["policy"]
    assert ref["status"]==actual["status"]=="passed"
    assert not evaluate(actual,policy,ref)
    bad=deepcopy(actual)
    bad["metrics"]["preaggregate"]["p95_ms"]=ref["metrics"]["preaggregate"]["p95_ms"]*policy["relative_p95_factor"]+policy["relative_p95_slack_ms"]+1
    regression=evaluate(bad,policy,ref)
    assert "preaggregate: reference p95 regression" in regression
    bad=deepcopy(actual)
    bad["metrics"]["mem64_threads1"]["process_peak_rss_kib_linux"]=policy["worker_peak_rss_kib"]+1
    bad["metrics"]["mem64_threads1"]["total_bytes_spilled"]=0
    budget=evaluate(bad,policy,ref)
    assert "mem64_threads1: RSS budget" in budget and "mem64_threads1: expected spill behavior" in budget
    bad=deepcopy(actual)
    bad["environment"]["duckdb"]="different"
    incompatible=reject(lambda:evaluate(bad,policy,ref),"Incomparable reference")
    o=load(candidate/"optimization/optimization_evidence.json")
    s=load(candidate/"spill/spill_evidence.json")
    assert metrics(o,s,policy)==actual["metrics"]
    wrong=deepcopy(o)
    wrong["result"][0][3]="837029.36"
    changed=reject(lambda:metrics(wrong,s,policy),"Incorrect fixed-fixture results")
    wrong=deepcopy(o)
    wrong["aggregation"]["baseline"]["samples_ms"].pop()
    missing=reject(lambda:metrics(wrong,s,policy),"invalid sample set")
    result={"status":"passed","simulated_negative_controls":{"latency":regression,"resources":budget,"incompatible":incompatible,"wrong_money":changed,"missing_sample":missing}}
    print(json.dumps(result,indent=2))
    return result

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline",required=True,type=Path)
    p.add_argument("--candidate",required=True,type=Path)
    a=p.parse_args()
    run(a.baseline,a.candidate)
