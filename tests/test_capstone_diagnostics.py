"""Exercise diagnosis against completed capstone and isolated report mutations."""
import argparse
from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from diagnose_capstone import diagnose

def test(root):
    record=json.loads((root/"capstone_report.json").read_text())
    fresh=datetime.fromisoformat("2026-01-27T01:00:00+00:00")
    stale=datetime.fromisoformat("2026-01-29T00:00:00+00:00")
    future=datetime.fromisoformat("2026-01-26T00:00:00+00:00")
    clean=diagnose(root,as_of=fresh)
    assert clean["status"]=="verified_local_artifacts" and clean["freshness"]=="within_budget"
    old=diagnose(root,as_of=stale)
    assert old["status"]=="verified_local_artifacts" and old["freshness"]=="stale"
    ahead=diagnose(root,as_of=future)
    assert ahead["status"]=="verified_local_artifacts" and ahead["freshness"]=="future_watermark"
    failed=deepcopy(record);failed["status"]="failed";failed["stages"][7]["status"]="failed"
    bad=diagnose(root,as_of=fresh,record=failed)
    assert bad["status"]=="incomplete_or_failed"
    corrupt=deepcopy(record);corrupt["reconciliation"]["governed_manifest_sha256"]="0"*64
    mismatch=diagnose(root,as_of=fresh,record=corrupt)
    assert mismatch["status"]=="invalid_or_unavailable"
    absent=diagnose(root/"nonexistent-diagnostic-lab",as_of=fresh)
    assert absent["status"]=="invalid_or_unavailable"
    print(json.dumps({"fresh":clean,"stale":old,"future":ahead,"failed":bad,
                      "lineage_mismatch":mismatch,"missing":absent},indent=2,sort_keys=True))

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-root",type=Path,required=True)
    test(p.parse_args().run_root.resolve())
