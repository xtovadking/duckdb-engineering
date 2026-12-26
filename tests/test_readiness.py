"""Reject inconsistent local evidence without modifying source files."""
import argparse
from copy import deepcopy
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from verify_readiness import audit, check_report, doc

def test(root):
    valid=audit(root)
    assert valid["status"]=="verified_local_evidence" and not valid["production_promotion_authorized"]
    paths=["capstone_report.json","performance/performance_report.json",
           "recovery/recovery_evidence.json","reliability/reliability_evidence.json",
           "engine_security/security_evidence.json","api/api_evidence.json","staged_serving/deployment_evidence.json"]
    data=[doc(root/p) for p in paths]
    def reject(name, change):
        copies=deepcopy(data);change(copies)
        try:
            check_report(*copies)
        except ValueError:
            print("PASS rejected",name)
        else:
            raise AssertionError("Accepted "+name)
    reject("removed pending service gates",lambda x:x[0].update(pending_service_gates=[]))
    reject("incorrect business metric",lambda x:x[0]["reconciliation"]["metrics"].update(net_sales="0.00"))
    reject("unrelated benchmark release",lambda x:x[1]["source"].update(governed_release="different"))
    def slow_restore(x):
        x[2]["restore_plus_service_smoke_seconds"]=901
        x[0]["recovery"]=x[2]
    reject("restore beyond local budget",slow_restore)
    reject("unauthorized cross-store HTTP success",lambda x:x[5]["status_codes"].update(cross_store=200))
    reject("false Docker validation",lambda x:x[6].update(docker_runtime="passed"))
    print("PASS local evidence, six inconsistent-evidence cases rejected; no production authorization")

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-root",type=Path,required=True)
    test(p.parse_args().run_root.resolve())
