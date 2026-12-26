"""Read-only local capstone evidence review; never authorizes production."""
import argparse
from datetime import datetime
import json
from pathlib import Path
from capstone import PENDING
from diagnose_capstone import diagnose
from governed_release import current
from performance_gate import POLICY, evaluate, metrics
from publish_files import sha256
from restore import validate_backup

ROOT = Path(__file__).resolve().parents[1]
SIMULATED = datetime.fromisoformat("2026-01-27T01:00:00+00:00")
EXPECTED = {"sales_line_count":100001,"inventory_movement_count":100323,
            "net_sales":"36336397.55","units_sold":300296,"inventory_on_hand":21713}

def doc(path):
    return json.loads(path.read_text())

def require(ok, reason):
    if not ok:
        raise ValueError(reason)

def check_report(r, p, rec, rel, sec, api, staged):
    proof=r["reconciliation"]; m=proof["metrics"]; rid=proof["governed_release"]
    require(r["status"]=="passed_local" and r["pending_service_gates"]==PENDING,"Missing local status or pending service gates")
    require(len(m)==15 and all(m.get(k)==v for k,v in EXPECTED.items()),"Incorrect synthetic business metrics")
    require(proof["marts"]==11 and proof["dbt_models_success"]==19 and proof["dbt_tests_passed"]==31
            and proof["duckdb_polars_arrow_exact"] is True,"Model or cross-engine acceptance failed")
    require(r["lakehouse"]["products"]=={"fact_sales":100001,"fact_inventory_movements":100323,"daily_store_sales":96},"Lakehouse products mismatch")
    src=p["source"]
    require(p["status"]=="passed" and r["performance_status"]=="passed" and p["source_unchanged"] is True
            and src=={"governed_release":rid,"governed_manifest":proof["governed_manifest_sha256"],
                      "lakehouse_release":r["lakehouse"]["release_id"],"lakehouse_manifest":r["lakehouse"]["manifest_sha256"]},"Benchmark lineage or status mismatch")
    require(rec==r["recovery"] and rec["release_id"]==rid and rec["metrics"]==m and rec["database_byte_identical"] is True
            and rec["source_unchanged"] is True and rec["service_smoke"]["status_codes"]==[200,401,403]
            and 0<rec["restore_plus_service_smoke_seconds"]<=900,"Recovery evidence incomplete or out of budget")
    require(rel==r["reliability"] and rel["release_id"]==rid and 0<rel["restart_seconds"]<=15
            and rel["source_unchanged"] is True and rel["unexpected_statuses_or_transport_errors_during_load"]==0
            and rel["overload_alert_activated"] is True and rel["alert_cleared_after_100_sequential_successes"] is True,"Reliability evidence incomplete or out of budget")
    require([s["concurrent_clients"] for s in rel["stages"]]==[1,4,8],"Load profiles incomplete")
    for s in rel["stages"]:
        require(sum(s["status_counts"].values())==s["requests"] and set(s["status_counts"])<={"200","503"},"Unexpected service outcome")
    codes=api["status_codes"]
    require(sec["release"]==api["release_id"]==rid and sec["manifest_sha256"]==proof["governed_manifest_sha256"]
            and len(sec["rejections"])==12 and sec["settings"]["access_mode"]=="read_only"
            and sec["source_unchanged"] is True and api["source_unchanged"] is True and api["redaction_verified"] is True
            and [codes[k] for k in ("authorized","missing_token","cross_store","metrics_denied","capacity_busy","recovered")]==[200,401,403,403,503,200],"Security or API evidence incomplete")
    require(staged["query"]["release_id"]==rid and staged["health"]==200
            and staged["source_unchanged"] is True and staged["docker_runtime"]=="pending"
            and staged["hosted_ci"]=="pending","Staged serving or scope mismatch")

def audit(root):
    root=root.resolve()
    r=doc(root/"capstone_report.json")
    d=diagnose(root,as_of=SIMULATED)
    require(d["status"]=="verified_local_artifacts" and d["freshness"]=="within_budget","Local release verification failed")
    base=root/"performance"
    p=doc(base/"performance_report.json")
    rec=doc(root/"recovery/recovery_evidence.json"); rel=doc(root/"reliability/reliability_evidence.json")
    sec=doc(root/"engine_security/security_evidence.json"); api=doc(root/"api/api_evidence.json")
    staged=doc(root/"staged_serving/deployment_evidence.json")
    check_report(r,p,rec,rel,sec,api,staged)
    policy=doc(POLICY)
    require(p["policy"]==policy and p["policy_sha256"]==sha256(POLICY),"Benchmark policy mismatch")
    expected_workload={x.relative_to(ROOT).as_posix():sha256(x) for x in sorted(list((ROOT/"sql").glob("08_*.sql"))+
            [ROOT/"scripts/query_profiles.py",ROOT/"scripts/query_optimization.py",ROOT/"benchmarks/ch08_spill.py"])}
    require(p["workload_sha256"]==expected_workload,"Benchmark workload mismatch")
    files={f.relative_to(base).as_posix():sha256(f) for f in base.rglob("*")
           if f.is_file() and f.suffix in (".json",".txt") and f!=base/"performance_report.json" and not f.is_symlink()}
    require(files==p["evidence_sha256"],"Benchmark evidence files changed or incomplete")
    calculated=metrics(doc(base/"optimization/optimization_evidence.json"),doc(base/"spill/spill_evidence.json"),policy)
    require(p["metrics"]==calculated and not evaluate(p,policy) and not p["failures"],"Benchmark records do not satisfy policy")
    receipt,backup=validate_backup(root/"recovery/backup",rec["receipt_sha256"])
    recovered,rm=current(root/"recovery/restored")
    original,_=current(root/"pipeline/governed")
    require(backup.name==recovered.name==original.name and rm["metrics"]==r["reconciliation"]["metrics"]
            and sha256(backup/"governed.duckdb")==sha256(recovered/"governed.duckdb")==sha256(original/"governed.duckdb"),"Restored artifact differs from backed-up source")
    return {"status":"verified_local_evidence","production_status":"blocked_pending_external_gates",
            "scope":"revalidation of existing local evidence, not a fresh service execution or tamper-proof attestation",
            "local_stages":len(r["stages"]),"metrics_reconciled":15,"benchmark_evidence_files":len(files),
            "release_id":original.name,"simulated_fixture_clock":SIMULATED.isoformat(),
            "restore_plus_service_smoke_seconds":rec["restore_plus_service_smoke_seconds"],
            "restart_seconds":rel["restart_seconds"],
            "load_status_counts":[{"clients":s["concurrent_clients"],"status_counts":s["status_counts"]} for s in rel["stages"]],
            "pending_service_gates":PENDING,"production_promotion_authorized":False}

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-root",type=Path,required=True)
    parser.add_argument("--require-production",action="store_true",help="Reject promotion: this utility validates local evidence only")
    a=parser.parse_args()
    try:
        result=audit(a.run_root)
    except Exception as exc:
        print(json.dumps({"status":"invalid_or_incomplete","production_promotion_authorized":False,"error_type":type(exc).__name__},indent=2))
        raise SystemExit(1)
    print(json.dumps(result,indent=2,sort_keys=True))
    raise SystemExit(2 if a.require_production else 0)
