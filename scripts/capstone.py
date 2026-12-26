"""Clean, local EDAP capstone. Separate core/API environments; no cloud or Docker claims."""
import argparse
from collections import Counter
from datetime import date
from importlib.metadata import version
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from time import perf_counter

ROOT=Path(__file__).resolve().parents[1]
PENDING=["live PostgreSQL source extraction and shared DuckLake catalog",
         "authenticated S3-compatible storage and Iceberg REST writes",
         "Airflow scheduler/executor and persisted orchestration service",
         "Docker/Compose runtime, hosted CI/CD, artifact delivery and traffic switching",
         "production IdP/TLS, network/IAM, distributed monitoring and alert delivery",
         "representative sustained load and production availability",
         "off-host full-platform recovery and independent target-engine migration",
         "optional MotherDuck account/client/cloud results"]

def check_lock(path):
    if sys.version_info[:3]!=(3,12,16):raise ValueError("Expected CPython 3.12.16")
    packages={}
    for line in path.read_text().splitlines():
        if not line or line.startswith("#"):continue
        name,wanted=line.split("==")
        observed=version(name)
        if wanted!=observed:raise ValueError(f"{name}: {observed} != {wanted}")
        packages[name]=observed
    print(json.dumps(packages,sort_keys=True))

def reconcile(root):
    import duckdb
    from analytics_validation import require_clean
    from full_release import metric_document
    from governed_release import current,check_results
    from publish_files import read_current,sha256
    from transforms import build_report,decimal_json
    governed=root/"pipeline/governed"
    parquet=root/"pipeline/ingestion/parquet_releases"
    source,m=current(governed)
    batch,pm=read_current(parquet)
    assert m["identity"]["input_release_id"]==batch.name
    assert m["identity"]["input_manifest_sha256"]==sha256(batch/"manifest.json")
    assert m["metrics"]==pm["metrics"] and len(m["metrics"])==15
    with duckdb.connect(str(root/"pipeline/ingestion/ingestion.duckdb"),read_only=True) as c:
        require_clean(c)
        assert metric_document(c)==m["metrics"]
    with duckdb.connect(str(source/"governed.duckdb"),read_only=True) as c:
        assert metric_document(c)==m["metrics"]
        for table,keys in [("fact_sales","order_id,line_number"),("fact_inventory_movements","movement_id")]:
            assert c.execute(f"SELECT count(*) FROM (SELECT {keys} FROM analytics.{table} GROUP BY ALL HAVING COUNT(*)>1)").fetchone()[0]==0
    manifest=json.loads((source/"dbt_manifest.json").read_text())
    results=json.loads((source/"run_results.json").read_text())
    check_results(manifest,results)
    counts=Counter((manifest["nodes"][r["unique_id"]]["resource_type"],r["status"]) for r in results["results"])
    date_start,date_end=date(2026,1,15),date(2026,1,22)
    d=build_report("S01",date_start,date_end,root=parquet,engine="duckdb")
    p=build_report("S01",date_start,date_end,root=parquet,engine="polars")
    assert {k:v for k,v in d.items() if k!="aggregation_engine"}=={k:v for k,v in p.items() if k!="aggregation_engine"}
    d=json.loads(json.dumps(d,default=decimal_json))
    assert d["full_release"]["rows"]==m["metrics"]["sales_line_count"]
    assert d["full_release"]["net_sales"]==m["metrics"]["net_sales"]
    assert d["store_window"]["sales_lines"]==7461 and d["store_window"]["net_sales"]=="2749671.69"
    return {"governed_release":source.name,"governed_manifest_sha256":sha256(source/"manifest.json"),
            "parquet_release":batch.name,"parquet_manifest_sha256":sha256(batch/"manifest.json"),
            "watermark":m["watermark"],"metrics":m["metrics"],"marts":len(m["datasets"]),
            "dbt_models_success":counts[("model","success")],"dbt_tests_passed":counts[("test","pass")],
            "source_quality_and_fact_grain":"passed","duckdb_polars_arrow_exact":True,
            "store_window":d["store_window"],"arrow_summary":d["full_release"]}

def run(output,api_python):
    if sys.flags.optimize:raise RuntimeError("Assertions are required")
    output=output.resolve()
    if output in ROOT.parents or output==ROOT or not api_python.is_file():
        raise ValueError("Use fresh isolated output and API interpreter")
    output.mkdir(parents=True,exist_ok=False,mode=0o700)
    (output/"logs").mkdir()
    report={"profile":"local_synthetic_capstone","status":"running","stages":[],"pending_service_gates":PENDING}
    def save():
        path=output/"capstone_report.json";tmp=path.with_suffix(".tmp")
        tmp.write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
        os.replace(tmp,path)
    def stage(name,interpreter,args,timeout=600):
        entry={"name":name,"status":"running","command":[str(interpreter),*map(str,args)]}
        report["stages"].append(entry);save()
        print("START",name,flush=True)
        started=perf_counter();log=output/"logs"/(name+".log")
        try:
            with log.open("w") as f:
                result=subprocess.run(entry["command"],cwd=ROOT,stdout=f,stderr=subprocess.STDOUT,timeout=timeout)
            entry.update(exit_code=result.returncode,status="passed" if result.returncode==0 else "failed")
            if result.returncode:raise RuntimeError(f"Stage {name} failed; inspect its private log")
        except Exception:
            entry["status"]="failed";raise
        finally:
            entry["seconds"]=round(perf_counter()-started,3)
            entry["log"]=str(log.relative_to(output));save()
        print("PASS",name,flush=True)
    core=sys.executable
    api=str(api_python)
    raw=output/"raw";pipeline=output/"pipeline";g=pipeline/"governed";l=output/"lakehouse_checks/lakehouse"
    try:
        stage("core_lock",core,[__file__,"--check-lock",ROOT/"requirements.lock"])
        stage("api_lock",api,[__file__,"--check-lock",ROOT/"requirements-api.lock"])
        stage("core_dependencies",core,["-m","pip","check"])
        stage("api_dependencies",api,["-m","pip","check"])
        stage("extension_preflight",core,["-c","import duckdb; c=duckdb.connect(); c.execute('SET autoinstall_known_extensions=false; SET allow_unsigned_extensions=false; LOAD avro; LOAD ducklake; LOAD iceberg'); print(c.execute(\"SELECT extension_name,extension_version FROM duckdb_extensions() WHERE extension_name IN ('avro','ducklake','iceberg') AND loaded ORDER BY 1\").fetchall())"])
        stage("fixture",core,["fixtures/generate.py","--rows","100000","--seed","42","--output",raw])
        stage("fixture_quality",core,["scripts/validate_fixture.py","--input",raw])
        stage("pipeline",core,["tests/test_ch06_governed.py","--input",raw,"--output",pipeline])
        entry={"name":"cross_engine_lineage","status":"running"};report["stages"].append(entry);save()
        try:
            report["reconciliation"]=reconcile(output)
            entry["status"]="passed"
        except Exception:
            entry["status"]="failed";raise
        finally:save()
        print("PASS cross_engine_lineage",flush=True)
        stage("lakehouse",core,["tests/test_lakehouse_release.py","--governed-root",g,"--output",output/"lakehouse_checks"])
        lm=json.loads((output/"lakehouse_checks/acceptance.json").read_text())["current"]
        r=report["reconciliation"]
        assert lm["source"]["release_id"]==r["governed_release"] and lm["source"]["manifest_sha256"]==r["governed_manifest_sha256"]
        assert lm["metrics"]==r["metrics"]
        report["lakehouse"]={"release_id":lm["release_id"],"snapshot":lm["ducklake_snapshot"],
                              "marts":len(lm["datasets"]),"products":{k:v["rows"] for k,v in lm["products"].items()},
                              "manifest_sha256":json.loads((l/"CURRENT.json").read_text())["manifest_sha256"]}
        save()
        stage("performance",core,["scripts/performance_gate.py","--governed-root",g,"--lakehouse-root",l,"--output",output/"performance"])
        for name,script in [("engine_security","tests/test_ch09_security.py"),("api","tests/test_api.py"),
                            ("pinned_readers","tests/test_ch09_integrated.py"),("alerts","tests/test_alerts.py"),
                            ("service_diagnostics","tests/test_ch09_diagnostics.py"),("recovery","tests/test_recovery.py"),
                            ("upgrade","scripts/upgrade_rehearsal.py"),("reliability","tests/test_ch10_reliability.py")]:
            stage(name,api,[script,"--governed-root",g,"--output",output/name])
        stage("staged_serving",core,["tests/test_ch10_deployment.py","--governed-root",g,"--output",output/"staged_serving","--api-python",api])
        report["recovery"]=json.loads((output/"recovery/recovery_evidence.json").read_text())
        report["reliability"]=json.loads((output/"reliability/reliability_evidence.json").read_text())
        report["performance_status"]=json.loads((output/"performance/performance_report.json").read_text())["status"]
        report["status"]="passed_local"
    except Exception:
        report["status"]="failed";raise
    finally:save()
    print("PASS local capstone; service gates remain pending",flush=True)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path);p.add_argument("--api-python",type=Path);p.add_argument("--check-lock",type=Path)
    a=p.parse_args()
    if a.check_lock:check_lock(a.check_lock)
    elif a.output and a.api_python:run(a.output,a.api_python.absolute())
    else:p.error("--output and --api-python are required")
