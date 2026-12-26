"""Exercise the actual four subprocess commands independently of the Airflow runtime."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from test_ch06_dbt import ROOT, sha256, duckdb

def check(workdir,batch,output):
    output.mkdir(parents=True,exist_ok=False)
    original=sha256(workdir/"ingestion.duckdb")
    pointer=sha256(workdir/"parquet_releases/CURRENT.json")
    env={**os.environ,"EDAP_INGESTION_WORKDIR":str(workdir),"EDAP_BATCH_DIR":str(batch),
         "EDAP_RUN_ROOT":str(output),"EDAP_RUN_ID":"manual__2026-01-27T00:00:00+00:00"}
    def call(stage,ok=True):
        r=subprocess.run([sys.executable,str(ROOT/"scripts/workflow_step.py"),stage],env=env)
        assert (r.returncode==0)==ok,(stage,r.returncode)
    call("prepare",False)
    for stage in ("ingest","ingest","prepare","prepare","transform","validate"): call(stage)
    runs=list(output.iterdir()); assert len(runs)==1
    run=runs[0]
    ready=run/"ready.json"
    assert ready.is_file()
    doc=json.loads(ready.read_text())
    assert doc["metrics"]["sales_line_count"]==100001
    with (run/".run.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        call("prepare",False)
        fcntl.flock(lock,fcntl.LOCK_UN)
    original_batch=env["EDAP_BATCH_DIR"]
    env["EDAP_BATCH_DIR"]=str(batch.parent/"batch_01")
    call("ingest",False)
    env["EDAP_BATCH_DIR"]=original_batch
    print("PASS same-run input identity, competing task rejection, ingest and prepare retries, ready evidence")
    with duckdb.connect(str(run/"candidate/edap.duckdb")) as con:
        con.execute("update dbt_analytics.business_kpis set net_sales=0")
    call("validate",False)
    assert not ready.exists()
    call("transform"); call("validate")
    assert ready.is_file() and json.loads(ready.read_text())["metrics"]["net_sales"]=="36336397.55"
    assert sha256(workdir/"ingestion.duckdb")==original and sha256(workdir/"parquet_releases/CURRENT.json")==pointer
    print("PASS fail-closed validation, safe rebuild, unchanged ingestion and release; scheduler NOT exercised")

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workdir",type=Path,required=True)
    p.add_argument("--batch",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args(); check(a.workdir.resolve(),a.batch.resolve(),a.output.resolve())
