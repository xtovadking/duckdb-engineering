"""Use dbt diagnostics in a disposable copy; show why a full rebuild is required."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from test_ch06_dbt import ROOT, sha256, duckdb, invoke
from validate_dbt import validate

def check(run,output,governed):
    output.mkdir(parents=True,exist_ok=False)
    candidate=output/"candidate"; project=output/"project"
    shutil.copytree(run/"candidate",candidate)
    shutil.copytree(run/"project",project,ignore=shutil.ignore_patterns("target","logs",".user.yml"))
    db=candidate/"edap.duckdb"
    original=sha256(run/"candidate/edap.duckdb")
    evidence=sha256(run/"project/target/run_results.json")
    pointer=sha256(governed/"CURRENT.json")
    os.environ["EDAP_DBT_DATABASE"]=str(db)
    def execute(args):
        result=subprocess.run([sys.executable,str(ROOT/"scripts/run_dbt_local.py"),*args,
             "--project-dir",str(project),"--profiles-dir",str(project)],
             text=True,capture_output=True)
        print(result.stdout,result.stderr)
        return result
    assert execute(["debug"]).returncode==0
    selected=execute(["ls","--select","+fact_sales","--resource-type","model"])
    assert selected.returncode==0 and all(x in selected.stdout for x in ("stg_sales_lines","int_sales_enriched","fact_sales"))
    assert execute(["test","--select","sales_line_grain"]).returncode==0
    with duckdb.connect(str(db)) as con:
        con.execute("insert into dbt_analytics.fact_sales select * from dbt_analytics.fact_sales limit 1")
    assert execute(["test","--select","sales_line_grain"]).returncode!=0
    results=json.loads((project/"target/run_results.json").read_text())["results"]
    assert len(results)==1 and results[0]["status"]=="fail" and results[0]["failures"]==1
    assert execute(["build","--full-refresh"]).returncode==0
    validate(db)
    assert sha256(run/"candidate/edap.duckdb")==original
    assert sha256(run/"project/target/run_results.json")==evidence
    assert sha256(governed/"CURRENT.json")==pointer
    print("PASS dbt debug/selection, single-test failure, private full refresh, all marts/metrics, original evidence and governed pointer unchanged")

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--governed",type=Path,required=True)
    a=p.parse_args(); check(a.run.resolve(),a.output.resolve(),a.governed.resolve())
