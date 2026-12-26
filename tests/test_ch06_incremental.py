"""Seed from a pinned prior release, run real MERGE, replay, and reject a bad contract."""
import argparse
import json
from pathlib import Path
import shutil
import sys
from test_ch06_dbt import ROOT, invoke, prepare, sha256
from seed_dbt_facts import seed
from validate_dbt import validate

def check(workdir,output):
    db=prepare(workdir,output)
    prior=workdir/"parquet_releases/baseline"
    counts=seed(db,prior,sha256(prior/"manifest.json"))
    assert counts=={"fact_sales":{"inserts":1,"updates":2},"fact_inventory_movements":{"inserts":1,"updates":1}},counts
    project=output/"project"
    shutil.copytree(ROOT/"analytics",project,ignore=shutil.ignore_patterns("target","logs",".user.yml"))
    for i in (1,2):
        result=invoke(project,db,["build"])
        assert result.returncode==0
        validate(db)
        shutil.copyfile(project/"target/run_results.json",output/f"run_results_{i}.json")
        # Verify compiled incremental predicate; run log for actual MERGE.
        for model in ("fact_sales","fact_inventory_movements"):
            compiled=(project/f"target/compiled/edap_analytics/models/marts/{model}.sql").read_text().lower()
            assert "where not exists" in compiled and "source_version >=" in compiled
    # Real bad-contract test on an isolated copy.
    bad=output/"bad_contract.duckdb"
    shutil.copyfile(db,bad)
    sql=project/"models/marts/fact_sales.sql"
    old=sql.read_text()
    sql.write_text(old.replace("s.net_sales,", "cast(s.net_sales as varchar) as net_sales,"))
    try:
        result=invoke(project,bad,["run","--select","fact_sales","--full-refresh"])
        assert result.returncode!=0
        results=json.loads((project/"target/run_results.json").read_text())["results"]
        assert len(results)==1 and results[0]["status"]=="error" and "contract" in results[0]["message"].lower(),results
        shutil.copyfile(project/"target/run_results.json",output/"run_results_bad_contract.json")
    finally:
        sql.write_text(old)
    validate(db)
    print("PASS prior release incremental inserts/updates, replay, all 15 metrics and contract rejection")

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workdir",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args(); check(a.workdir.resolve(),a.output.resolve())
