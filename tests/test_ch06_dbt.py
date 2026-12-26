"""Run dbt candidate build/rebuild, exact parity, lineage and negative control."""
import argparse
from collections import Counter
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import sys
import subprocess

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
os.environ["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
os.environ["DBT_VERSION_CHECK"] = "false"
os.environ["RUNTIME__DLTHUB_TELEMETRY"] = "false"
def offline(event, args):
    if event in ("socket.connect", "socket.getaddrinfo"):
        raise RuntimeError("Network is disabled for this acceptance test")
sys.addaudithook(offline)
import duckdb
from prepare_dbt import prepare
from publish_files import sha256

MARTS = sorted(p.stem for p in (ROOT/"analytics/models/marts").glob("*.sql"))

def invoke(project, db, args):
    os.environ["EDAP_DBT_DATABASE"] = str(db)
    return subprocess.run([sys.executable,str(ROOT/"scripts/run_dbt_local.py"),*args,"--project-dir",str(project),"--profiles-dir",str(project)],check=False)

def parity(db):
    with duckdb.connect(str(db),read_only=True) as con:
        for name in MARTS:
            old,new = f"analytics.{name}",f"dbt_analytics.{name}"
            assert [r[:2] for r in con.sql(f"describe select * from {old}").fetchall()] == [r[:2] for r in con.sql(f"describe select * from {new}").fetchall()],name
            diff = con.sql(f"""select count(*) from (
                (select * from {old} except all select * from {new})
                union all
                (select * from {new} except all select * from {old}))""").fetchall()[0][0]
            assert diff == 0,(name,diff)
        cur = con.execute("select * from dbt_analytics.business_kpis")
        metrics = dict(zip((c[0] for c in cur.description),cur.fetchone()))
        print("RECONCILED",len(MARTS),"marts;",metrics)
        record = json.loads((db.parent/"input_release.json").read_text())
        for k,v in metrics.items():
            expected=record["metrics"][k]
            assert v == (Decimal(expected) if isinstance(expected,str) else expected),(k,v,expected)
        return metrics

def check(workdir, output):
    db=prepare(workdir,output)
    original=sha256(workdir/"ingestion.duckdb")
    pointer=sha256(workdir/"parquet_releases/CURRENT.json")
    project=output/"project"
    shutil.copytree(ROOT/"analytics",project,ignore=shutil.ignore_patterns("target","logs",".user.yml"))
    for run in range(2):
        result=invoke(project,db,["build"])
        assert result.returncode == 0,result.returncode
        results=json.loads((project/"target/run_results.json").read_text())["results"]
        counts=Counter((r["unique_id"].split(".")[0],r["status"]) for r in results)
        print("BUILD",run+1,dict(counts))
        assert counts=={("model","success"):19,("test","pass"):31},counts
        manifest=json.loads((project/"target/manifest.json").read_text())
        parents=manifest["parent_map"]
        assert "source.edap_analytics.edap_staging.sales_lines" in parents["model.edap_analytics.stg_sales_lines"]
        assert "model.edap_analytics.stg_sales_lines" in parents["model.edap_analytics.int_sales_enriched"]
        assert "model.edap_analytics.int_sales_enriched" in parents["model.edap_analytics.fact_sales"]
        assert set(parents["model.edap_analytics.business_kpis"])=={"model.edap_analytics.fact_sales","model.edap_analytics.fact_inventory_movements"}
        parity(db)
        shutil.copyfile(project/"target/run_results.json",output/f"run_results_{run+1}.json")
    negative=output/"negative.duckdb"
    shutil.copyfile(db,negative)
    with duckdb.connect(str(negative)) as con:
        con.execute("insert into dbt_analytics.fact_sales select * from dbt_analytics.fact_sales limit 1")
    result=invoke(project,negative,["test","--select","sales_line_grain"])
    results=json.loads((project/"target/run_results.json").read_text())["results"]
    assert result.returncode != 0 and len(results)==1 and results[0]["status"]=="fail" and results[0]["failures"]==1,results
    print("NEGATIVE: duplicated grain rejected")
    shutil.copyfile(project/"target/run_results.json",output/"run_results_negative.json")
    parity(db)
    assert sha256(workdir/"ingestion.duckdb")==original
    assert sha256(workdir/"parquet_releases/CURRENT.json")==pointer
    print("PASS: lineage, two builds, all mart parity, negative duplicate gate, source/pointer unchanged")

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workdir",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    check(a.workdir.resolve(),a.output.resolve())
