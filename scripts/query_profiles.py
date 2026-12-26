"""Inspect and record real plans for a fixed governed EDAP query on the 2.0 API."""
import argparse
from decimal import Decimal
import json
from pathlib import Path
import platform
import duckdb
from governed_release import current as governed_current
from lakehouse_release import current as lake_current, connect as lake_connect
from publish_files import sha256

ROOT=Path(__file__).resolve().parents[1]
SQL=(ROOT/"sql/08_profiles.sql").read_text().strip()
EXPECTED=[("East","Electronics",2302,Decimal("837029.35")),
          ("North","Electronics",2225,Decimal("814425.60")),
          ("South","Electronics",2329,Decimal("855728.94")),
          ("West","Electronics",2281,Decimal("845029.23"))]

def walk(nodes):
    for node in nodes:
        yield node
        yield from walk(node.get("children",[]))

def configuration(c):
    return dict(c.execute("SELECT name,value FROM duckdb_settings() WHERE name IN ('threads','memory_limit','disabled_optimizers','explain_output','tracked_metrics')").fetchall())

def record(c,query,output,label):
    # Separate EXPLAIN executions from the actual profiled query.
    c.execute("SET explain_output='all'")
    stages=c.execute("EXPLAIN "+query).fetchall()
    assert {r[0] for r in stages}=={"logical_plan","logical_opt","physical_plan"},stages
    (output/f"{label}_stages.txt").write_text("\n\n".join(k+"\n"+v for k,v in stages))
    c.execute("SET explain_output='physical_only'")
    text=c.execute("EXPLAIN "+query).fetchall()[0][1]
    (output/f"{label}_plan.txt").write_text(text)
    plan=c.execute("EXPLAIN (FORMAT JSON) "+query).fetchall()[0][1]
    (output/f"{label}_plan.json").write_text(plan+"\n")
    analyzed=c.execute("EXPLAIN ANALYZE "+query).fetchall()[0][1]
    (output/f"{label}_analyzed.txt").write_text(analyzed)
    path=output/f"{label}_profile.json"
    c.execute("CALL enable_profiling(format := 'json',save_location := ?)",[str(path)])
    try: rows=c.execute(query).fetchall()
    finally: c.execute("CALL disable_profiling()")
    if rows!=EXPECTED: raise ValueError(f"Incorrect query output in {label}: {rows}")
    pr=json.loads(path.read_text())
    required={"query","system","operator","io"}
    if required-set(pr): raise ValueError("Unexpected 2.0 JSON profile schema")
    if pr["query"]["sql"].strip()!=query.strip(): raise ValueError("Profile overwritten or mismatched")
    nodes=[]
    for n in walk(pr["operator"]):
        extra=n.get("extra_info",{})
        nodes.append({"operator":n["name"],"condition":extra.get("Conditions"),"table":extra.get("Table"),
                      "estimated_rows":extra.get("Estimated Cardinality"),"actual_rows":n.get("intermediate_rows"),
                      "rows_scanned":n.get("rows_scanned"),"time_seconds":n.get("timing"),
                      "filters":extra.get("Filters"),"dynamic_filters":extra.get("Dynamic Filters")})
    print(label,"rows",sum(r[2] for r in rows),"net",sum(r[3] for r in rows),
          "join order",[n["condition"] for n in nodes if n["operator"]=="HASH_JOIN"])
    return {"configuration":configuration(c),"query_metrics":pr["query"],"system_metrics":pr["system"],"io_metrics":pr["io"],
            "operators":nodes,"result":[[a,b,c,str(d)] for a,b,c,d in rows],
            "files":{f.name:sha256(f) for f in output.glob(f"{label}_*")}}

def run(governed_root,lakehouse_root,output):
    governed_root=governed_root.resolve(); lakehouse_root=lakehouse_root.resolve(); output=output.resolve()
    if any(output==p or output in p.parents or p in output.parents for p in (governed_root,lakehouse_root)):
        raise ValueError("Use an independent output directory")
    source,m=governed_current(governed_root); lake,lm=lake_current(lakehouse_root)
    if lm["source"]["release_id"]!=source.name or lm["source"]["manifest_sha256"]!=sha256(source/"manifest.json"):
        raise ValueError("Compare matching governed and lakehouse releases")
    before=(sha256(governed_root/"CURRENT.json"),sha256(source/"governed.duckdb"),sha256(lakehouse_root/"CURRENT.json"),sha256(lake/"manifest.json"))
    output.mkdir(parents=True,exist_ok=False)
    with duckdb.connect(str(source/"governed.duckdb"),read_only=True) as c:
        c.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
        native=record(c,SQL,output,"native_optimized")
        assert [n["condition"] for n in native["operators"] if n["operator"]=="HASH_JOIN"]==["store_id = store_id","product_id = product_id"]
        c.execute("SET disabled_optimizers='join_order,build_side_probe_side'")
        try:
            forced=record(c,SQL,output,"native_forced")
            assert [n["condition"] for n in forced["operators"] if n["operator"]=="HASH_JOIN"]==["product_id = product_id","store_id = store_id"]
        finally:c.execute("SET disabled_optimizers=''")
        assert configuration(c)["disabled_optimizers"]==""
    with lake_connect() as c:
        c.execute("ATTACH ? AS lake (READ_ONLY)",["ducklake:"+str(lake/"metadata.ducklake")])
        # Fixed, trusted identifiers from the manifest; every table reads the same committed version.
        sid=int(lm["ducklake_snapshot"])
        q=SQL
        for name in ("fact_sales","dim_store","dim_product"):
            q=q.replace("analytics."+name+" AS",f"(SELECT * FROM lake.analytics.{name} AT (VERSION => {sid})) AS")
        lake_result=record(c,q,output,"ducklake_snapshot")
    # Keep ANALYZE away from published storage; run only on a disposable native copy.
    with duckdb.connect() as c:
        c.execute("ATTACH ? AS governed (READ_ONLY)",[str(source/"governed.duckdb")])
        c.execute("CREATE SCHEMA analytics")
        for name in ("fact_sales","dim_store","dim_product"):
            c.execute(f"CREATE TABLE analytics.{name} AS SELECT * FROM governed.analytics.{name}")
        c.execute("ANALYZE")
        assert c.execute(SQL).fetchall()==EXPECTED
    after=(sha256(governed_root/"CURRENT.json"),sha256(source/"governed.duckdb"),sha256(lakehouse_root/"CURRENT.json"),sha256(lake/"manifest.json"))
    assert before==after
    lake_current(lakehouse_root)
    native_nodes=native["operators"]
    agg=[n for n in native_nodes if n["operator"]=="HASH_GROUP_BY"]
    assert agg[0]["actual_rows"]==4
    assert sum(r[2] for r in EXPECTED)==9137
    evidence={"duckdb":duckdb.__version__,"python":platform.python_version(),"platform":platform.platform(),"governed_release":source.name,
              "governed_manifest_sha256":sha256(source/"manifest.json"),"lakehouse_release":lake.name,"ducklake_snapshot":sid,
              "native_optimized":native,"native_forced":forced,"ducklake":lake_result,"private_analyze_passed":True,
              "unchanged_releases":True,"timing_note":"One profiled execution per case after plan/analyze inspection; diagnostic timings only, not a reproducible performance benchmark."}
    (output/"profile_evidence.json").write_text(json.dumps(evidence,sort_keys=True,indent=2)+"\n")
    print("PASS plan stages, optimized/forced order, exact native and pinned DuckLake results, private ANALYZE and source integrity")
    return evidence

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--lakehouse-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.governed_root,a.lakehouse_root,a.output)
