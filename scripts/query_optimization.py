"""Fixed synthetic EDAP query optimization experiment on a disposable native copy."""
import argparse
from decimal import Decimal
import json
import math
from pathlib import Path
import platform
import random
import statistics
import time
import duckdb
from governed_release import current as governed_current
from publish_files import schema,sha256
from query_profiles import EXPECTED,SQL,walk

ROOT=Path(__file__).resolve().parents[1]
POINT="SELECT order_id,line_number,net_sales FROM analytics.fact_sales WHERE order_id='O000000001' ORDER BY line_number"
POINT_EXPECTED=[("O000000001",1,Decimal("245.58")),("O000000001",2,Decimal("202.41")),("O000000001",3,Decimal("713.65"))]

def read(name): return (ROOT/"sql"/name).read_text().strip()

def stats(samples):
    return {"samples_ms":samples,"median_ms":statistics.median(samples),"p95_ms":sorted(samples)[math.ceil(.95*len(samples))-1],"p95_method":"nearest_rank"}

def profile(c,q,path,expected):
    c.execute("CALL enable_profiling(format := 'json',save_location := ?)",[str(path)])
    try:
        rows=c.execute(q).fetchall()
        assert rows==expected
    finally:c.execute("CALL disable_profiling()")
    pr=json.loads(path.read_text())
    assert pr["query"]["sql"].strip()==q.strip()
    nodes=[{"name":n["name"],"extra_info":n.get("extra_info"),"intermediate_rows":n.get("intermediate_rows"),"rows_scanned":n.get("rows_scanned")} for n in walk(pr["operator"])]
    return {"query":pr["query"],"system":pr["system"],"operators":nodes,"file":path.name,"sha256":sha256(path)}

def select_index(c,enabled):
    if enabled:c.execute("RESET index_scan_max_count; RESET index_scan_percentage")
    else:c.execute("SET index_scan_max_count=0; SET index_scan_percentage=0")

def benchmark(c,queries,expected,repeats,setup=None):
    times={k:[] for k in queries}
    rng=random.Random(42)
    for label,q in queries.items():
        if setup:setup(c,label)
        for _ in range(2):assert c.execute(q).fetchall()==expected
    for i in range(repeats):
        keys=list(queries);rng.shuffle(keys)
        for label in keys:
            if setup:setup(c,label)
            start=time.perf_counter_ns()
            rows=c.execute(queries[label]).fetchall()
            times[label].append((time.perf_counter_ns()-start)/1e6)
            assert rows==expected
    return {k:stats(v) for k,v in times.items()}

def run(governed_root,output,repeats):
    if repeats<5:raise ValueError("Use at least five measured repeats")
    governed_root=governed_root.resolve();output=output.resolve()
    if output==governed_root or output in governed_root.parents or governed_root in output.parents:raise ValueError("Separate output required")
    source,m=governed_current(governed_root)
    before=(sha256(governed_root/"CURRENT.json"),sha256(source/"governed.duckdb"))
    output.mkdir(parents=True,exist_ok=False)
    queries={"baseline":SQL,"preaggregate":read("08_preaggregate.sql"),"materialized":read("08_materialized.sql")}
    with duckdb.connect(str(output/"optimization.duckdb")) as c:
        c.execute("SET threads=2; SET memory_limit='512MB'; SET TimeZone='UTC'")
        c.execute("ATTACH ? AS gov (READ_ONLY)",[str(source/"governed.duckdb")])
        c.execute("CREATE SCHEMA analytics; CREATE SCHEMA lab")
        for n in ("fact_sales","dim_store","dim_product"):
            c.execute(f"CREATE TABLE analytics.{n} AS SELECT * FROM gov.analytics.{n}")
        c.execute("DETACH gov")
        for n,key in (("dim_store","store_id"),("dim_product","product_id")):
            assert c.execute(f"SELECT COUNT(*)-COUNT(DISTINCT {key}) FROM analytics.{n}").fetchall()[0][0]==0
        start=time.perf_counter_ns();c.execute(read("08_materialize.sql"))
        build_ms=(time.perf_counter_ns()-start)/1e6
        materialized_rows=c.execute("SELECT COUNT(*) FROM lab.daily_product_store_sales").fetchall()[0][0]
        c.execute("ANALYZE")
        result_schema=schema(c,SQL)
        for q in queries.values():
            assert schema(c,q)==result_schema and c.execute(q).fetchall()==EXPECTED
        summary=benchmark(c,queries,EXPECTED,repeats)
        profiles={label:profile(c,q,output/f"{label}_profile.json",EXPECTED) for label,q in queries.items()}
        # Measure an ART index on the native copy, not a lakehouse or immutable source.
        start=time.perf_counter_ns();c.execute(read("08_index.sql"));index_build_ms=(time.perf_counter_ns()-start)/1e6
        indexes={"art_index":POINT,"scan_only":POINT}
        def setup(con,label):select_index(con,label=="art_index")
        try:
            index_summary=benchmark(c,indexes,POINT_EXPECTED,repeats,setup)
            index_profiles={}
            for label,q in indexes.items():
                setup(c,label);index_profiles[label]=profile(c,q,output/f"{label}_profile.json",POINT_EXPECTED)
            for label,scan in (("art_index","Index Scan"),("scan_only","Sequential Scan")):
                assert any(n["extra_info"].get("Type")==scan for n in index_profiles[label]["operators"])
        finally:select_index(c,True)
        print("PASS exact typed parity of 3 aggregation plans and 2 point lookup plans")
        config=dict(c.execute("SELECT name,value FROM duckdb_settings() WHERE name IN ('threads','memory_limit','index_scan_max_count','index_scan_percentage')").fetchall())
    assert before==(sha256(governed_root/"CURRENT.json"),sha256(source/"governed.duckdb"))
    evidence={"release_id":source.name,"manifest_sha256":sha256(source/"manifest.json"),"duckdb":duckdb.__version__,"python":platform.python_version(),"platform":platform.platform(),
              "config":config,"repeats":repeats,"warmups_per_case":2,"shuffle_seed":42,
              "scope":"Warm query latency including fetchall, excludes setup/DDL/profile; no OS cache reset; same process/table copies; index build and materialization isolated setup times",
              "materialization_rows":materialized_rows,"materialization_build_ms":build_ms,"index_build_ms":index_build_ms,
              "aggregation":summary,"aggregation_profiles":profiles,"index":index_summary,"index_profiles":index_profiles,"result_schema":result_schema,
              "result":[[a,b,n,str(s)] for a,b,n,s in EXPECTED],"point_result":[[a,b,str(s)] for a,b,s in POINT_EXPECTED],"source_unchanged":True}
    (output/"optimization_evidence.json").write_text(json.dumps(evidence,indent=2,sort_keys=True)+"\n")
    for label,record in {**summary,**index_summary}.items(): print(label,round(record["median_ms"],3),round(record["p95_ms"],3))
    print("materialization rows",materialized_rows)
    return evidence

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--repeats",type=int,default=20)
    a=p.parse_args();run(a.governed_root,a.output,a.repeats)
