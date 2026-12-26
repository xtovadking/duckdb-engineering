"""Fixed-fixture end-to-end file pipeline, local writer and recovery acceptance."""
import argparse
from datetime import date
from decimal import Decimal
import os
from pathlib import Path
import subprocess
import sys
import tempfile

os.environ["RUNTIME__DLTHUB_TELEMETRY"]="false"
os.environ["POLARS_MAX_THREADS"]="2"
NETWORK_ATTEMPTS=[]
def offline(event,args):
    if event in ("socket.connect","socket.getaddrinfo"):
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError("Offline validation forbids network access")
sys.addaudithook(offline)

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/"scripts"),str(ROOT/"fixtures")]
import duckdb
import dlt
from ch05_integrated_batches import make_batches
from run_pipeline import initialize,run_batch,resume,status,connect,writer_lock,delta_manifest
from full_release import metric_document
from publish_files import read_current,sha256
from query_parquet_release import query
from transforms import build_report
from dlt_pipeline import TABLES

def rejects(error,action,text):
    try:
        action()
    except error as exc:
        assert text.lower() in str(exc).lower(),str(exc)
        return
    raise AssertionError(f"Expected {error.__name__}")

def serving(work):
    release,manifest=read_current(work/"parquet_releases")
    return release.name,manifest["metrics"],sha256(release/"manifest.json")

def batch_status(work,batch):
    return next(r for r in status(work)["batches"] if r["batch_id"]==batch)

def staged(work):
    with connect(work,True) as con:
        return metric_document(con)

def assert_stage_exact(work,first,second):
    # Independent expected set selects deliberately specified fixture revisions,
    # not the pipeline's generic deduplication or winner algorithm.
    conditions={
        "suppliers":("supplier_id IN ('SUP001','SUP006') AND (supplier_id='SUP006' OR source_version=2)",None),
        "products":("product_id IN ('P001','P021') AND (product_id='P021' OR source_version=2)",None),
        "stores":("store_id='S01' AND source_version=2",None),
        "customers":("customer_id='C0001' AND source_version=2",None),
        "sales_lines":("(order_id='O000000001' AND line_number=1 AND source_version=2) OR order_id='O000033335'",
                       "order_id='O000000001' AND line_number=2 AND source_version=2"),
        "inventory_movements":("movement_id='M0000000001' AND source_version=2",
                               "movement_id='M0000100323' AND source_version=2"),
    }
    with connect(work,True) as con:
        for table,(one,two) in conditions.items():
            cols=", ".join(TABLES[table]["columns"])
            match=" AND ".join("b."+k+"=c."+k for k in TABLES[table]["key"])
            replacements=f"SELECT DISTINCT {cols} FROM raw.delta_{table} WHERE batch_id=? AND ({one})"
            params=[first]
            if two:
                replacements+=f" UNION ALL SELECT DISTINCT {cols} FROM raw.delta_{table} WHERE batch_id=? AND ({two})"
                params.append(second)
            diff=con.execute(f"""WITH changed AS ({replacements}),
                expected AS (SELECT {cols} FROM raw.{table} b
                  WHERE NOT EXISTS (SELECT 1 FROM changed c WHERE {match})
                  UNION ALL SELECT {cols} FROM changed)
                SELECT COUNT(*) FROM (
                  (SELECT {cols} FROM expected EXCEPT ALL SELECT {cols} FROM staging.{table})
                  UNION ALL
                  (SELECT {cols} FROM staging.{table} EXCEPT ALL SELECT {cols} FROM expected)
                )""",params).fetchall()[0][0]
            assert diff==0,(table,diff)
            keys=", ".join(TABLES[table]["key"])
            assert con.sql(f"SELECT COUNT(*) FROM (SELECT {keys} FROM staging.{table} GROUP BY ALL HAVING COUNT(*)>1)").fetchall()[0][0]==0
            print("PASS independent exact row-set and key parity",table)

def run(raw,work):
    assert dlt.config.get("runtime.dlthub_telemetry",bool) is False
    old_hash=sha256(raw/"manifest.json")
    work.mkdir(parents=True,exist_ok=True)
    first,bad,second,drift,typed=make_batches(raw,work/"input")
    b1,_,_=delta_manifest(first); bad_id,_,_=delta_manifest(bad); b2,_,_=delta_manifest(second)
    drift_id,_,_=delta_manifest(drift); typed_id,_,_=delta_manifest(typed)
    pipeline=work/"pipeline"
    assert initialize(raw,pipeline)=="INITIALIZED"
    baseline=serving(pipeline)
    assert query(pipeline/"parquet_releases")==(100000,Decimal("38247798.63"),Decimal("36336360.55"),300294,33334,21706)
    # Competing CLI process is refused before opening the database.
    code="from run_pipeline import writer_lock; from pathlib import Path; import sys\nwith writer_lock(Path(sys.argv[1])): print('UNEXPECTED')"
    with writer_lock(pipeline):
        child=subprocess.run([sys.executable,"-c",code,str(pipeline)],cwd=ROOT/"scripts",capture_output=True,text=True)
        assert child.returncode!=0 and "Another EDAP pipeline writer owns" in child.stderr,child.stderr
    print("PASS concurrent cooperative writer refused by local flock")
    rejects(RuntimeError,lambda: run_batch(first,pipeline,"after_extract"),"after dlt extract")
    assert batch_status(pipeline,b1)["status"]=="landing"
    assert serving(pipeline)==baseline and staged(pipeline)==baseline[1]
    pending=dlt.attach("edap_multi_delta",pipelines_dir=str(pipeline/"delta_state"))
    assert pending.has_pending_data
    rejects(RuntimeError,lambda: resume(pipeline,"after_landing"),"after dlt landing")
    print("PASS persisted dlt extract drained on resume without accepting a new batch")
    assert batch_status(pipeline,b1)["status"]=="landing"
    assert serving(pipeline)==baseline and staged(pipeline)==baseline[1]
    assert resume(pipeline)["status"]=="PUBLISHED"
    first_release=serving(pipeline)
    assert query(pipeline/"parquet_releases")==(100001,Decimal("38247838.63"),Decimal("36336399.55"),300296,33335,21714)
    assert batch_status(pipeline,b1)["inserted_rows"]==4 and batch_status(pipeline,b1)["updated_rows"]==6
    with connect(pipeline,True) as con:
        assert con.execute("SELECT COUNT(*) FROM raw.delta_sales_lines WHERE batch_id=?",[b1]).fetchall()==[(10,)]
    assert run_batch(first,pipeline)["status"]=="UNCHANGED" and serving(pipeline)==first_release
    print("PASS full bootstrap and restart after dlt landing, six resources, 4 inserted/6 updated, replay unchanged")
    rejects(ValueError,lambda: run_batch(bad,pipeline),"Quarantined 3")
    assert batch_status(pipeline,bad_id)["status"]=="rejected"
    assert serving(pipeline)==first_release and staged(pipeline)==first_release[1]
    q={(r["resource"],r["reason"]):r["count"] for r in status(pipeline)["quarantine"]}
    assert q=={("sales_lines","CONFLICT_WITH_TARGET"):1,("inventory_movements","SOURCE_CONTRACT"):1,
               ("products","PRODUCT_SUPPLIER_REASSIGNMENT_REQUIRES_REBUILD"):1},q
    rejects(ValueError,lambda: run_batch(bad,pipeline),"Previously rejected")
    assert len(status(pipeline)["quarantine"])==3
    print("PASS rejected invalid cross-resource batch, all staging held, quarantine reasons",q)
    rejects(RuntimeError,lambda: run_batch(second,pipeline,"before_commit"),"before multi-resource commit")
    assert serving(pipeline)==first_release and staged(pipeline)==first_release[1]
    assert batch_status(pipeline,b2)["status"]=="landed"
    rejects(RuntimeError,lambda: resume(pipeline,"after_commit"),"after multi-resource commit")
    assert serving(pipeline)==first_release
    assert batch_status(pipeline,b2)["status"]=="committed"
    assert staged(pipeline)["net_sales"]=="36336397.55" and staged(pipeline)["inventory_on_hand"]==21713
    rejects(ValueError,lambda: run_batch(drift,pipeline),"Resume pending")
    rejects(RuntimeError,lambda: resume(pipeline,"after_rename"),"after full release rename")
    assert serving(pipeline)==first_release
    rejects(RuntimeError,lambda: resume(pipeline,"after_pointer"),"after full pointer replacement")
    assert batch_status(pipeline,b2)["status"]=="committed"
    assert resume(pipeline)["status"]=="PUBLISHED"
    final=serving(pipeline)
    assert resume(pipeline)["status"]=="NO_PENDING"
    assert run_batch(first,pipeline)["status"]=="UNCHANGED" and serving(pipeline)==final
    assert query(pipeline/"parquet_releases")==(100001,Decimal("38247838.63"),Decimal("36336397.55"),300296,33335,21713)
    assert batch_status(pipeline,b2)["inserted_rows"]==0 and batch_status(pipeline,b2)["updated_rows"]==2
    print("PASS multi-resource rollback, post-commit/rename/pointer recovery and older replay")
    rejects(ValueError,lambda: run_batch(drift,pipeline),"CSV header differs")
    assert batch_status(pipeline,drift_id)["status"]=="rejected"
    rejects(duckdb.Error,lambda: run_batch(typed,pipeline),"not_an_integer")
    assert batch_status(pipeline,typed_id)["status"]=="rejected"
    assert serving(pipeline)==final and staged(pipeline)==final[1]
    print("PASS schema drift and typed parse rejection before dlt, checkpoint/pointer unchanged")
    assert_stage_exact(pipeline,b1,b2)
    for engine in ("duckdb","polars"):
        report=build_report("S01",date(2026,1,10),date(2026,1,12),root=pipeline/"parquet_releases",engine=engine)
        assert report["store_window"]["sales_lines"]==2206
        assert report["store_window"]["net_sales"]==Decimal("789664.51")
        assert report["full_release"]["rows"]==100001
        assert report["full_release"]["net_sales"]==Decimal("36336397.55")
        assert report["full_release"]["unidentified_sales_lines"]==10003
    print("PASS Chapter 4 existing Arrow/Polars reader compatibility after incremental release")
    assert sha256(raw/"manifest.json")==old_hash
    assert not NETWORK_ATTEMPTS,NETWORK_ATTEMPTS
    print("PASS Chapter 5 integrated pipeline, telemetry disabled and no Python network attempts")
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input",type=Path,default=ROOT/"data/raw")
    p.add_argument("--workdir",type=Path)
    a=p.parse_args()
    if a.workdir:
        if a.workdir.exists() and any(a.workdir.iterdir()):
            raise ValueError("Use an empty acceptance workdir")
        run(a.input.resolve(),a.workdir.resolve())
    else:
        with tempfile.TemporaryDirectory(prefix="edap-integrated-") as tmp:
            run(a.input.resolve(),Path(tmp))
