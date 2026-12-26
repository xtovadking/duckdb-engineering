"""Automated local EDAP initial snapshot + multi-resource incremental batches."""
import argparse
from contextlib import contextmanager
import csv
from datetime import datetime, timezone
from decimal import Decimal
import fcntl
import hashlib
import json
from pathlib import Path
import shutil
import tempfile

import duckdb

from bootstrap import LOAD_ORDER, reconcile
from dlt_pipeline import ROOT, TABLES, arrow_tables, file_relation, run_files
import dlt
from analytics_validation import load_golden, compare, calculate, require_clean, validate_reports
from build_analytics import MODEL_SCRIPTS
from check_ch05_ingestion import verify as verify_initial
from full_release import publish_full, metric_document, CUTOFF
from publish_files import sha256

INITIAL_FENCE=datetime(2026,1,25,tzinfo=timezone.utc)
PIPELINE_NAME="edap_multi_delta"

@contextmanager
def writer_lock(workdir):
    workdir.mkdir(parents=True,exist_ok=True)
    with (workdir/".writer.lock").open("a") as f:
        try:
            fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("Another EDAP pipeline writer owns this workdir") from exc
        try:
            yield
        finally:
            fcntl.flock(f,fcntl.LOCK_UN)

def connect(workdir, read_only=False):
    db=workdir/"ingestion.duckdb"
    if not db.is_file():
        raise ValueError("Initialize the integrated pipeline")
    con=duckdb.connect(str(db),read_only=read_only)
    con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
    return con

def initialize(source, workdir):
    source,workdir=source.resolve(),workdir.resolve()
    with writer_lock(workdir):
        if any(p.name!=".writer.lock" for p in workdir.iterdir()):
            raise ValueError("Initialize in an empty integrated pipeline directory")
        snapshot,_=run_files(source,workdir/"snapshot")
        verify_initial(source,snapshot)
        shutil.copy2(snapshot,workdir/"ingestion.duckdb")
        base_hash=sha256(source/"manifest.json")
        source_manifest=json.loads((source/"manifest.json").read_text())
        golden=load_golden(source)
        with connect(workdir) as con:
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute((ROOT/"sql/01_bootstrap.sql").read_text())
                for table in LOAD_ORDER:
                    fields=", ".join(TABLES[table]["columns"])
                    con.execute(f"INSERT INTO staging.{table} ({fields}) SELECT {fields} FROM raw.{table}")
                reconcile(con,source_manifest)
                for model in MODEL_SCRIPTS:
                    con.execute(model.read_text())
                require_clean(con)
                compare(calculate(con,CUTOFF),golden["metrics"])
                validate_reports(con,source)
                con.execute((ROOT/"sql/05_pipeline_state.sql").read_text())
                con.execute("INSERT INTO edap_meta.pipeline_checkpoint VALUES (1,?,?,NULL)",[base_hash,INITIAL_FENCE])
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            publish_full(con,workdir/"parquet_releases","baseline",None,INITIAL_FENCE,base_hash)
        return "INITIALIZED"

def name_for(table):
    return f"{table}.jsonl" if table=="inventory_movements" else f"{table}.csv"

def delta_manifest(directory):
    path=directory/"delta_manifest.json"
    if not path.is_file() or path.is_symlink():
        raise ValueError("Missing or unsafe delta manifest")
    data=json.loads(path.read_text())
    if set(data)!={"contract_version","upper_exclusive","tables"} or data["contract_version"]!="1.0":
        raise ValueError("Invalid delta manifest contract")
    if not isinstance(data["tables"],dict) or not data["tables"] or not set(data["tables"])<=set(TABLES):
        raise ValueError("Invalid delta resource list")
    upper=datetime.fromisoformat(data["upper_exclusive"])
    if upper.utcoffset() is None:
        raise ValueError("Timezone-aware upper fence required")
    expected={"delta_manifest.json",*(name_for(t) for t in data["tables"])}
    if {p.name for p in directory.iterdir()}!=expected:
        raise ValueError("Delta file set differs from manifest")
    for table,item in data["tables"].items():
        p=directory/name_for(table)
        if set(item)!={"sha256","bytes","rows"} or type(item["rows"]) is not int or item["rows"]<1:
            raise ValueError("Invalid delta file metadata")
        if p.is_symlink() or not p.is_file() or p.stat().st_size!=item["bytes"] or sha256(p)!=item["sha256"]:
            raise ValueError("Delta file checksum mismatch")
    return sha256(path),upper.astimezone(timezone.utc),data["tables"]

def capture(directory,workdir):
    batch,upper,tables=delta_manifest(directory)
    stored=workdir/"batches"/batch
    stored.parent.mkdir(exist_ok=True)
    if not stored.exists():
        temp=Path(tempfile.mkdtemp(prefix=".capture-",dir=stored.parent))
        try:
            for p in directory.iterdir():
                shutil.copy2(p,temp/p.name)
            if delta_manifest(temp)!=(batch,upper,tables):
                raise ValueError("Source changed during capture")
            temp.rename(stored)
        finally:
            shutil.rmtree(temp,ignore_errors=True)
    if delta_manifest(stored)!=(batch,upper,tables):
        raise ValueError("Captured delta checksum mismatch")
    return stored,batch,upper,tables

def preflight(directory,tables):
    # Strict source field set and typed full scan before creating dlt jobs.
    with duckdb.connect(":memory:") as con:
        con.execute("SET TimeZone='UTC'; SET threads=2")
        for name,item in tables.items():
            path=directory/name_for(name)
            columns=list(TABLES[name]["columns"])
            if name=="inventory_movements":
                with path.open(encoding="utf-8") as f:
                    for line in f:
                        if set(json.loads(line))!=set(columns):
                            raise ValueError("JSON field set differs from source contract")
            else:
                with path.open(newline="",encoding="utf-8") as f:
                    if next(csv.reader(f),None)!=columns:
                        raise ValueError("CSV header differs from source contract")
            rows=0
            with file_relation(con,directory,name).to_arrow_reader(batch_size=8192) as reader:
                for batch in reader:
                    rows+=batch.num_rows
            if rows!=item["rows"]:
                raise ValueError("Delta manifest row count mismatch")

def delta_resource(directory, table, batch, stamp):
    def extract():
        with duckdb.connect(":memory:") as con:
            con.execute("SET TimeZone='UTC'; SET threads=2")
            yield from arrow_tables(file_relation(con,directory,table),batch,"files:retail_v1",stamp)
    return dlt.resource(extract,name="delta_"+table,write_disposition="append")

def land(directory,workdir,batch,tables,failpoint=None):
    pipe=dlt.pipeline(pipeline_name=PIPELINE_NAME,pipelines_dir=str(workdir/"delta_state"),
                      destination=dlt.destinations.duckdb(credentials=str(workdir/"ingestion.duckdb")),dataset_name="raw")
    if pipe.has_pending_data:
        # With the single durable landing owner, pending packages belong to
        # this batch. Do not supply new resource data until they are drained.
        info=pipe.run()
    else:
        stamp=datetime.now(timezone.utc)
        resources=[delta_resource(directory,t,batch,stamp) for t in tables]
        if failpoint=="after_extract":
            pipe.extract(resources,loader_file_format="parquet")
            if not pipe.has_pending_data:
                raise RuntimeError("Expected persisted dlt extraction")
            raise RuntimeError("Injected interruption after dlt extract")
        info=pipe.run(resources,loader_file_format="parquet")
    info.raise_on_failed_jobs()
    if pipe.has_pending_data or not info.loads_ids:
        raise RuntimeError("No completed delta load or unresolved pending packages")
    # Verify the complete landed business payload set before staging.
    with duckdb.connect(":memory:") as con:
        quoted=str((workdir/"ingestion.duckdb").resolve()).replace("'", "''")
        con.execute(f"ATTACH '{quoted}' AS candidate (READ_ONLY)")
        con.execute("SET TimeZone='UTC'")
        for table in tables:
            fields=", ".join(TABLES[table]["columns"])
            file_relation(con,directory,table).create_view("delta_input")
            expected=[(k,v.replace("TIMESTAMPTZ","TIMESTAMP WITH TIME ZONE")) for k,v in TABLES[table]["columns"].items()]
            landed=[(r[0],r[1]) for r in con.sql(f"DESCRIBE SELECT {fields} FROM candidate.raw.delta_{table}").fetchall()]
            if landed!=expected:
                raise ValueError(f"Landed type mismatch for {table}")
            if con.execute(f"SELECT COUNT(*) FROM candidate.raw.delta_{table} WHERE batch_id=? AND (source_id IS DISTINCT FROM 'files:retail_v1' OR ingested_at IS NULL)",[batch]).fetchall()[0][0]:
                raise ValueError("Missing delta source metadata")
            diff=con.execute(f"""SELECT COUNT(*) FROM (
                (SELECT DISTINCT {fields} FROM delta_input
                 EXCEPT SELECT DISTINCT {fields} FROM candidate.raw.delta_{table} WHERE batch_id=?)
                UNION ALL
                (SELECT DISTINCT {fields} FROM candidate.raw.delta_{table} WHERE batch_id=?
                 EXCEPT SELECT DISTINCT {fields} FROM delta_input)
            )""",[batch,batch]).fetchall()[0][0]
            con.execute("DROP VIEW delta_input")
            if diff:
                raise ValueError("Landed payload set mismatch")

def checkpoint(con):
    return con.sql("SELECT base_manifest_sha256,watermark,last_batch_id FROM edap_meta.pipeline_checkpoint WHERE singleton=1").fetchall()[0]

def event(workdir,batch,phase,exc):
    with connect(workdir) as con:
        con.execute("INSERT INTO edap_meta.pipeline_events(batch_id,phase,error_class) VALUES (?,?,?)",[batch,phase,type(exc).__name__])

def prepare(con,batch,upper,tables):
    total_rejects=0
    for table in LOAD_ORDER:
        if table not in tables:
            continue
        d=TABLES[table]; cols=list(d["columns"]); keys=d["key"]; fields=", ".join(cols)
        incoming="incoming_"+table; conflicts="conflicts_"+table; rejects="rejected_"+table; winners="winner_"+table
        key_fields=", ".join(keys); join=" AND ".join(f"i.{k}=t.{k}" for k in keys)
        cjoin=" AND ".join(f"i.{k}=c.{k}" for k in keys)
        changes=" OR ".join(f"i.{k} IS DISTINCT FROM t.{k}" for k in cols if k not in keys+["source_version"])
        required=" OR ".join(f"i.{k} IS NULL" for k in cols if k not in d["nullable"])
        rules="i.source_version<1"
        if table=="sales_lines":
            rules+=" OR i.quantity<=0 OR i.unit_price<0 OR i.discount_amount<0 OR i.discount_amount>i.quantity*i.unit_price OR i.currency<>'USD'"
        if table=="inventory_movements":
            rules+=" OR i.quantity_delta=0"
        missing=[]
        for field,reference in d.get("foreign_keys",{}).items():
            parent,key=reference.split(".")
            parent_keys=f"SELECT {key} FROM staging.{parent}"
            if parent in tables:
                parent_keys+=f" UNION SELECT {key} FROM winner_{parent}"
            missing.append(f"(i.{field} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM ({parent_keys}) p WHERE p.{key}=i.{field}))")
        refcheck=" OR ".join(missing) or "FALSE"
        # DuckDB 2.0.1 rewrites indexed FK updates; changing a referenced
        # product's supplier in place can fail. Do not loosen constraints.
        product_reassignment=("WHEN t.source_version<i.source_version AND "
                              "i.supplier_id IS DISTINCT FROM t.supplier_id "
                              "THEN 'PRODUCT_SUPPLIER_REASSIGNMENT_REQUIRES_REBUILD'"
                              if table=="products" else "")
        con.execute(f"CREATE TEMP TABLE {incoming} AS SELECT DISTINCT {fields} FROM raw.delta_{table} WHERE batch_id=?",[batch])
        con.execute(f"CREATE TEMP TABLE {conflicts} AS SELECT {key_fields},source_version FROM {incoming} GROUP BY ALL HAVING COUNT(*)>1")
        con.execute(f"""CREATE TEMP TABLE {rejects} AS
          SELECT * FROM (SELECT {', '.join('i.'+c for c in cols)}, CASE
              WHEN {required} THEN 'REQUIRED_VALUE'
              WHEN {rules} THEN 'SOURCE_CONTRACT'
              WHEN i.updated_at>=? THEN 'OUTSIDE_UPPER_FENCE'
              WHEN {refcheck} THEN 'MISSING_DIMENSION'
              WHEN c.source_version IS NOT NULL THEN 'CONFLICT_IN_BATCH'
              WHEN i.source_version=t.source_version AND ({changes}) THEN 'CONFLICT_WITH_TARGET'
              {product_reassignment}
              ELSE NULL END AS reason
          FROM {incoming} i
          LEFT JOIN {conflicts} c ON {cjoin} AND i.source_version=c.source_version
          LEFT JOIN staging.{table} t ON {join}
          ) AS checked WHERE reason IS NOT NULL""",[upper])
        n=con.sql(f"SELECT COUNT(*) FROM {rejects}").fetchall()[0][0]
        total_rejects+=n
        if n:
            con.execute(f"""INSERT INTO edap_meta.pipeline_quarantine (batch_id,resource,row_sha256,reason,payload)
              SELECT ?,?,sha256(to_json(r)),reason,to_json(r) FROM {rejects} r ON CONFLICT DO NOTHING""",[batch,table])
        # Invalid parent candidates cannot form usable parent keys; a nonempty
        # quarantine fails the whole batch before any staging mutation.
        con.execute(f"""CREATE TEMP TABLE {winners} AS
          SELECT * FROM ({'SELECT '+fields+' FROM '+incoming+' EXCEPT SELECT '+fields+' FROM '+rejects})
          QUALIFY ROW_NUMBER() OVER(PARTITION BY {key_fields} ORDER BY source_version DESC)=1""")
    return total_rejects

def merge_resources(con,tables):
    inserted=updated=0
    for table in LOAD_ORDER:
        if table not in tables:
            continue
        cols=list(TABLES[table]["columns"]); keys=TABLES[table]["key"]; fields=", ".join(cols)
        join=" AND ".join(f"s.{k}=t.{k}" for k in keys)
        nonkeys=[c for c in cols if c not in keys]
        if table=="products":
            # Existing product supplier_id is proven unchanged by prepare;
            # avoid rewriting the indexed foreign key on a referenced row.
            nonkeys.remove("supplier_id")
        first=keys[0]
        changes="changes_"+table
        con.execute(f"""CREATE TEMP TABLE {changes} AS SELECT {', '.join('s.'+c for c in cols)}
          FROM winner_{table} s LEFT JOIN staging.{table} t ON {join}
          WHERE t.{first} IS NULL OR s.source_version>t.source_version""")
        ins,upd=con.sql(f"""SELECT COUNT(*) FILTER(WHERE t.{first} IS NULL),COUNT(*) FILTER(WHERE t.{first} IS NOT NULL)
          FROM {changes} s LEFT JOIN staging.{table} t ON {join}""").fetchall()[0]
        before=con.sql(f"SELECT COUNT(*) FROM staging.{table}").fetchall()[0][0]
        con.execute(f"""MERGE INTO staging.{table} t USING winner_{table} s ON {join}
          WHEN MATCHED AND s.source_version>t.source_version THEN UPDATE SET {', '.join(c+'=s.'+c for c in nonkeys)}
          WHEN NOT MATCHED THEN INSERT ({fields}) VALUES ({', '.join('s.'+c for c in cols)})""")
        if con.sql(f"SELECT COUNT(*) FROM staging.{table}").fetchall()[0][0]!=before+ins:
            raise ValueError(f"Count reconciliation failed for {table}")
        if con.sql(f"SELECT COUNT(*) FROM (SELECT {fields} FROM {changes} EXCEPT ALL SELECT {fields} FROM staging.{table})").fetchall()[0][0]:
            raise ValueError(f"Changed-row reconciliation failed for {table}")
        inserted+=ins; updated+=upd
    return inserted,updated

def validate_analytics(con):
    require_clean(con)
    # Independently reconcile the derived sales/inventory aggregates against staging.
    s=con.sql("""SELECT COUNT(*),SUM(quantity*unit_price),SUM(quantity*unit_price-discount_amount),
        SUM(quantity),COUNT(DISTINCT order_id),COUNT(*) FILTER(WHERE customer_id IS NULL) FROM staging.sales_lines""").fetchall()[0]
    i=con.sql("SELECT COUNT(*),SUM(quantity_delta) FROM staging.inventory_movements").fetchall()[0]
    m=calculate(con,CUTOFF)
    if s!=(m["sales_line_count"],m["gross_sales"],m["net_sales"],m["units_sold"],m["order_count"],m["unidentified_sales_lines"]) or i!=(m["inventory_movement_count"],m["inventory_on_hand"]):
        raise ValueError("Analytical metric reconciliation failed")

def finish_publication(con,workdir,batch,upper,failpoint=None):
    base,fence,last=checkpoint(con)
    if last!=batch or fence!=upper:
        raise ValueError("Pending batch does not identify current committed state")
    pointer=publish_full(con,workdir/"parquet_releases","batch-"+batch,batch,upper,base,failpoint)
    con.execute("UPDATE edap_meta.pipeline_batches SET status='published' WHERE batch_id=?",[batch])
    return {"batch_id":batch,"status":"PUBLISHED",**pointer}

def process_captured(directory,workdir,batch,upper,tables,failpoint=None):
    with connect(workdir) as con:
        base,fence,last=checkpoint(con)
        rows=con.execute("SELECT watermark,status FROM edap_meta.pipeline_batches WHERE batch_id=?",[batch]).fetchall()
        busy=con.sql("SELECT batch_id FROM edap_meta.pipeline_batches WHERE status IN ('landing','landed','committed')").fetchall()
        if rows:
            if rows[0][0]!=upper:
                raise ValueError("Batch fence mismatch")
            status=rows[0][1]
            if status=="published":
                return {"batch_id":batch,"status":"UNCHANGED"}
            if status=="rejected":
                raise ValueError("Previously rejected batch; supply corrected content")
            if busy!=[(batch,)]:
                raise ValueError("Unexpected pending batch state")
            if status=="committed":
                return finish_publication(con,workdir,batch,upper,failpoint)
        else:
            if busy:
                raise ValueError("Resume pending batch before starting another")
            if upper<=fence:
                raise ValueError("New batch fence must advance")
            con.execute("INSERT INTO edap_meta.pipeline_batches(batch_id,watermark,status) VALUES (?,?,'landing')",[batch,upper])
            status="landing"
    if status=="landing":
        try:
            preflight(directory,tables)
        except Exception as exc:
            with connect(workdir) as con:
                con.execute("UPDATE edap_meta.pipeline_batches SET status='rejected' WHERE batch_id=?",[batch])
            event(workdir,batch,"preflight",exc)
            raise
        try:
            land(directory,workdir,batch,tables,failpoint)
            if failpoint=="after_landing":
                raise RuntimeError("Injected interruption after dlt landing")
        except Exception as exc:
            event(workdir,batch,"landing",exc)
            raise
        with connect(workdir) as con:
            con.execute("UPDATE edap_meta.pipeline_batches SET status='landed' WHERE batch_id=?",[batch])
    try:
        with connect(workdir) as con:
            rejected=prepare(con,batch,upper,tables)
            if rejected:
                con.execute("UPDATE edap_meta.pipeline_batches SET status='rejected' WHERE batch_id=?",[batch])
                raise ValueError(f"Quarantined {rejected} distinct resource payloads")
            con.execute("BEGIN TRANSACTION")
            try:
                inserted,updated=merge_resources(con,tables)
                validate_analytics(con)
                con.execute("""UPDATE edap_meta.pipeline_batches SET status='committed',inserted_rows=?,updated_rows=?,metrics=? WHERE batch_id=?""",
                            [inserted,updated,json.dumps(metric_document(con)),batch])
                con.execute("UPDATE edap_meta.pipeline_checkpoint SET watermark=?,last_batch_id=? WHERE singleton=1",[upper,batch])
                if failpoint=="before_commit":
                    raise RuntimeError("Injected failure before multi-resource commit")
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            if failpoint=="after_commit":
                raise RuntimeError("Injected failure after multi-resource commit")
            return finish_publication(con,workdir,batch,upper,failpoint)
    except Exception as exc:
        event(workdir,batch,"apply_or_publish",exc)
        raise

def run_batch(directory,workdir,failpoint=None):
    if not (workdir/"ingestion.duckdb").is_file():
        raise ValueError("Initialize the integrated pipeline")
    with writer_lock(workdir):
        stored,batch,upper,tables=capture(directory.resolve(),workdir)
        return process_captured(stored,workdir,batch,upper,tables,failpoint)

def resume(workdir,failpoint=None):
    if not (workdir/"ingestion.duckdb").is_file():
        raise ValueError("Initialize the integrated pipeline")
    with writer_lock(workdir):
        with connect(workdir,True) as con:
            pending=con.sql("SELECT batch_id,status,watermark FROM edap_meta.pipeline_batches WHERE status IN ('landing','landed','committed')").fetchall()
        if not pending:
            return {"status":"NO_PENDING"}
        if len(pending)!=1:
            raise ValueError("Unexpected pending batch count")
        batch,status,upper=pending[0]
        if status=="committed":
            with connect(workdir) as con:
                return finish_publication(con,workdir,batch,upper,failpoint)
        stored=workdir/"batches"/batch
        if delta_manifest(stored)[:2]!=(batch,upper):
            raise ValueError("Captured batch identity mismatch")
        _,_,tables=delta_manifest(stored)
        return process_captured(stored,workdir,batch,upper,tables,failpoint)

def status(workdir):
    with connect(workdir,True) as con:
        _,fence,last=checkpoint(con)
        batch_rows=con.sql("SELECT batch_id,status,inserted_rows,updated_rows FROM edap_meta.pipeline_batches ORDER BY watermark,batch_id").fetchall()
        errors=con.sql("SELECT batch_id,phase,error_class FROM edap_meta.pipeline_events ORDER BY recorded_at").fetchall()
        q=con.sql("SELECT resource,reason,COUNT(*) FROM edap_meta.pipeline_quarantine GROUP BY ALL ORDER BY resource,reason").fetchall()
    pointer=json.loads((workdir/"parquet_releases/CURRENT.json").read_text())
    return {"committed_fence":fence.isoformat(),"last_batch_id":last,"serving_release":pointer["release_id"],
            "batches":[dict(zip(("batch_id","status","inserted_rows","updated_rows"),r)) for r in batch_rows],
            "events":[dict(zip(("batch_id","phase","error_class"),r)) for r in errors],
            "quarantine":[dict(zip(("resource","reason","count"),r)) for r in q]}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    sp=p.add_subparsers(dest="command",required=True)
    for cmd in ("init","run","resume","status"):
        sub=sp.add_parser(cmd)
        sub.add_argument("--workdir",type=Path,default=ROOT/"data/ch05_pipeline")
        if cmd=="init":
            sub.add_argument("--input",type=Path,default=ROOT/"data/raw")
        if cmd=="run":
            sub.add_argument("--input",type=Path,required=True)
    a=p.parse_args()
    if a.command=="init":
        result={"status":initialize(a.input,a.workdir)}
    elif a.command=="run":
        result=run_batch(a.input,a.workdir)
    elif a.command=="resume":
        result=resume(a.workdir)
    else:
        result=status(a.workdir)
    print(json.dumps(result,indent=2))
if __name__=="__main__":
    main()
