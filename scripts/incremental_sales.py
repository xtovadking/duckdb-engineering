"""Version-aware Chapter 5 sales-only delta lab; no approved release mutation."""
import argparse
import csv
import os
import tempfile
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
from pathlib import Path
import shutil

import duckdb

from bootstrap import LOAD_ORDER
from dlt_pipeline import ROOT, TABLES, arrow_tables
import dlt
from sales_release import metrics, publish_sales
from publish_files import sha256

COLS = tuple(TABLES["sales_lines"]["columns"])
FIELDS = ", ".join(COLS)
INITIAL_FENCE = datetime(2026,1,25,tzinfo=timezone.utc)
STREAM = "sales_lines"

def init_workshop(snapshot, workdir):
    snapshot, workdir = snapshot.resolve(), workdir.resolve()
    if not snapshot.is_file() or Path(str(snapshot)+".wal").exists():
        raise ValueError("Use a closed validated Chapter 5.2 snapshot")
    workdir.mkdir(parents=True, exist_ok=True)
    if any(workdir.iterdir()):
        raise ValueError("Use an empty sales delta workshop directory")
    db = workdir / "ingestion.duckdb"
    shutil.copy2(snapshot, db)
    with duckdb.connect(str(db)) as con:
        con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute((ROOT / "sql/01_bootstrap.sql").read_text())
            for name in LOAD_ORDER:
                cols = ", ".join(TABLES[name]["columns"])
                con.execute(f"INSERT INTO staging.{name} ({cols}) SELECT {cols} FROM raw.{name}")
            if metrics(con) != (100000, Decimal("36336360.55")):
                raise ValueError("Workshop requires the fixed 100k source fixture")
            con.execute((ROOT / "sql/05_incremental_sales.sql").read_text())
            con.execute("INSERT INTO edap_meta.ingestion_checkpoint VALUES (?, ?, NULL)", [STREAM, INITIAL_FENCE])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        publish_sales(con, workdir / "sales_releases", "baseline", None, INITIAL_FENCE)
    return db

def land_delta(file, workdir):
    """Append typed source CSV records; duplicate deliveries retained in raw."""
    file, workdir = file.resolve(), workdir.resolve()
    db = workdir / "ingestion.duckdb"
    if not db.is_file():
        raise ValueError("Initialize the delta workshop first")
    with duckdb.connect(str(db), read_only=True) as check:
        if check.sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='edap_meta' AND table_name='ingestion_checkpoint'").fetchall()[0][0] != 1:
            raise ValueError("Not an initialized delta workshop database")
    # Capture the exact delivered bytes before extracting. Content-addressed
    # copies are immutable by convention, under the single writer's control.
    source_dir = workdir / "input_batches"
    source_dir.mkdir(exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".incoming-", dir=source_dir)
    try:
        digest = hashlib.sha256()
        with os.fdopen(fd, "wb") as target, file.open("rb") as source:
            for block in iter(lambda: source.read(1024*1024), b""):
                digest.update(block)
                target.write(block)
        batch_id = digest.hexdigest()
        with open(temporary, encoding="utf-8", newline="") as source:
            if next(csv.reader(source), None) != list(COLS):
                raise ValueError("Delta header differs from retail_v1 sales contract")
        captured = source_dir / (batch_id + ".csv")
        if captured.exists():
            if sha256(captured) != batch_id:
                raise ValueError("Captured input checksum mismatch")
        else:
            os.replace(temporary, captured)
    finally:
        Path(temporary).unlink(missing_ok=True)
    stamp = datetime.now(timezone.utc)
    cols = TABLES["sales_lines"]["columns"]
    spec = "{" + ",".join(f"'{name}':'{kind}'" for name, kind in cols.items()) + "}"
    @dlt.resource(name="sales_delta", write_disposition="append")
    def extract():
        with duckdb.connect(":memory:") as con:
            con.execute("SET TimeZone='UTC'; SET threads=2")
            relation = con.sql(f"SELECT {FIELDS} FROM read_csv(?, header=true, columns={spec}, nullstr='')",
                               params=[str(captured)])
            yield from arrow_tables(relation, batch_id, "files:retail_v1", stamp)
    pipeline = dlt.pipeline(pipeline_name="edap_delta_ingestion",
                            pipelines_dir=str(workdir / "delta_state"),
                            destination=dlt.destinations.duckdb(credentials=str(db)),
                            dataset_name="raw")
    info = pipeline.run(extract(), loader_file_format="parquet")
    info.raise_on_failed_jobs()
    if not info.loads_ids:
        raise RuntimeError("No delta load package completed")
    return batch_id

def prepare_batch(con,batch_id,upper):
    con.execute(f"CREATE TEMP TABLE incoming_unique AS SELECT DISTINCT {FIELDS} FROM raw.sales_delta WHERE batch_id=?", [batch_id])
    if con.sql("SELECT COUNT(*) FROM incoming_unique").fetchall()[0][0] == 0:
        raise ValueError("No landed batch records")
    con.execute("""CREATE TEMP TABLE conflicts AS SELECT order_id,line_number,source_version
        FROM incoming_unique GROUP BY ALL HAVING COUNT(*) > 1""")
    required = " OR ".join(f"i.{c} IS NULL" for c in COLS if c != "customer_id")
    changed = " OR ".join(f"i.{c} IS DISTINCT FROM t.{c}" for c in COLS if c not in ("order_id","line_number","source_version"))
    con.execute(f"""CREATE TEMP TABLE rejected AS
        SELECT {', '.join('i.'+c for c in COLS)},
        CASE
          WHEN {required} THEN 'REQUIRED_VALUE'
          WHEN i.quantity <= 0 OR i.unit_price < 0 OR i.discount_amount < 0
               OR i.discount_amount > i.quantity*i.unit_price OR i.currency <> 'USD'
               OR i.source_version < 1 THEN 'SALES_CONTRACT'
          WHEN i.updated_at >= ? THEN 'OUTSIDE_UPPER_FENCE'
          WHEN p.product_id IS NULL OR st.store_id IS NULL OR
               (i.customer_id IS NOT NULL AND c.customer_id IS NULL) THEN 'MISSING_DIMENSION'
          WHEN d.source_version IS NOT NULL THEN 'CONFLICT_IN_BATCH'
          WHEN t.source_version=i.source_version AND ({changed}) THEN 'CONFLICT_WITH_TARGET'
          ELSE NULL
        END AS reason
        FROM incoming_unique i
        LEFT JOIN staging.products p ON i.product_id=p.product_id
        LEFT JOIN staging.stores st ON i.store_id=st.store_id
        LEFT JOIN staging.customers c ON i.customer_id=c.customer_id
        LEFT JOIN conflicts d ON i.order_id=d.order_id AND i.line_number=d.line_number
                             AND i.source_version=d.source_version
        LEFT JOIN staging.sales_lines t ON i.order_id=t.order_id AND i.line_number=t.line_number
        QUALIFY reason IS NOT NULL AND ROW_NUMBER() OVER (PARTITION BY {', '.join('i.'+c for c in COLS)} ORDER BY reason) = 1""",
        [upper])
    rejected = con.sql("SELECT COUNT(*) FROM rejected").fetchall()[0][0]
    if rejected:
        # Persist diagnostics separately; no merge/checkpoint transaction has started.
        con.execute("""INSERT INTO edap_meta.quarantine (batch_id,row_sha256,reason,payload)
            SELECT ?, sha256(to_json(r)), r.reason, to_json(r)
            FROM rejected r ON CONFLICT DO NOTHING""", [batch_id])
        raise ValueError(f"Quarantined {rejected} distinct payloads; batch rejected")
    con.execute("""CREATE TEMP TABLE merge_candidates AS SELECT * FROM incoming_unique
        QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id,line_number
                                   ORDER BY source_version DESC)=1""")

def apply_batch(workdir, batch_id, upper, failpoint=None):
    if type(upper) is not datetime or upper.utcoffset() is None:
        raise ValueError("Upper fence must be timezone-aware")
    upper = upper.astimezone(timezone.utc)
    root = workdir / "sales_releases"
    db = workdir / "ingestion.duckdb"
    if not db.is_file():
        raise ValueError("Initialize the delta workshop first")
    with duckdb.connect(str(db)) as con:
        con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
        watermark,last = con.execute("SELECT watermark,last_batch_id FROM edap_meta.ingestion_checkpoint WHERE stream=?", [STREAM]).fetchall()[0]
        existing = con.execute("SELECT watermark,published FROM edap_meta.applied_batches WHERE batch_id=?", [batch_id]).fetchall()
        pending = con.sql("SELECT batch_id FROM edap_meta.applied_batches WHERE NOT published").fetchall()
        if existing:
            if existing[0][0] != upper:
                raise ValueError("Retry fence differs from committed batch")
            if existing[0][1]:
                return "UNCHANGED"
            if last != batch_id or pending != [(batch_id,)]:
                raise ValueError("Unexpected pending publication state")
        else:
            if pending:
                raise ValueError("Recover pending publication before processing another batch")
            if upper <= watermark:
                raise ValueError("New batch fence must advance")
            prepare_batch(con,batch_id,upper)
            con.execute("BEGIN TRANSACTION")
            try:
                before_rows,before_net = metrics(con)
                con.execute(f"""CREATE TEMP TABLE expected_changes AS
                    SELECT {', '.join('s.'+c for c in COLS)}
                    FROM merge_candidates s LEFT JOIN staging.sales_lines t
                    ON s.order_id=t.order_id AND s.line_number=t.line_number
                    WHERE t.order_id IS NULL OR s.source_version>t.source_version""")
                inserts,updates,net_delta=con.sql("""SELECT
                    COUNT(*) FILTER(WHERE t.order_id IS NULL),
                    COUNT(*) FILTER(WHERE t.order_id IS NOT NULL),
                    COALESCE(SUM(s.quantity*s.unit_price-s.discount_amount-
                        COALESCE(t.quantity*t.unit_price-t.discount_amount,0)),0)
                    FROM expected_changes s LEFT JOIN staging.sales_lines t
                    ON s.order_id=t.order_id AND s.line_number=t.line_number""").fetchall()[0]
                con.execute((ROOT / "sql/05_merge_sales.sql").read_text())
                rows,net=metrics(con)
                if (rows,net)!=(before_rows+inserts,before_net+net_delta):
                    raise ValueError("Post-merge reconciliation failed")
                diff=con.sql(f"""SELECT COUNT(*) FROM (
                    SELECT {FIELDS} FROM expected_changes
                    EXCEPT ALL SELECT {FIELDS} FROM staging.sales_lines)""").fetchall()[0][0]
                if diff:
                    raise ValueError("Post-merge changed-record mismatch")
                con.execute("INSERT INTO edap_meta.applied_batches VALUES (?,?,?,?,?,?,FALSE)",
                            [batch_id,upper,inserts,updates,rows,net])
                con.execute("UPDATE edap_meta.ingestion_checkpoint SET watermark=?,last_batch_id=? WHERE stream=?", [upper,batch_id,STREAM])
                if failpoint=="before_commit":
                    raise RuntimeError("Injected failure before commit")
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            if failpoint=="after_commit":
                raise RuntimeError("Injected failure after commit")
        # Only the last committed batch may publish; readers keep the prior pointer
        # until the new file and manifest have been checked.
        publish_sales(con,root,"batch-"+batch_id,batch_id,upper,failpoint)
        con.execute("UPDATE edap_meta.applied_batches SET published=TRUE WHERE batch_id=?", [batch_id])
        return "PUBLISHED"

def resume_pending(workdir):
    """Resume publication of an already committed batch without a source reload."""
    db=workdir/"ingestion.duckdb"
    if not db.is_file():
        raise ValueError("Initialize the delta workshop first")
    with duckdb.connect(str(db),read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        pending=con.sql("SELECT batch_id,watermark FROM edap_meta.applied_batches WHERE NOT published").fetchall()
    if not pending:
        return "NO_PENDING"
    if len(pending)!=1:
        raise ValueError("Unexpected multiple pending publications")
    return apply_batch(workdir,*pending[0])

def main():
    p=argparse.ArgumentParser(description=__doc__)
    sp=p.add_subparsers(dest="command",required=True)
    init=sp.add_parser("init")
    init.add_argument("--snapshot",type=Path,default=ROOT/"data/ch05_file_lab/ingestion.duckdb")
    init.add_argument("--workdir",type=Path,default=ROOT/"data/ch05_incremental_lab")
    run=sp.add_parser("run")
    run.add_argument("--input",type=Path,required=True)
    run.add_argument("--upper",type=datetime.fromisoformat,required=True)
    run.add_argument("--workdir",type=Path,default=ROOT/"data/ch05_incremental_lab")
    resume=sp.add_parser("resume")
    resume.add_argument("--workdir",type=Path,default=ROOT/"data/ch05_incremental_lab")
    args=p.parse_args()
    if args.command=="init":
        print(init_workshop(args.snapshot,args.workdir))
    elif args.command=="resume":
        print(resume_pending(args.workdir))
    else:
        batch_id=land_delta(args.input,args.workdir)
        print(batch_id,apply_batch(args.workdir,batch_id,args.upper))
if __name__=="__main__":
    main()
