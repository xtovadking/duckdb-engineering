"""Fixed-fixture sales delta, quarantine, checkpoint and local pointer tests."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import sys
import tempfile
import os

# Local-only validation: disable dlt telemetry before imports, reject any
# Python network connection or DNS lookup, and assert no attempts occurred.
os.environ["RUNTIME__DLTHUB_TELEMETRY"] = "false"
NETWORK_ATTEMPTS = []
def local_only(event, args):
    if event in ("socket.connect", "socket.getaddrinfo"):
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError("Offline validation forbids network access")
sys.addaudithook(local_only)

import duckdb

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
sys.path.insert(0,str(ROOT/"fixtures"))
from ch05_deltas import make_batches
from incremental_sales import init_workshop, land_delta, apply_batch, resume_pending, INITIAL_FENCE
from sales_release import metrics, read_sales_pointer
from publish_files import sha256

FENCE1=datetime(2026,1,26,tzinfo=timezone.utc)
FENCE2=datetime(2026,1,27,tzinfo=timezone.utc)

def rejects(error,action,match):
    try:
        action()
    except error as exc:
        assert match in str(exc),str(exc)
        return
    raise AssertionError(f"Expected {error.__name__}")

def state(work):
    with duckdb.connect(str(work/"ingestion.duckdb"),read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        result=metrics(con)
        checkpoint=con.sql("SELECT watermark,last_batch_id FROM edap_meta.ingestion_checkpoint WHERE stream='sales_lines'").fetchall()[0]
        pending=con.sql("SELECT batch_id FROM edap_meta.applied_batches WHERE NOT published").fetchall()
        ledger=con.sql("SELECT COUNT(*) FROM edap_meta.applied_batches").fetchall()[0][0]
    manifest,file=read_sales_pointer(work/"sales_releases")
    with duckdb.connect(":memory:") as con:
        observed=con.execute("SELECT COUNT(*),SUM(quantity*unit_price-discount_amount) FROM read_parquet(?)",[str(file)]).fetchall()[0]
        assert observed==(manifest["rows"],Decimal(manifest["net_sales"]))
    return result,checkpoint,pending,ledger,manifest["release_id"],observed

def run(snapshot):
    import dlt
    assert dlt.config.get("runtime.dlthub_telemetry",bool) is False
    original_hash=sha256(snapshot)
    with tempfile.TemporaryDirectory(prefix="edap-sales-delta-") as tmp:
        root=Path(tmp)
        work=root/"work"
        init_workshop(snapshot,work)
        good,bad,second=make_batches(snapshot,root/"deltas")
        baseline=state(work)
        wrong=root/"wrong_header.csv"
        wrong.write_text("line_number,order_id\n1,O1\n")
        rejects(ValueError,lambda: land_delta(wrong,work),"Delta header")
        print("PASS incompatible input header rejected before dlt load")
        assert baseline==((100000,Decimal("36336360.55")),(INITIAL_FENCE,None),[],0,"baseline",(100000,Decimal("36336360.55")))
        batch1=land_delta(good,work)
        assert apply_batch(work,batch1,FENCE1)=="PUBLISHED"
        one=state(work)
        assert one==((100001,Decimal("36336399.55")),(FENCE1,batch1),[],1,"batch-"+batch1,(100001,Decimal("36336399.55")))
        assert land_delta(good,work)==batch1
        assert apply_batch(work,batch1,FENCE1)=="UNCHANGED" and state(work)==one
        with duckdb.connect(str(work/"ingestion.duckdb"),read_only=True) as con:
            assert con.execute("SELECT COUNT(*) FROM raw.sales_delta WHERE batch_id=?",[batch1]).fetchall()==[(10,)]
            assert con.execute("SELECT inserted_rows,updated_rows FROM edap_meta.applied_batches WHERE batch_id=?",[batch1]).fetchall()==[(1,1)]
            assert con.sql("SELECT source_version,discount_amount FROM staging.sales_lines WHERE order_id='O000000001' AND line_number=1").fetchall()==[(2,Decimal("10.14"))]
            assert con.sql("SELECT COUNT(*) FROM staging.sales_lines WHERE order_id='O000033335' AND updated_at < TIMESTAMPTZ '2026-01-25 00:00:00+00'").fetchall()==[(1,)]
        print("PASS append replay: 10 raw deliveries, one inserted and one updated, exact net",one[0][1])
        rejects(ValueError,lambda: apply_batch(work,batch1,FENCE2),"Retry fence")
        batch_bad=land_delta(bad,work)
        rejects(ValueError,lambda: apply_batch(work,batch_bad,FENCE2),"Quarantined 7")
        assert state(work)==one
        assert land_delta(bad,work)==batch_bad
        rejects(ValueError,lambda: apply_batch(work,batch_bad,FENCE2),"Quarantined 7")
        with duckdb.connect(str(work/"ingestion.duckdb"),read_only=True) as con:
            counts=dict(con.execute("SELECT reason,COUNT(*) FROM edap_meta.quarantine WHERE batch_id=? GROUP BY reason",[batch_bad]).fetchall())
            assert counts=={"SALES_CONTRACT":1,"MISSING_DIMENSION":1,"CONFLICT_WITH_TARGET":1,
                            "CONFLICT_IN_BATCH":2,"REQUIRED_VALUE":1,"OUTSIDE_UPPER_FENCE":1}, counts
        assert state(work)==one
        print("PASS 7 distinct quarantined payloads, retry no duplicate quarantine",counts)
        batch2=land_delta(second,work)
        rejects(RuntimeError,lambda: apply_batch(work,batch2,FENCE2,"before_commit"),"before commit")
        assert state(work)==one
        print("PASS pre-commit rollback preserves prior staging/checkpoint/pointer")
        rejects(RuntimeError,lambda: apply_batch(work,batch2,FENCE2,"after_commit"),"after commit")
        committed=state(work)
        assert committed==((100001,Decimal("36336397.55")),(FENCE2,batch2),[(batch2,)],2,"batch-"+batch1,(100001,Decimal("36336399.55")))
        rejects(ValueError,lambda: apply_batch(work,"another-batch",FENCE2),"Recover pending")
        rejects(RuntimeError,lambda: apply_batch(work,batch2,FENCE2,"after_rename"),"after candidate rename")
        assert state(work)==committed
        unpublished=work/"sales_releases"/("batch-"+batch2)
        assert (unpublished/"manifest.json").is_file()
        # Corrupt only the unpublished candidate; reject it without touching the active release.
        with (unpublished/"sales_lines.parquet").open("ab") as f:
            f.write(b"corruption-test")
        rejects(ValueError,lambda: resume_pending(work),"integrity failure")
        assert state(work)==committed
        unpublished.rename(work/"rejected_candidate")
        print("PASS corrupt unreferenced candidate rejected; isolated before rebuilding")
        rejects(RuntimeError,lambda: apply_batch(work,batch2,FENCE2,"after_pointer"),"after pointer replacement")
        after_pointer=state(work)
        assert after_pointer==((100001,Decimal("36336397.55")),(FENCE2,batch2),[(batch2,)],2,"batch-"+batch2,(100001,Decimal("36336397.55")))
        assert resume_pending(work)=="PUBLISHED"
        final=state(work)
        assert final==((100001,Decimal("36336397.55")),(FENCE2,batch2),[],2,"batch-"+batch2,(100001,Decimal("36336397.55")))
        assert apply_batch(work,batch2,FENCE2)=="UNCHANGED"
        assert resume_pending(work)=="NO_PENDING"
        assert apply_batch(work,batch1,FENCE1)=="UNCHANGED"
        assert state(work)==final
        with duckdb.connect(str(work/"ingestion.duckdb"),read_only=True) as con:
            assert con.execute("SELECT inserted_rows,updated_rows FROM edap_meta.applied_batches WHERE batch_id=?",[batch2]).fetchall()==[(0,1)]
            assert con.sql("SELECT COUNT(*),COUNT(DISTINCT (order_id,line_number)) FROM staging.sales_lines").fetchall()==[(100001,100001)]
            # Independent fixed-fixture expected set: replace only both first-order
            # lines with the known v2 payloads and insert the explicit late key.
            from incremental_sales import FIELDS
            differences=con.execute(f"""WITH expected AS (
              SELECT {FIELDS} FROM raw.sales_lines
              WHERE NOT (order_id='O000000001' AND line_number IN (1,2))
              UNION ALL
              SELECT DISTINCT {FIELDS} FROM raw.sales_delta
              WHERE batch_id=? AND ((order_id='O000000001' AND line_number=1 AND source_version=2)
                                 OR order_id='O000033335')
              UNION ALL
              SELECT DISTINCT {FIELDS} FROM raw.sales_delta
              WHERE batch_id=? AND order_id='O000000001' AND line_number=2 AND source_version=2
            )
            SELECT COUNT(*) FROM (
              (SELECT {FIELDS} FROM expected EXCEPT ALL SELECT {FIELDS} FROM staging.sales_lines)
              UNION ALL
              (SELECT {FIELDS} FROM staging.sales_lines EXCEPT ALL SELECT {FIELDS} FROM expected)
            )""",[batch1,batch2]).fetchall()[0][0]
            assert differences==0
            print("PASS exact final stage parity versus independent fixed-fixture expected multiset")
            assert con.sql("SELECT source_version,discount_amount FROM staging.sales_lines WHERE order_id='O000000001' AND line_number=1").fetchall()==[(2,Decimal("10.14"))]
        print("PASS post-commit/rename/pointer recovery, stale revision ignored, older retry no pointer reversal",final)
    assert sha256(snapshot)==original_hash
    assert not NETWORK_ATTEMPTS, NETWORK_ATTEMPTS
    print("PASS original Chapter 5.2 snapshot byte-identical; sales-only local workshop; telemetry disabled and no Python network attempts")
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--snapshot",type=Path,default=ROOT/"data/ch05_file_lab/ingestion.duckdb")
    run(p.parse_args().snapshot.resolve())
