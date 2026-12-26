"""Deterministic sales-only delta CSV fixtures derived from the fixed snapshot."""
import csv
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import sys
import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from incremental_sales import COLS

def write(path,rows):
    with path.open("w",newline="",encoding="utf-8") as stream:
        writer=csv.DictWriter(stream,fieldnames=COLS,lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return path

def make_batches(snapshot,output):
    output.mkdir(parents=True,exist_ok=True)
    with duckdb.connect(str(snapshot),read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        base=[dict(zip(COLS,r)) for r in con.sql("SELECT "+", ".join(COLS)+" FROM raw.sales_lines ORDER BY order_id,line_number LIMIT 2").fetchall()]
    first,second=base
    assert first["order_id"]=="O000000001" and first["discount_amount"]==Decimal("9.14")
    v2={**first,"discount_amount":Decimal("10.14"),"updated_at":datetime(2026,1,25,tzinfo=timezone.utc),"source_version":2}
    late={**first,"order_id":"O000033335","line_number":1,"sold_at":datetime(2026,1,10,tzinfo=timezone.utc),
          "updated_at":datetime(2026,1,24,2,tzinfo=timezone.utc),"quantity":2,"unit_price":Decimal("20.00"),
          "discount_amount":Decimal("0.00"),"source_version":1}
    good=write(output/"sales_delta_01.csv",[v2,v2,first,late,second])
    invalid={**late,"order_id":"O000033336","quantity":0}
    missing={**late,"order_id":"O000033337","product_id":"P999"}
    equal={**v2,"discount_amount":Decimal("11.14")}
    conflict_a={**second,"source_version":3,"discount_amount":Decimal("21.33")}
    conflict_b={**second,"source_version":3,"discount_amount":Decimal("20.33")}
    nullkey={**late,"order_id":None}
    future={**late,"order_id":"O000033338","updated_at":datetime(2026,1,27,tzinfo=timezone.utc)}
    bad=write(output/"sales_delta_bad.csv",[invalid,missing,equal,conflict_a,conflict_b,nullkey,future])
    second_v2={**second,"source_version":2,"discount_amount":second["discount_amount"]+Decimal("2.00"),
               "updated_at":datetime(2026,1,26,tzinfo=timezone.utc)}
    stale={**first,"discount_amount":Decimal("8.14")}
    second_file=write(output/"sales_delta_02.csv",[second_v2,stale])
    return good,bad,second_file

if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--snapshot",type=Path,default=ROOT/"data/ch05_file_lab/ingestion.duckdb")
    p.add_argument("--output",type=Path,default=ROOT/"data/ch05_deltas")
    a=p.parse_args()
    if a.output.exists() and any(a.output.iterdir()):
        raise ValueError("Use an empty output directory")
    print(*(str(f) for f in make_batches(a.snapshot,a.output)),sep="\n")
