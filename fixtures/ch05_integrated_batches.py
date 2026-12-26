"""Deterministic multi-resource manifests for the fixed seed-42 source fixture."""
import argparse
import csv
from datetime import datetime,timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from dlt_pipeline import TABLES

def read_first(raw,table,n=1):
    path=raw/(table+".csv")
    if table=="inventory_movements":
        with (raw/"inventory_movements.jsonl").open() as f:
            return [json.loads(next(f)) for _ in range(n)]
    with path.open(newline="") as f:
        r=csv.DictReader(f)
        return [next(r) for _ in range(n)]

def write_batch(directory,upper,resources):
    directory.mkdir(parents=True,exist_ok=False)
    metadata={}
    for table,rows in resources.items():
        path=directory/(table+(".jsonl" if table=="inventory_movements" else ".csv"))
        if table=="inventory_movements":
            with path.open("w") as f:
                for row in rows:
                    f.write(json.dumps(row,sort_keys=True)+"\n")
        else:
            with path.open("w",newline="") as f:
                w=csv.DictWriter(f,fieldnames=list(TABLES[table]["columns"]),lineterminator="\n")
                w.writeheader(); w.writerows(rows)
        metadata[table]={"rows":len(rows),"bytes":path.stat().st_size,"sha256":hashlib.sha256(path.read_bytes()).hexdigest()}
    (directory/"delta_manifest.json").write_text(json.dumps({"contract_version":"1.0","upper_exclusive":upper,"tables":metadata},sort_keys=True,indent=2)+"\n")
    return directory

def make_batches(raw,output):
    if output.exists() and any(output.iterdir()):
        raise ValueError("Use empty fixture output")
    output.mkdir(parents=True,exist_ok=True)
    stamp1="2026-01-25T00:00:00+00:00"
    stamp2="2026-01-26T00:00:00+00:00"
    a,b=read_first(raw,"sales_lines",2)
    inv=read_first(raw,"inventory_movements")[0]
    print("FIXTURE inventory first",inv["movement_id"],inv["quantity_delta"])
    assert a["order_id"]=="O000000001" and a["discount_amount"]=="9.14" and inv["quantity_delta"]==1000
    v2={**a,"discount_amount":"10.14","updated_at":stamp1,"source_version":"2"}
    late={**a,"order_id":"O000033335","line_number":"1","sold_at":"2026-01-10T00:00:00+00:00","updated_at":"2026-01-24T02:00:00+00:00","quantity":"2","unit_price":"20.00","discount_amount":"0.00"}
    inv2={**inv,"quantity_delta":1010,"updated_at":stamp1,"source_version":2}
    late_inv={**inv,"movement_id":"M0000100323","movement_at":"2026-01-10T00:00:00+00:00","movement_type":"sale","quantity_delta":-2,"updated_at":"2026-01-24T02:00:00+00:00"}
    sup=read_first(raw,"suppliers")[0]; product=read_first(raw,"products")[0]
    customer=read_first(raw,"customers")[0]; store=read_first(raw,"stores")[0]
    supplier_v2={**sup,"supplier_name":"Supplier 001 Revised","updated_at":stamp1,"source_version":"2"}
    supplier_new={**sup,"supplier_id":"SUP006","supplier_name":"Supplier 006","updated_at":stamp1}
    product_v2={**product,"product_name":"Product P001 Revised","updated_at":stamp1,"source_version":"2"}
    product_new={**product,"product_id":"P021","product_name":"Product P021","supplier_id":"SUP006","updated_at":stamp1}
    customer_v2={**customer,"customer_segment":"Premium" if customer["customer_segment"]!="Premium" else "Standard","updated_at":stamp1,"source_version":"2"}
    store_v2={**store,"store_name":"Store S01 Revised","updated_at":stamp1,"source_version":"2"}
    first=write_batch(output/"batch_01","2026-01-26T00:00:00+00:00",
                      {"sales_lines":[v2,v2,a,late,b],"inventory_movements":[inv2,late_inv],
                       "suppliers":[supplier_v2,supplier_new],"products":[product_v2,product_new],
                       "customers":[customer_v2],"stores":[store_v2]})
    # Valid dimension revision plus invalid/conflicting facts: all-or-nothing batch.
    bad=write_batch(output/"batch_bad","2026-01-27T00:00:00+00:00",
                    {"suppliers":[{**supplier_v2,"supplier_name":"Must Not Publish","updated_at":stamp2,"source_version":"3"}],
                     "products":[{**product_v2,"source_version":"3","supplier_id":"SUP002","updated_at":stamp2}],
                     "sales_lines":[{**v2,"discount_amount":"11.14"}],
                     "inventory_movements":[{**late_inv,"movement_id":"M0000100324","quantity_delta":0}]})
    second=write_batch(output/"batch_02","2026-01-27T00:00:00+00:00",
                       {"sales_lines":[{**b,"discount_amount":str(Decimal(b["discount_amount"])+2),"updated_at":stamp2,"source_version":"2"},
                                       {**a,"discount_amount":"8.14"}],
                        "inventory_movements":[{**late_inv,"quantity_delta":-3,"updated_at":stamp2,"source_version":2}]})
    # Same valid manifest shape and checksum, but a header drift, not a hash failure.
    drift=write_batch(output/"batch_drift","2026-01-28T00:00:00+00:00",{"sales_lines":[late]})
    path=drift/"sales_lines.csv"; text=path.read_text().replace("order_id,","order_identifier,",1); path.write_text(text)
    doc=json.loads((drift/"delta_manifest.json").read_text()); doc["tables"]["sales_lines"].update(bytes=path.stat().st_size,sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    (drift/"delta_manifest.json").write_text(json.dumps(doc,sort_keys=True,indent=2)+"\n")
    typed=write_batch(output/"batch_type_error","2026-01-28T00:00:00+00:00",
                      {"sales_lines":[{**late,"quantity":"not_an_integer"}]})
    return first,bad,second,drift,typed

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input",type=Path,default=ROOT/"data/raw")
    p.add_argument("--output",type=Path,default=ROOT/"data/ch05_integrated_batches")
    a=p.parse_args()
    print(*make_batches(a.input,a.output),sep="\n")
