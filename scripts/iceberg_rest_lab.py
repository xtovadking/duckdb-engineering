"""Opt-in REST-catalog write acceptance, on a freshly created lab namespace."""
import argparse
import json
from pathlib import Path
import uuid
from lakehouse_profile import connect
from publish_files import sha256

def run(lake_dir,snapshot,output):
    lake_dir=lake_dir.resolve(); output=output.resolve()
    if output==lake_dir or lake_dir in output.parents or output in lake_dir.parents:
        raise ValueError("Separate output required")
    if snapshot<1: raise ValueError("Explicit committed snapshot required")
    output.mkdir(parents=True,exist_ok=False)
    db=lake_dir/"metadata.ducklake"; before=sha256(db)
    namespace="rest_lab_"+uuid.uuid4().hex
    table=f"iceberg_lab.{namespace}.sales_sample"
    cols="order_id,line_number,source_version,net_sales"
    with connect("07_iceberg_rest.sql",rest=True) as c:
        c.execute("LOAD ducklake")
        c.execute("ATTACH ? AS lake (READ_ONLY)",["ducklake:"+str(db)])
        rows=c.execute(f"SELECT {cols} FROM lake.analytics.fact_sales AT (VERSION => {snapshot}) ORDER BY order_id,line_number LIMIT 2").fetchall()
        if len(rows)!=2 or rows[0][:2]==rows[1][:2]: raise ValueError("Expected two distinct business keys")
        c.execute(f"CREATE SCHEMA iceberg_lab.{namespace}")
        c.execute(f"""CREATE TABLE {table} (
            order_id VARCHAR,line_number INTEGER,source_version BIGINT,net_sales DECIMAL(19,2)
        ) WITH ('format-version'='2')""")
        c.execute(f"INSERT INTO {table} VALUES (?, ?, ?, ?)",list(rows[0]))
        ids1=c.execute(f"SELECT snapshot_id FROM iceberg_snapshots({table})").fetchall()
        c.execute(f"INSERT INTO {table} VALUES (?, ?, ?, ?)",list(rows[1]))
        ids2=c.execute(f"SELECT snapshot_id FROM iceberg_snapshots({table})").fetchall()
        assert set(ids1)<set(ids2)
    # Fresh attachment proves committed catalog visibility rather than session state.
    with connect("07_iceberg_rest.sql",rest=True) as c:
        observed=c.execute(f"SELECT {cols} FROM {table} ORDER BY order_id,line_number").fetchall()
        assert observed==rows
        assert set(c.execute(f"SELECT snapshot_id FROM iceberg_snapshots({table})").fetchall())==set(ids2)
    assert sha256(db)==before
    evidence={"namespace":namespace,"source_snapshot":snapshot,"snapshot_ids":[[r[0] for r in ids1],[r[0] for r in ids2]],
              "rows":[list(map(str,r)) for r in observed],"source_unchanged":True}
    (output/"rest_evidence.json").write_text(json.dumps(evidence,indent=2)+"\n")
    print("PASS authenticated REST appends and fresh-client row/snapshot parity")
    return evidence

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lake-dir",type=Path,required=True)
    p.add_argument("--snapshot",type=int,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args(); run(a.lake_dir,a.snapshot,a.output)
