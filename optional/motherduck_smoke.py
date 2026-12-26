"""Optional synthetic-only local export and explicitly authorized managed-cloud query."""
import argparse
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import sys

import duckdb
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from governed_release import current
from publish_files import sha256

SQL=(ROOT/"optional/cloud_smoke.sql").read_text()
TOTAL_SQL="SELECT COUNT(*), SUM(net_sales) FROM analytics.fact_sales"
RECEIPT_SQL="SELECT release_id, manifest_sha256 FROM analytics.edap_release_receipt"

def source(root):
    release,m=current(root)
    # Known synthetic benchmark only; never use a production release.
    known={"2026-01-26T00:00:00+00:00":"36336399.55",
           "2026-01-27T00:00:00+00:00":"36336397.55"}
    if m["metrics"]["sales_line_count"]!=100001 or known.get(m["watermark"])!=m["metrics"]["net_sales"]:
        raise ValueError("Use the known Chapter 6 synthetic fixture only")
    receipt=(release.name,sha256(release/"manifest.json"))
    with duckdb.connect(str(release/"governed.duckdb"),read_only=True) as con:
        scoped=con.execute(SQL).fetchone()
        total=con.execute(TOTAL_SQL).fetchone()
    if scoped!=(7461,Decimal("2749671.69")) or total!=(100001,Decimal(m["metrics"]["net_sales"])):
        raise ValueError("Synthetic release results do not reconcile")
    return release,receipt,scoped,total

def compare(con,receipt,scoped,total):
    if con.execute(RECEIPT_SQL).fetchall()!=[receipt]:
        raise ValueError("Cloud release receipt mismatch")
    if con.execute(SQL).fetchone()!=scoped or con.execute(TOTAL_SQL).fetchone()!=total:
        raise ValueError("Cloud KPI mismatch")

def prepare(root,output):
    if output.is_relative_to(root):raise ValueError("Export must remain outside governed root")
    release,receipt,scoped,total=source(root)
    output.mkdir(parents=True,exist_ok=False)
    with duckdb.connect(str(release/"governed.duckdb"),read_only=True) as con:
        con.execute("COPY (SELECT store_id,sales_date,net_sales FROM analytics.fact_sales) TO ? (FORMAT PARQUET)",[str(output/"fact_sales.parquet")])
    with duckdb.connect() as con:
        con.execute("COPY (SELECT ? AS release_id, ? AS manifest_sha256) TO ? (FORMAT PARQUET)",[*receipt,str(output/"edap_release_receipt.parquet")])
        con.execute("CREATE SCHEMA analytics")
        con.execute("CREATE TABLE analytics.fact_sales AS SELECT * FROM read_parquet(?)",[str(output/"fact_sales.parquet")])
        con.execute("CREATE TABLE analytics.edap_release_receipt AS SELECT * FROM read_parquet(?)",[str(output/"edap_release_receipt.parquet")])
        compare(con,receipt,scoped,total)
    return {"status":"local_export_verified","release_id":receipt[0],"sales_lines":scoped[0],"net_sales":str(scoped[1]),"total_lines":total[0],"total_net_sales":str(total[1]),"cloud_executed":False}

def query_cloud(root,database,approved):
    if not approved or not os.environ.get("MOTHERDUCK_TOKEN"):
        raise ValueError("Cloud query requires explicit approval and an operator-provisioned token")
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,62}",database):raise ValueError("Invalid lab database")
    if duckdb.__version__!="2.0.1":raise ValueError("Verify the approved client version first")
    _,receipt,scoped,total=source(root)
    # Use an approved isolated database and read-only permissions. No writes or transfer here.
    with duckdb.connect("md:"+database) as con:
        compare(con,receipt,scoped,total)
    return {"status":"cloud_query_verified","release_id":receipt[0],"sales_lines":scoped[0],"net_sales":str(scoped[1]),"total_lines":total[0],"total_net_sales":str(total[1])}

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    modes=p.add_mutually_exclusive_group(required=True)
    modes.add_argument("--prepare",type=Path)
    modes.add_argument("--cloud-database")
    p.add_argument("--approve-cloud-query",action="store_true")
    a=p.parse_args()
    try:
        result=prepare(a.governed_root.resolve(),a.prepare.resolve()) if a.prepare else query_cloud(a.governed_root.resolve(),a.cloud_database,a.approve_cloud_query)
        print(json.dumps(result,indent=2))
    except Exception:
        # Do not disclose tokens or remote exception contents.
        print("Optional lab failed; verify fixture, approved access, compatibility and configuration.",file=sys.stderr)
        raise SystemExit(1)
