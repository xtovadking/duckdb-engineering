"""Local integrated immutable DuckLake + Iceberg release with one visibility pointer."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import uuid
import duckdb
import pyarrow
import pyiceberg
from pyiceberg.catalog import load_catalog
from governed_release import current as governed_current, verify_release as verify_governed, atomic_pointer, fsync_dir, digest, doc
from validate_dbt import MARTS
from full_release import CUTOFF
from publish_files import sha256, valid_id, schema
from run_pipeline import writer_lock
from iceberg_lab import local_metadata

PRODUCTS=("fact_sales","fact_inventory_movements","daily_store_sales")
KEYS={"fact_sales":"order_id,line_number","fact_inventory_movements":"movement_id","daily_store_sales":"sales_date,store_id"}
KIND="edap_lakehouse_v1"

def one(con,sql,params=None):
    return con.execute(sql,params or []).fetchall()[0]

def connect():
    c=duckdb.connect()
    c.execute("LOAD ducklake; LOAD iceberg; SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
    return c

def lake_query(name,sid):
    if name not in MARTS or type(sid) is not int or sid<1: raise ValueError("Invalid mart/snapshot")
    return f"SELECT * FROM lake.analytics.{name} AT (VERSION => {sid})"

def product_query(c,name,sid):
    sql=lake_query(name,sid)
    if name=="daily_store_sales":
        # Iceberg long has 64 bits; preserve source HUGEINT as long only after a checked range conversion.
        if one(c,f"SELECT COUNT(*) FROM ({sql}) WHERE units_sold IS NOT NULL AND TRY_CAST(units_sold AS BIGINT) IS NULL")[0]:
            raise ValueError("Iceberg long overflow: daily_store_sales.units_sold")
        return f"SELECT * REPLACE (CAST(units_sold AS BIGINT) AS units_sold) FROM ({sql})"
    if name not in PRODUCTS: raise ValueError("Unapproved product")
    return sql

def parity(c,left,right,label):
    if schema(c,left)!=schema(c,right): raise ValueError(f"Name/type mismatch: {label}")
    if one(c,f"SELECT COUNT(*) FROM (({left} EXCEPT ALL {right}) UNION ALL ({right} EXCEPT ALL {left}))")[0]:
        raise ValueError(f"Row mismatch: {label}")

def checked_metrics(c,sid):
    q=lambda n:lake_query(n,sid)
    a=c.execute(f"SELECT * FROM ({q('business_kpis')})")
    m=dict(zip([x[0] for x in a.description],a.fetchall()[0]))
    for store,total in c.execute(f"SELECT store_id,SUM(net_sales) FROM ({q('fact_sales')}) GROUP BY store_id").fetchall(): m[f"store_{store}_net"]=total
    m["sales_before_cutoff"]=one(c,f"SELECT SUM(net_sales) FROM ({q('fact_sales')}) WHERE sold_at<CAST(? AS TIMESTAMPTZ)",[CUTOFF])[0]
    m["inventory_before_cutoff"]=one(c,f"SELECT SUM(quantity_delta) FROM ({q('fact_inventory_movements')}) WHERE movement_at<CAST(? AS TIMESTAMPTZ)",[CUTOFF])[0]
    return {k:str(v) if hasattr(v,"as_tuple") else v for k,v in m.items()}

def files(folder):
    out={}
    for p in sorted(folder.rglob("*")):
        if p.is_symlink(): raise ValueError(f"Symlink in lakehouse release: {p.name}")
        if p.is_file() and p!=folder/"manifest.json":
            out[p.relative_to(folder).as_posix()]={"bytes":p.stat().st_size,"sha256":sha256(p)}
    return out

def checked_path(folder,relative):
    p=folder/relative
    if not p.is_file() or not p.resolve().is_relative_to(folder.resolve()): raise ValueError("Invalid product metadata path")
    return p

def compare_product(c,folder,name,sid,entry):
    path=checked_path(folder,entry["metadata"])
    # Use an explicit local metadata JSON rather than guessing the latest version.
    query=product_query(c,name,sid)
    literal="'"+str(path).replace("'","''")+"'"
    observed=f"SELECT * FROM iceberg_scan({literal})"
    parity(c,query,observed,name)
    if one(c,f"SELECT COUNT(*) FROM ({observed}) WHERE "+" OR ".join(f"{k} IS NULL" for k in KEYS[name].split(",")))[0]:
        raise ValueError(f"Null product key: {name}")
    if one(c,f"SELECT COUNT(*) FROM (SELECT {KEYS[name]} FROM ({observed}) GROUP BY ALL HAVING COUNT(*)>1)")[0]: raise ValueError(f"Duplicate product grain: {name}")
    if one(c,f"SELECT COUNT(*) FROM ({observed})")[0]!=entry["rows"] or schema(c,observed)!=entry["schema"]:
        raise ValueError(f"Product count/schema mismatch: {name}")
    # Exactly one snapshot per fresh product in this profile.
    if c.execute("SELECT snapshot_id FROM iceberg_snapshots(?)",[str(path)]).fetchall()!=[(entry["snapshot_id"],)]:
        raise ValueError(f"Iceberg snapshot mismatch: {name}")
    meta=doc(path)
    if meta["format-version"]!=2 or meta["current-snapshot-id"]!=entry["snapshot_id"]: raise ValueError("Unexpected Iceberg metadata state")

def verify(folder,expected_hash=None,source=None):
    folder=folder.resolve()
    manifest_path=folder/"manifest.json"
    if not manifest_path.is_file() or manifest_path.is_symlink(): raise ValueError("Missing manifest")
    if expected_hash and sha256(manifest_path)!=expected_hash: raise ValueError("Lakehouse manifest hash mismatch")
    m=doc(manifest_path)
    if m["kind"]!=KIND or m["release_id"]!=folder.name or m["root"]!=str(folder): raise ValueError("Release identity or absolute storage path mismatch")
    if m["identity"]!=digest(m["source"]) or set(m["datasets"])!=set(MARTS) or set(m["products"])!=set(PRODUCTS): raise ValueError("Invalid release contract")
    if files(folder)!=m["files"]: raise ValueError("Lakehouse file inventory/hash mismatch")
    sid=m["ducklake_snapshot"]
    with connect() as c:
        c.execute("ATTACH ? AS lake (READ_ONLY)",["ducklake:"+str(folder/"metadata.ducklake")])
        if one(c,"SELECT id FROM lake.current_snapshot()")[0]!=sid: raise ValueError("Unpinned DuckLake state")
        if source:
            c.execute("ATTACH ? AS governed (READ_ONLY)",[str(source/"governed.duckdb")])
        for name in MARTS:
            q=lake_query(name,sid)
            if one(c,f"SELECT COUNT(*) FROM ({q})")[0]!=m["datasets"][name]["rows"] or schema(c,q)!=m["datasets"][name]["schema"]: raise ValueError(f"Dataset contract: {name}")
            if source: parity(c,f"SELECT * FROM governed.analytics.{name}",q,name)
            paths=c.execute("SELECT data_file,delete_file FROM ducklake_list_files('lake',?,schema=>'analytics',snapshot_version=>?)",[name,sid]).fetchall()
            for row in paths:
                for path in row:
                    if path and not Path(path).resolve().is_relative_to((folder/"ducklake_data").resolve()): raise ValueError("DuckLake file outside owned storage")
        if checked_metrics(c,sid)!=m["metrics"]: raise ValueError("KPI mismatch")
        for name,entry in m["products"].items(): compare_product(c,folder,name,sid,entry)
    if files(folder)!=m["files"]: raise ValueError("Read-only verification changed files")
    return m

def current(root):
    pointer=doc(root/"CURRENT.json")
    if set(pointer)!={"release_id","manifest_sha256"}: raise ValueError("Invalid lakehouse pointer")
    folder=root/valid_id(pointer["release_id"])
    if folder.is_symlink(): raise ValueError("Release path is symlink")
    return folder,verify(folder,pointer["manifest_sha256"])

def publish(governed_root,root,failpoint=None):
    root=root.resolve(); governed_root=governed_root.resolve()
    if root==governed_root or root in governed_root.parents or governed_root in root.parents: raise ValueError("Separate release roots required")
    with writer_lock(governed_root),writer_lock(root):
        source,up=governed_current(governed_root)
        up_hash=sha256(source/"manifest.json")
        source_identity={"release_id":source.name,"manifest_sha256":up_hash,"watermark":up["watermark"]}
        if (root/"CURRENT.json").exists():
            old_folder,old=current(root)
            if old["source"]==source_identity:
                verify(old_folder,source=source)
                return doc(root/"CURRENT.json")
            prior=datetime.fromisoformat(old["source"]["watermark"])
            if datetime.fromisoformat(up["watermark"])<=prior: raise ValueError("Stale or competing governed source")
        # Create directly at final absolute paths; no rename of table-format metadata!
        # Abandoned attempts remain invisible; keep them for authorized review.
        release_id="lake-"+uuid.uuid4().hex
        folder=root/release_id; folder.mkdir()
        with connect() as c:
            c.execute("ATTACH ? AS governed (READ_ONLY)",[str(source/"governed.duckdb")])
            c.execute("ATTACH ? AS lake (DATA_PATH ?, DUCKLAKE_VERSION '1.1',DATA_INLINING_ROW_LIMIT 0)",
                      ["ducklake:"+str(folder/"metadata.ducklake"),str(folder/"ducklake_data")+"/"])
            c.execute("BEGIN")
            try:
                c.execute("CREATE SCHEMA lake.analytics")
                for name in MARTS:
                    c.execute(f"CREATE TABLE lake.analytics.{name} AS SELECT * FROM governed.analytics.{name}")
                c.execute("COMMIT")
            except Exception:
                c.execute("ROLLBACK"); raise
            sid=one(c,"SELECT id FROM lake.current_snapshot()")[0]
            for name in MARTS: parity(c,f"SELECT * FROM governed.analytics.{name}",lake_query(name,sid),name)
            if checked_metrics(c,sid)!=up["metrics"]: raise ValueError("Source metric mismatch")
            if failpoint=="after_ducklake": raise RuntimeError("Injected failure after DuckLake commit")
        products={}
        catalog=load_catalog("edap",type="sql",uri="sqlite:///"+str(folder/"iceberg_catalog.db"),warehouse=(folder/"iceberg_warehouse").as_uri())
        try:
            catalog.create_namespace("analytics")
            with connect() as c:
                c.execute("ATTACH ? AS lake (READ_ONLY)",["ducklake:"+str(folder/"metadata.ducklake")])
                for name in PRODUCTS:
                    q=product_query(c,name,sid)
                    data=c.sql(q).to_arrow_table()
                    t=catalog.create_table("analytics."+name,schema=data.schema,properties={"format-version":"2"})
                    t.append(data)
                    t=catalog.load_table("analytics."+name)
                    p=Path(local_metadata(t.metadata_location))
                    products[name]={"metadata":p.relative_to(folder).as_posix(),"snapshot_id":t.current_snapshot().snapshot_id,"rows":data.num_rows,"schema":schema(c,q)}
                    compare_product(c,folder,name,sid,products[name])
                    c.register("arrow_roundtrip",t.scan().to_arrow())
                    parity(c,q,"SELECT * FROM arrow_roundtrip",name+" PyIceberg")
                    c.unregister("arrow_roundtrip")
                    if failpoint=="after_first_product": raise RuntimeError("Injected failure after first Iceberg commit")
        finally:
            catalog.close()
        # Capture all files only after clients are closed. Verify before making visible.
        m={"kind":KIND,"release_id":release_id,"root":str(folder),"identity":digest(source_identity),"source":source_identity,
           "created_at":datetime.now(timezone.utc).isoformat(),"ducklake_snapshot":sid,"datasets":up["datasets"],"metrics":up["metrics"],
           "products":products,"versions":{"duckdb":duckdb.__version__,"pyiceberg":pyiceberg.__version__,"pyarrow":pyarrow.__version__,"ducklake_format":"1.1","iceberg_format":2},"files":files(folder)}
        (folder/"manifest.json").write_text(json.dumps(m,indent=2,sort_keys=True)+"\n")
        verify(folder,source=source)
        verify_governed(source,up_hash)
        for p in folder.rglob("*"):
            if p.is_file():
                with p.open("rb") as f: os.fsync(f.fileno())
        for p in sorted((p for p in folder.rglob("*") if p.is_dir()),key=lambda p:len(p.parts),reverse=True): fsync_dir(p)
        fsync_dir(folder);fsync_dir(root)
        if failpoint=="before_pointer": raise RuntimeError("Injected failure before pointer")
        pointer={"release_id":release_id,"manifest_sha256":sha256(folder/"manifest.json")}
        atomic_pointer(root,pointer)
        if failpoint=="after_pointer": raise RuntimeError("Injected failure after pointer")
        return pointer

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path)
    p.add_argument("--root",type=Path,required=True)
    p.add_argument("--verify",action="store_true")
    a=p.parse_args()
    if a.verify:
        folder,m=current(a.root.resolve())
        print("VERIFIED",folder.name,len(m["datasets"]),"marts",len(m["products"]),"Iceberg products",len(m["metrics"]),"metrics")
    else:
        if a.governed_root is None:p.error("--governed-root is required for publication")
        print(json.dumps(publish(a.governed_root,a.root),indent=2))
