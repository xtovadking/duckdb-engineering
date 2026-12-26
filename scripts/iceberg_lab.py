"""Chapter 7.4: verify a separate Iceberg v2 derivative of DuckLake sales."""
import argparse
import json
from pathlib import Path
from urllib.parse import urlparse, unquote
import duckdb
import pyiceberg
import pyarrow
from pyiceberg.catalog import load_catalog
from publish_files import sha256

def local_metadata(uri):
    parsed=urlparse(uri)
    if parsed.scheme!="file": raise ValueError("Expected local file URI")
    return unquote(parsed.path)

def run(lake_dir,first,second,output):
    lake_dir=lake_dir.resolve(); output=output.resolve()
    if lake_dir==output or lake_dir in output.parents or output in lake_dir.parents:
        raise ValueError("Use independent output directory")
    if not 0<first<second: raise ValueError("Expected two increasing committed snapshots")
    source_hash=sha256(lake_dir/"metadata.ducklake")
    output.mkdir(parents=True,exist_ok=False)
    catalog=load_catalog("edap",type="sql",uri="sqlite:///"+str(output/"catalog.db"),
                         warehouse=(output/"warehouse").as_uri())
    catalog.create_namespace("analytics")
    with duckdb.connect() as con:
        con.execute("LOAD ducklake; LOAD iceberg; SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
        con.execute("ATTACH ? AS lake (READ_ONLY)",["ducklake:"+str(lake_dir/"metadata.ducklake")])
        def source(sid):
            return "SELECT * FROM lake.analytics.fact_sales AT (VERSION => "+str(int(sid))+")"
        a=con.sql(source(first)).to_arrow_table()
        b=con.sql(source(second)).to_arrow_table()
        if a.schema!=b.schema: raise ValueError("Source schema evolution needs explicit mapping")
        t=catalog.create_table("analytics.fact_sales",schema=a.schema,properties={"format-version":"2"})
        t.append(a)
        old=catalog.load_table("analytics.fact_sales")
        first_uri=old.metadata_location
        old_snapshot=old.current_snapshot().snapshot_id
        if old.metadata.format_version!=2: raise ValueError("Unexpected format")
        def compare(uri,sid):
            con.execute("CREATE OR REPLACE TEMP VIEW iceberg_source AS SELECT * FROM iceberg_scan("+ "'" + local_metadata(uri).replace("'","''") + "'" + ")")
            actual=con.execute("DESCRIBE SELECT * FROM iceberg_source").fetchall()
            expected=con.execute("DESCRIBE "+source(sid)).fetchall()
            if [r[:2] for r in actual]!=[r[:2] for r in expected]: raise ValueError("Schema mismatch")
            delta=con.execute(f"""SELECT COUNT(*) FROM (
                (SELECT * FROM iceberg_source EXCEPT ALL {source(sid)})
                UNION ALL
                ({source(sid)} EXCEPT ALL SELECT * FROM iceberg_source))""").fetchall()[0][0]
            if delta: raise ValueError(f"Row differences: {delta}")
            distinct=con.execute("SELECT COUNT(*) FROM (SELECT order_id,line_number FROM iceberg_source GROUP BY ALL HAVING COUNT(*)>1)").fetchall()[0][0]
            if distinct: raise ValueError("Duplicate key")
            n,amt=con.execute("SELECT COUNT(*),SUM(net_sales) FROM iceberg_source").fetchall()[0]
            return [n,str(amt)]
        m1=compare(first_uri,first)
        # Whole-table replacement is deliberate for this bounded derivative.
        # Appending a corrected full snapshot would duplicate business keys.
        t.overwrite(b)
        latest=catalog.load_table("analytics.fact_sales")
        m2=compare(latest.metadata_location,second)
        assert compare(first_uri,first)==m1
        new_snapshot=latest.current_snapshot().snapshot_id
        assert old_snapshot!=new_snapshot
        # Independently validate the PyIceberg read path; DuckDB scans metadata directly.
        con.register("pyiceberg_rows",latest.scan().to_arrow())
        # Reset current view after the historical metadata query above.
        compare(latest.metadata_location,second)
        delta=con.execute("SELECT COUNT(*) FROM ((SELECT * FROM pyiceberg_rows EXCEPT ALL SELECT * FROM iceberg_source) UNION ALL (SELECT * FROM iceberg_source EXCEPT ALL SELECT * FROM pyiceberg_rows))").fetchall()[0][0]
        assert delta==0
        history=[{"snapshot_id":s.snapshot_id,"operation":str(s.summary.operation)} for s in latest.snapshots()]
        print("METADATA",first_uri,latest.metadata_location,flush=True)
        print("HISTORY",history,flush=True)
        print("METRICS",m1,m2,flush=True)
        ext=con.execute("SELECT extension_version,install_path FROM duckdb_extensions() WHERE extension_name='iceberg'").fetchall()[0]
    assert sha256(lake_dir/"metadata.ducklake")==source_hash
    evidence={"duckdb":duckdb.__version__,"pyarrow":pyarrow.__version__,"pyiceberg":pyiceberg.__version__,"iceberg_extension":ext[0],"extension_sha256":sha256(Path(ext[1])),
              "ducklake_snapshots":[first,second],"source_catalog_sha256":source_hash,"iceberg_snapshots":[old_snapshot,new_snapshot],"history":history,
              "metadata_locations":[first_uri,latest.metadata_location],"metadata_sha256":[sha256(Path(local_metadata(u))) for u in (first_uri,latest.metadata_location)],
              "metrics":[m1,m2],"exact_schema_and_row_parity":True,"historical_metadata_requery":True,"pyiceberg_read_parity":True,"source_catalog_unchanged":True}
    (output/"iceberg_evidence.json").write_text(json.dumps(evidence,indent=2,sort_keys=True)+"\n")
    print("PASS local Iceberg v2 append/overwrite, metadata history and exact DuckDB + PyIceberg parity")
    return evidence

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lake-dir",type=Path,required=True)
    p.add_argument("--first",type=int,required=True)
    p.add_argument("--second",type=int,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    e=run(a.lake_dir,a.first,a.second,a.output)
