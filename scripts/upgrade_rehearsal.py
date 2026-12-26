"""Logical restore and explicit older storage format candidate; no publication."""
import argparse
import json
from pathlib import Path

import duckdb
from governed_release import current,compare_marts,check_catalog,table_meta
from publish_files import sha256

def literal(path):
    return "'"+str(path).replace("'","''")+"'"

def storage(con,alias):
    return con.execute("SELECT tags FROM duckdb_databases() WHERE database_name=?",[alias]).fetchone()[0]["storage_version"]

def validate(source,candidate):
    with duckdb.connect() as c:
        c.execute(f"ATTACH {literal(source)} AS src (READ_ONLY)")
        c.execute(f"ATTACH {literal(candidate)} AS candidate (READ_ONLY)")
        compare_marts(c,"src.analytics","candidate.analytics")
        version=storage(c,"candidate")
        c.execute("USE candidate")
        check_catalog(c)
        return {"storage_version":version,"verified_marts":len(table_meta(c,"analytics"))}

def rehearse(root,output):
    root,output=root.resolve(),output.resolve()
    if root.is_relative_to(output) or output.is_relative_to(root):raise ValueError("Use separate scratch output")
    output.mkdir(parents=True,exist_ok=False,mode=0o700)
    folder,m=current(root);source=folder/"governed.duckdb"
    before=sha256(source)
    export=output/"logical_export";logical=output/"logical.duckdb";compat=output/"compat.duckdb"
    with duckdb.connect(str(source),read_only=True) as c:
        source_version=storage(c,"governed")
        c.execute(f"EXPORT DATABASE {literal(export)} (FORMAT PARQUET)")
    with duckdb.connect(str(logical)) as c:
        c.execute(f"IMPORT DATABASE {literal(export)}")
        c.execute("CHECKPOINT")
    logical_result=validate(source,logical)
    with duckdb.connect() as c:
        c.execute(f"ATTACH {literal(source)} AS src (READ_ONLY)")
        c.execute(f"ATTACH {literal(compat)} AS candidate (STORAGE_VERSION 'v1.5.0')")
        c.execute("COPY FROM DATABASE src TO candidate")
        c.execute("CHECKPOINT candidate")
    compatibility_result=validate(source,compat)
    assert sha256(source)==before
    report={"engine":duckdb.__version__,"source_release":folder.name,"source_storage_version":source_version,
            "logical_import":logical_result,"compatibility_candidate":compatibility_result,
            "requested_compatibility_version":"v1.5.0","older_engine_execution":"pending",
            "source_unchanged":True,"published":False}
    (output/"upgrade_evidence.json").write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(report,indent=2))
    return report

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();rehearse(a.governed_root,a.output)
