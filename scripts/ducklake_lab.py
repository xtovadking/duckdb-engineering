"""Chapter 7.2: reproduce governed fact snapshots in a private local DuckLake."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import re

os.environ["RUNTIME__DLTHUB_TELEMETRY"]="false"
import duckdb
from governed_release import current, verify_release
from publish_files import sha256, valid_id, schema

ROOT=Path(__file__).resolve().parents[1]
FACTS={"fact_sales":("order_id","line_number"),
       "fact_inventory_movements":("movement_id",)}

def phases():
    parts=re.split(r"^-- phase: (\w+)\s*$",(ROOT/"sql/07_ducklake.sql").read_text(),flags=re.M)
    return dict(zip(parts[1::2],parts[2::2]))

def snapshot(con):
    return int(con.execute("SELECT id FROM lake.current_snapshot()").fetchone()[0])

def relation(name,sid=None):
    # Only fixed table names; observed integer IDs, never untrusted identifiers.
    assert name in FACTS
    return f"lake.analytics.{name}"+(f" AT (VERSION => {int(sid)})" if sid is not None else "")

def compare(con,release,sid=None,evolved=False):
    for name in FACTS:
        left=relation(name,sid)
        right=f"{release}.analytics.{name}"
        right_schema=schema(con,f"SELECT * FROM {right}")
        cols=", ".join('"'+c[0]+'"' for c in right_schema)
        observed=schema(con,f"SELECT * FROM {left}")
        expected=right_schema+([["quality_status","VARCHAR"]] if evolved and name=="fact_sales" else [])
        if observed!=expected:
            raise ValueError(f"Schema mismatch for {left}: {observed} != {expected}")
        delta=con.execute(f"""SELECT COUNT(*) FROM (
            (SELECT {cols} FROM {left} EXCEPT ALL SELECT {cols} FROM {right})
            UNION ALL
            (SELECT {cols} FROM {right} EXCEPT ALL SELECT {cols} FROM {left}))""").fetchone()[0]
        if delta: raise ValueError(f"Fact parity failure for {left}: {delta}")
        keys=", ".join(FACTS[name])
        if con.execute(f"""SELECT COUNT(*) FROM (
            SELECT {keys} FROM {left} GROUP BY {keys} HAVING COUNT(*)>1)""").fetchone()[0]:
            raise ValueError(f"Duplicate business keys: {left}")
        if evolved and name=="fact_sales" and con.execute(f"SELECT COUNT(*) FROM {left} WHERE quality_status IS DISTINCT FROM 'validated'").fetchone()[0]:
            raise ValueError("Additive schema default mismatch")

def changes(con):
    """Check both versions before applying source-version merge; reject deletions."""
    out={}
    for name,keys in FACTS.items():
        a=f"release_a.analytics.{name}"; b=f"release_b.analytics.{name}"
        fields=schema(con,f"SELECT * FROM {a}")
        if fields!=schema(con,f"SELECT * FROM {b}"):
            raise ValueError("Source schemas differ")
        for rel in (a,b):
            keylist=", ".join(keys); nulls=" OR ".join(f"{k} IS NULL" for k in keys)
            if con.execute(f"SELECT COUNT(*) FROM {rel} WHERE {nulls} OR source_version IS NULL").fetchone()[0] or con.execute(f"SELECT COUNT(*) FROM (SELECT {keylist} FROM {rel} GROUP BY {keylist} HAVING COUNT(*)>1)").fetchone()[0]:
                raise ValueError(f"Invalid source key/version: {rel}")
        join=" AND ".join(f"a.{k}=b.{k}" for k in keys)
        changed=" OR ".join(f'a."{c[0]}" IS DISTINCT FROM b."{c[0]}"' for c in fields)
        incompatible=con.execute(f"""SELECT COUNT(*) FROM {a} a LEFT JOIN {b} b ON {join}
            WHERE b.{keys[0]} IS NULL OR b.source_version<a.source_version
            OR (b.source_version=a.source_version AND ({changed}))""").fetchone()[0]
        if incompatible: raise ValueError("Deletes, version regression, or equal-version differences require a separate policy")
        inserted,updated=con.execute(f"""SELECT COUNT(*) FILTER (WHERE a.{keys[0]} IS NULL),
            COUNT(*) FILTER (WHERE a.{keys[0]} IS NOT NULL AND b.source_version>a.source_version)
            FROM {b} b LEFT JOIN {a} a ON {join}""").fetchone()
        out[name]={"inserts":inserted,"updates":updated}
    return out

def file_set(con,name,sid):
    rows=con.execute("""SELECT data_file,delete_file FROM ducklake_list_files(
        'lake',?,schema=>'analytics',snapshot_version=>?)""",[name,sid]).fetchall()
    files={str(p):sha256(Path(p)) for row in rows for p in row if p is not None}
    return sorted(rows,key=lambda r:(r[0],r[1] or "")),files

def open_lake(con,location,read_only=False):
    con.execute("LOAD ducklake")
    con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
    uri="ducklake:"+str(location/"metadata.ducklake")
    if read_only:
        con.execute("ATTACH ? AS lake (READ_ONLY)",[uri])
    else:
        con.execute("ATTACH ? AS lake (DATA_PATH ?, DUCKLAKE_VERSION '1.1', DATA_INLINING_ROW_LIMIT 0)",
                    [uri,str(location/"data_files")+"/"])

def run(governed_root,previous_id,previous_sha,output):
    governed_root=governed_root.resolve(); output=output.resolve()
    if governed_root==output or governed_root in output.parents or output in governed_root.parents:
        raise ValueError("Workshop needs a separate output directory")
    first=governed_root/valid_id(previous_id)
    a=verify_release(first,previous_sha)
    if a["release_id"]!=previous_id: raise ValueError("Previous release identity mismatch")
    second,b=current(governed_root)
    if first==second or datetime.fromisoformat(a["watermark"])>=datetime.fromisoformat(b["watermark"]):
        raise ValueError("Supply an earlier verified release and a newer current release")
    # Pin exact source hashes; no source is modified by this exercise.
    source_paths=(first/"governed.duckdb",first/"manifest.json",second/"governed.duckdb",second/"manifest.json",governed_root/"CURRENT.json")
    before={str(p):sha256(p) for p in source_paths}
    output.mkdir(parents=True,exist_ok=False)
    instructions=phases()
    with duckdb.connect() as con:
        open_lake(con,output)
        ext=con.execute("SELECT extension_version,install_path FROM duckdb_extensions() WHERE extension_name='ducklake' AND loaded").fetchone()
        print("ENGINE",duckdb.__version__,"DUCKLAKE EXTENSION",ext[0])
        con.execute("ATTACH ? AS release_a (READ_ONLY)",[str(first/"governed.duckdb")])
        con.execute("ATTACH ? AS release_b (READ_ONLY)",[str(second/"governed.duckdb")])
        delta=changes(con); print("CHANGES",delta)
        def commit(phase,source,evolved=False):
            con.execute("BEGIN")
            try:
                con.execute(instructions[phase])
                compare(con,source,evolved=evolved)
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK"); raise
            return snapshot(con)
        s1=commit("load","release_a")
        s2=commit("advance","release_b")
        if not s2>s1: raise ValueError("No committed advance snapshot")
        compare(con,"release_a",s1); compare(con,"release_b",s2)
        # One transaction touching both tables, rolled back; must not commit a snapshot.
        con.execute("BEGIN")
        try:
            con.execute("UPDATE lake.analytics.fact_sales SET net_sales=0 WHERE order_id=(SELECT min(order_id) FROM lake.analytics.fact_sales)")
            con.execute("UPDATE lake.analytics.fact_inventory_movements SET quantity_delta=0 WHERE movement_id=(SELECT min(movement_id) FROM lake.analytics.fact_inventory_movements)")
        finally:
            con.execute("ROLLBACK")
        assert snapshot(con)==s2
        compare(con,"release_b")
        files={name:file_set(con,name,s2) for name in FACTS}
        raw={}
        logical={}
        for name,(rows,hashes) in files.items():
            paths=sorted({r[0] for r in rows})
            if not paths or not any(r[1] is not None for r in rows):
                raise ValueError("Expected Parquet correction/delete files in workshop")
            raw[name]=con.execute("SELECT COUNT(*) FROM read_parquet(?)",[paths]).fetchone()[0]
            logical[name]=con.execute(f"SELECT COUNT(*) FROM {relation(name,s2)}").fetchone()[0]
        print("FILE SCANS WITHOUT DELETE APPLICATION",raw,"LOGICAL",logical)
        s3=commit("evolve","release_b",True)
        if not s3>s2: raise ValueError("No schema snapshot")
        compare(con,"release_a",s1); compare(con,"release_b",s2); compare(con,"release_b",s3,True)
        for name in FACTS:
            if file_set(con,name,s3)!=files[name]:
                raise ValueError("Unexpected file rewrite during metadata-only add column")
        history=con.execute("SELECT snapshot_id,schema_version,snapshot_time FROM lake.snapshots() ORDER BY snapshot_id").fetchall()
        stamps={r[0]:r[2] for r in history}
        before_sum=con.execute("SELECT SUM(net_sales) FROM lake.analytics.fact_sales AT (VERSION => ?)",[s1]).fetchone()[0]
        after_sum=con.execute("SELECT SUM(net_sales) FROM lake.analytics.fact_sales AT (VERSION => ?)",[s2]).fetchone()[0]
        stamp_sum=con.execute("SELECT SUM(net_sales) FROM lake.analytics.fact_sales AT (TIMESTAMP => ?)",[stamps[s1]]).fetchone()[0]
        before_inv=con.execute("SELECT SUM(quantity_delta) FROM lake.analytics.fact_inventory_movements AT (VERSION => ?)",[s1]).fetchone()[0]
        after_inv=con.execute("SELECT SUM(quantity_delta) FROM lake.analytics.fact_inventory_movements AT (VERSION => ?)",[s2]).fetchone()[0]
        if stamp_sum!=before_sum or str(before_sum)!=a["metrics"]["net_sales"] or str(after_sum)!=b["metrics"]["net_sales"] or before_inv!=a["metrics"]["inventory_on_hand"] or after_inv!=b["metrics"]["inventory_on_hand"]:
            raise ValueError("Snapshot KPI/time travel mismatch")
        print("SNAPSHOTS",[(i,v,t.isoformat()) for i,v,t in history])
        print("HISTORICAL NET SALES",before_sum,after_sum,"INVENTORY",before_inv,after_inv)
        evidence={"duckdb":duckdb.__version__,"ducklake_extension":ext[0],"extension_sha256":sha256(Path(ext[1])),
                  "requested_ducklake_version":"1.1","source_a":a["release_id"],"source_b":b["release_id"],
                  "source_a_manifest_sha256":previous_sha,"source_b_manifest_sha256":before[str(second/"manifest.json")],
                  "changes":delta,"snapshots":{"initial":s1,"correction":s2,"schema":s3},
                  "history":[{"id":i,"schema_version":v,"timestamp":t.isoformat()} for i,v,t in history],
                  "raw_file_counts":raw,"logical_counts":logical,"file_hashes":{k:v[1] for k,v in files.items()},
                  "net_sales":[str(before_sum),str(after_sum)],"inventory":[before_inv,after_inv],
                  "metadata_only_add_column":True,"rollback_no_snapshot":True}
    with duckdb.connect() as con:
        open_lake(con,output,read_only=True)
        con.execute("ATTACH ? AS release_a (READ_ONLY)",[str(first/"governed.duckdb")])
        con.execute("ATTACH ? AS release_b (READ_ONLY)",[str(second/"governed.duckdb")])
        compare(con,"release_a",s1); compare(con,"release_b",s2); compare(con,"release_b",s3,True)
        try: con.execute("UPDATE lake.analytics.fact_sales SET quality_status='changed'")
        except duckdb.Error: pass
        else: raise ValueError("Read-only catalog allowed update")
    if {str(p):sha256(p) for p in source_paths}!=before:
        raise ValueError("Governed input changed")
    evidence.update(reopen_read_only=True,source_unchanged=True)
    (output/"snapshot_evidence.json").write_text(json.dumps(evidence,sort_keys=True,indent=2)+"\n")
    print("PASS two governed facts, multi-table snapshots, time travel, rollback, metadata-only schema evolution, read-only reopen and source integrity")
    return evidence

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--previous-release",required=True)
    p.add_argument("--previous-manifest-sha256",required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args(); run(a.governed_root,a.previous_release,a.previous_manifest_sha256,a.output)
