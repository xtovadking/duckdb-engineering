"""Interleaved DuckLake transactions; local default, optional live service lab."""
import argparse
import json
from pathlib import Path
import uuid
import duckdb
from lakehouse_profile import connect

ROOT=Path(__file__).resolve().parents[1]

def connect_shared():
    return connect("07_shared_catalog.sql")

def run(output,shared=False):
    output=output.resolve(); output.mkdir(parents=True,exist_ok=False)
    c=connect_shared() if shared else duckdb.connect()
    a=b=None
    try:
        if not shared:
            c.execute("LOAD ducklake")
            c.execute("ATTACH ? AS lake (DATA_PATH ?, DUCKLAKE_VERSION '1.1', DATA_INLINING_ROW_LIMIT 0)",
                      ["ducklake:"+str(output/"metadata.ducklake"),str(output/"files")+"/"])
        # A disposable isolated namespace. No published EDAP table is altered.
        schema="concurrency_"+uuid.uuid4().hex
        table=f"lake.{schema}.sales_corrections"
        c.execute(f"CREATE SCHEMA lake.{schema}; CREATE TABLE {table}(id INTEGER, net_sales DECIMAL(18,2), source_version BIGINT); INSERT INTO {table} VALUES (1,10.00,1),(2,20.00,1)")
        a,b=(connect_shared(),connect_shared()) if shared else (c.cursor(),c.cursor())
        def rows(x): return [list(map(str,r)) for r in x.execute(f"SELECT * FROM {table} ORDER BY id").fetchall()]
        def start():
            a.execute("BEGIN"); b.execute("BEGIN")
            return rows(a),rows(b)
        r0,_=start()
        a.execute(f"INSERT INTO {table} VALUES (3,30.00,1)")
        b.execute(f"INSERT INTO {table} VALUES (4,40.00,1)")
        a.execute("COMMIT")
        assert [r[0] for r in rows(b)]==["1","2","4"],"Snapshot reader saw another transaction's append"
        b.execute("COMMIT")
        appended=rows(c); assert len(appended)==4
        # Concurrent updates of the same row: first succeeds, second rejected.
        start()
        a.execute(f"UPDATE {table} SET net_sales=11,source_version=2 WHERE id=1 AND source_version<2")
        b.execute(f"UPDATE {table} SET net_sales=12,source_version=3 WHERE id=1 AND source_version<3")
        a.execute("COMMIT")
        try: b.execute("COMMIT")
        except duckdb.Error as e:
            if "conflict" not in str(e).lower(): raise
            conflict=str(e)
            try:b.execute("ROLLBACK")
            except duckdb.TransactionException:pass
        else: raise AssertionError("Conflicting corrections both committed")
        assert rows(c)[0]==["1","11.00","2"]
        # Replay the entire version-aware transaction from a fresh snapshot.
        b.execute("BEGIN")
        b.execute(f"UPDATE {table} SET net_sales=12,source_version=3 WHERE id=1 AND source_version<3")
        b.execute("COMMIT")
        final=rows(c)
        assert final[0]==["1","12.00","3"] and len(final)==4
        evidence={"profile":"shared" if shared else "local_same_process_sessions","duckdb":duckdb.__version__,
                  "initial":r0,"nonconflicting_appends":appended,"conflict":conflict,"replayed":final,"snapshot_read_isolation":True,
                  "namespace":schema}
        print(json.dumps(evidence,indent=2)); (output/"concurrency_evidence.json").write_text(json.dumps(evidence,indent=2)+"\n")
        print("PASS independent append, snapshot isolation, overlapping update rejection and fresh replay")
        return evidence
    finally:
        if a is not None:a.close()
        if b is not None:b.close()
        c.close()

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--shared",action="store_true",help="Explicit opt-in for local PostgreSQL/S3 service profile")
    x=p.parse_args(); run(x.output,x.shared)
