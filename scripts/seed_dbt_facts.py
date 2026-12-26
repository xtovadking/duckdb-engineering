"""Seed a new private dbt candidate with compatible facts from a pinned older release."""
import argparse
import json
from pathlib import Path
from datetime import datetime
import duckdb
from publish_files import verify_release, verified_paths, canonical_projection, schema

KEYS={"fact_sales":("order_id","line_number"),"fact_inventory_movements":("movement_id",)}

def seed(db, release, manifest_sha256):
    db=db.resolve(); release=release.resolve()
    record=json.loads((db.parent/"input_release.json").read_text())
    with duckdb.connect(str(db)) as con:
        con.execute("SET TimeZone='UTC'")
        m=verify_release(release,con,expected_hash=manifest_sha256)
        base,fence,last=con.execute("select base_manifest_sha256,watermark,last_batch_id from edap_meta.pipeline_checkpoint").fetchone()
        if (m["pipeline_kind"]!="edap_incremental_v1" or m["base_manifest_sha256"]!=base
                or datetime.fromisoformat(m["watermark"])>=fence
                or m["release_id"]!=release.name):
            raise ValueError("Seed must identify an older compatible ingestion release")
        old_batch=m["commit_batch_id"]
        if old_batch is not None and con.execute("select status,watermark from edap_meta.pipeline_batches where batch_id=?", [old_batch]).fetchone()!=("published",datetime.fromisoformat(m["watermark"])):
            raise ValueError("Seed not recognized in the candidate's published history")
        con.execute("BEGIN")
        counts={}
        try:
            con.execute("create schema if not exists dbt_analytics")
            for name,keys in KEYS.items():
                dest=f"dbt_analytics.{name}"; current=f"analytics.{name}"
                cols=schema(con,f"select * from {current}")
                fields=canonical_projection(cols)
                files=verified_paths(release,name,m["datasets"][name]["files"])
                con.execute(f"create table {dest} as select {fields} from read_parquet(?,hive_partitioning=true)",[files])
                if schema(con,f"select * from {dest}")!=cols:
                    raise ValueError(f"Seed types incompatible: {name}")
                keylist=", ".join(keys); conditions=" and ".join(f"t.{k}=s.{k}" for k in keys)
                nullkeys=" or ".join(f"{k} is null" for k in keys)
                if con.execute(f"select count(*) from (select {keylist} from {dest} group by {keylist} having count(*)>1)").fetchone()[0] or con.execute(f"select count(*) from {dest} where {nullkeys} or source_version is null").fetchone()[0]:
                    raise ValueError(f"Seed key/version invalid: {name}")
                changed=" or ".join(f's."{c[0]}" is distinct from t."{c[0]}"' for c in cols)
                bad=con.execute(f"""select count(*) from {dest} t left join {current} s on {conditions}
                    where s.{keys[0]} is null or s.source_version<t.source_version
                       or (s.source_version=t.source_version and ({changed}))""").fetchone()[0]
                if bad: raise ValueError(f"Seed not a compatible predecessor: {name}; full rebuild required")
                counts[name]=dict(zip(("inserts","updates"),con.execute(f"""select count(*) filter(where t.{keys[0]} is null),
                   count(*) filter(where t.{keys[0]} is not null and s.source_version>t.source_version)
                   from {current} s left join {dest} t on {conditions}""").fetchone()))
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK"); raise
    out={"input_release_id":record["release_id"],"seed_release_id":m["release_id"],
         "seed_manifest_sha256":manifest_sha256,"expected_changes":counts}
    (db.parent/"seed_release.json").write_text(json.dumps(out,indent=2,sort_keys=True)+"\n")
    print(out)
    return counts

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--database",type=Path,required=True)
    p.add_argument("--release",type=Path,required=True)
    p.add_argument("--manifest-sha256",required=True)
    a=p.parse_args(); seed(a.database,a.release,a.manifest_sha256)
