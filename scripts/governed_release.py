"""Publish only validated dbt marts as an immutable, versioned DuckDB release."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import shutil
import tempfile

import duckdb
from publish_files import sha256, valid_id, schema, read_current, compare_source
from validate_dbt import MARTS, validate
from full_release import metric_document

ARTIFACTS=("governed.duckdb","dbt_manifest.json","run_results.json","input_release.json")
EXPECTED_COUNTS={("model","success"):19,("test","pass"):31}

def doc(path): return json.loads(path.read_text())
def digest(obj): return hashlib.sha256(json.dumps(obj,sort_keys=True,separators=(",",":")).encode()).hexdigest()
def normalized(metrics):
    return {k:str(v) if hasattr(v,"as_tuple") else v for k,v in metrics.items()}

def project_hash(project):
    """Hash actual versioned dbt sources, not dbt-generated output or user config."""
    inputs={}
    for p in sorted(project.rglob("*")):
        if p.is_file() and not set(p.relative_to(project).parts)&{"target","logs",".user.yml","__pycache__"}:
            if p.is_symlink(): raise ValueError("Unexpected project symlink")
            inputs[p.relative_to(project).as_posix()]=sha256(p)
    return digest({"files":inputs,"dbt_core":version("dbt-core"),
                   "adapter":version("dbt-duckdb"),"duckdb":duckdb.__version__})

def build_receipt(run):
    project=run/"project"; candidate=run/"candidate"
    return {"candidate_sha256":sha256(candidate/"edap.duckdb"),
            "input_sha256":sha256(candidate/"input_release.json"),
            "results_sha256":sha256(project/"target/run_results.json"),
            "manifest_sha256":sha256(project/"target/manifest.json"),
            "project_sha256":project_hash(project)}

def check_results(manifest,results):
    if (manifest["metadata"]["invocation_id"]!=results["metadata"]["invocation_id"]
            or manifest["metadata"]["dbt_version"]!=results["metadata"]["dbt_version"]):
        raise ValueError("dbt artifacts identify different invocations")
    nodes={k:v["resource_type"] for k,v in manifest["nodes"].items()
           if v["package_name"]=="edap_analytics" and v["resource_type"] in ("model","test")}
    rows=results["results"]
    ids=[r["unique_id"] for r in rows]
    if (set(ids)!=set(nodes) or len(ids)!=len(set(ids)) or
            Counter((nodes[r["unique_id"]],r["status"]) for r in rows)!=EXPECTED_COUNTS):
        raise ValueError("Incomplete or unsuccessful dbt build")

def check_build(run):
    receipt=build_receipt(run)
    if doc(run/"built.json")!=receipt: raise ValueError("Build evidence or candidate changed")
    target=run/"project/target"
    check_results(doc(target/"manifest.json"),doc(target/"run_results.json"))
    metrics=normalized(validate(run/"candidate/edap.duckdb"))
    return receipt,metrics

def verify_ready(run,request):
    receipt,metrics=check_build(run)
    ready={**request,**receipt,"metrics":metrics}
    if doc(run/"ready.json")!=ready: raise ValueError("Missing or inconsistent ready evidence")
    return ready

def table_meta(con,namespace):
    return {name:{"schema":schema(con,f"select * from {namespace}.{name}"),
                  "rows":con.execute(f"select count(*) from {namespace}.{name}").fetchone()[0]}
            for name in MARTS}

def check_catalog(con):
    tables=con.execute("""select table_schema,table_name,table_type
        from information_schema.tables where table_catalog=current_database()
        and table_schema not in ('information_schema','pg_catalog')""").fetchall()
    if set(tables)!={("analytics",name,"BASE TABLE") for name in MARTS}:
        raise ValueError("Release must contain exactly the approved analytical marts")

def compare_marts(con,left,right):
    if table_meta(con,left)!=table_meta(con,right):
        raise ValueError("Release schema or row count mismatch")
    for name in MARTS:
        diff=con.execute(f"""select count(*) from (
           (select * from {left}.{name} except all select * from {right}.{name})
           union all
           (select * from {right}.{name} except all select * from {left}.{name}))""").fetchone()[0]
        if diff: raise ValueError(f"Published mart differences: {name}: {diff}")

def verify_release(folder,expected_hash=None):
    if folder.is_symlink() or not folder.is_dir(): raise ValueError("Invalid release directory")
    manifest_path=folder/"manifest.json"
    if manifest_path.is_symlink(): raise ValueError("Manifest symlink not allowed")
    if expected_hash and sha256(manifest_path)!=expected_hash:
        raise ValueError("Governed manifest hash mismatch")
    manifest=doc(manifest_path)
    if manifest["manifest_version"]!=1 or manifest["kind"]!="edap_governed_analytics_v1":
        raise ValueError("Unsupported governed release manifest")
    if set(manifest["files"])!=set(ARTIFACTS) or {p.name for p in folder.iterdir()}!=set(ARTIFACTS)|{"manifest.json"}:
        raise ValueError("Unexpected release files")
    for name,meta in manifest["files"].items():
        p=folder/name
        if p.is_symlink() or not p.is_file() or p.stat().st_size!=meta["bytes"] or sha256(p)!=meta["sha256"]:
            raise ValueError(f"Governed artifact integrity failure: {name}")
    if manifest["release_id"]!="gov-"+digest(manifest["identity"]):
        raise ValueError("Inconsistent governed release identity")
    check_results(doc(folder/"dbt_manifest.json"),doc(folder/"run_results.json"))
    source=doc(folder/"input_release.json")
    if (source["release_id"]!=manifest["identity"]["input_release_id"]
            or source["manifest_sha256"]!=manifest["identity"]["input_manifest_sha256"]
            or source["metrics"]!=manifest["metrics"]):
        raise ValueError("Inconsistent input provenance")
    with duckdb.connect(str(folder/"governed.duckdb"),read_only=True) as con:
        check_catalog(con)
        if table_meta(con,"analytics")!=manifest["datasets"]: raise ValueError("Governed relation mismatch")
    return manifest

def current(root):
    p=doc(root/"CURRENT.json")
    if set(p)!={"release_id","manifest_sha256"}: raise ValueError("Invalid governed pointer")
    folder=root/valid_id(p["release_id"])
    m=verify_release(folder,p["manifest_sha256"])
    if m["release_id"]!=folder.name: raise ValueError("Pointer identity mismatch")
    return folder,m

def fsync_dir(folder):
    fd=os.open(folder,os.O_RDONLY|os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)

def atomic_pointer(root,pointer):
    fd,path=tempfile.mkstemp(prefix=".current-",dir=root)
    try:
        with os.fdopen(fd,"w") as f:
            json.dump(pointer,f,sort_keys=True); f.write("\n"); f.flush(); os.fsync(f.fileno())
        os.replace(path,root/"CURRENT.json")
        fsync_dir(root)
    finally: Path(path).unlink(missing_ok=True)

def publish(run,request,workdir,root,failpoint=None):
    """Called under the per-run lock. Lock order: run -> ingestion -> governed."""
    # Writer-only dependencies are not needed for a verified read-only serving process.
    from run_pipeline import writer_lock, connect, checkpoint
    root=root.resolve(); workdir=workdir.resolve(); run=run.resolve()
    if any(root==p or root in p.parents or p in root.parents for p in (workdir,run.parent)):
        raise ValueError("Governed releases require a separate root")
    ready=verify_ready(run,request)
    source=doc(run/"candidate/input_release.json")
    candidate=run/"candidate/edap.duckdb"
    release_identity={"input_release_id":source["release_id"],
                      "input_manifest_sha256":source["manifest_sha256"],
                      "project_sha256":ready["project_sha256"]}
    release_id="gov-"+digest(release_identity)
    with writer_lock(workdir):
        src_dir,src=read_current(workdir/"parquet_releases")
        with connect(workdir,True) as con:
            base,fence,last=checkpoint(con)
            pending=con.execute("select count(*) from edap_meta.pipeline_batches where status in ('landing','landed','committed')").fetchone()[0]
            if (pending or src_dir.name!=request["release_id"] or src_dir.name!=source["release_id"]
                    or sha256(src_dir/"manifest.json")!=source["manifest_sha256"]
                    or src["base_manifest_sha256"]!=base or src["commit_batch_id"]!=last
                    or src["watermark"]!=fence.isoformat() or src["metrics"]!=metric_document(con)
                    or src["metrics"]!=source["metrics"]):
                raise ValueError("Source advanced or is not fully published")
            compare_source(con,src_dir,src)
        with writer_lock(root):
            final=root/release_id
            if (root/"CURRENT.json").exists():
                _,previous=current(root)
                previous_fence=datetime.fromisoformat(previous["watermark"])
                if previous_fence>fence or (previous_fence==fence and previous["release_id"]!=release_id):
                    raise ValueError("Stale source or competing same-fence release")
            tmp=None
            try:
                if not final.exists():
                    tmp=Path(tempfile.mkdtemp(prefix=".candidate-",dir=root))
                    with duckdb.connect(str(tmp/"governed.duckdb")) as con:
                        con.execute("SET TimeZone='UTC'; SET memory_limit='512MB'; SET threads=2")
                        con.execute("ATTACH ? AS candidate (READ_ONLY)",[str(candidate)])
                        con.execute("CREATE SCHEMA analytics")
                        for name in MARTS:
                            con.execute(f"CREATE TABLE analytics.{name} AS SELECT * FROM candidate.dbt_analytics.{name}")
                        check_catalog(con)
                        compare_marts(con,"analytics","candidate.dbt_analytics")
                        datasets=table_meta(con,"analytics")
                        con.execute("DETACH candidate")
                    shutil.copyfile(run/"project/target/manifest.json",tmp/"dbt_manifest.json")
                    shutil.copyfile(run/"project/target/run_results.json",tmp/"run_results.json")
                    shutil.copyfile(run/"candidate/input_release.json",tmp/"input_release.json")
                    manifest={"manifest_version":1,"kind":"edap_governed_analytics_v1",
                              "release_id":release_id,"identity":release_identity,
                              "watermark":fence.isoformat(),"created_at":datetime.now(timezone.utc).isoformat(),
                              "run_id":request["run_id"],"ready_sha256":sha256(run/"ready.json"),
                              "candidate_sha256":ready["candidate_sha256"],"metrics":ready["metrics"],
                              "datasets":datasets,"files":{n:{"bytes":(tmp/n).stat().st_size,"sha256":sha256(tmp/n)} for n in ARTIFACTS}}
                    (tmp/"manifest.json").write_text(json.dumps(manifest,sort_keys=True,indent=2)+"\n")
                    verify_release(tmp)
                    for p in tmp.iterdir():
                        with p.open("rb") as f: os.fsync(f.fileno())
                    fsync_dir(tmp)
                    tmp.rename(final); fsync_dir(root)
                manifest=verify_release(final)
                if manifest["identity"]!=release_identity or manifest["metrics"]!=ready["metrics"]:
                    raise ValueError("Existing release does not match candidate identity")
                with duckdb.connect(str(final/"governed.duckdb"),read_only=True) as con:
                    con.execute("ATTACH ? AS candidate (READ_ONLY)",[str(candidate)])
                    compare_marts(con,"analytics","candidate.dbt_analytics")
                observed=build_receipt(run)
                if observed!={k:ready[k] for k in observed}:
                    raise ValueError("Candidate changed during publication")
                if failpoint=="after_rename": raise RuntimeError("Injected failure before pointer update")
                pointer={"release_id":release_id,"manifest_sha256":sha256(final/"manifest.json")}
                atomic_pointer(root,pointer)
                if failpoint=="after_pointer": raise RuntimeError("Injected failure after pointer update")
                return pointer
            finally:
                if tmp is not None and tmp.exists(): shutil.rmtree(tmp)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,required=True)
    a=p.parse_args()
    location,m=current(a.root.resolve())
    with duckdb.connect(str(location/"governed.duckdb"),read_only=True) as con:
        print(location.name,con.execute("select * from analytics.business_kpis").fetchone())
    print("VERIFIED",len(m["datasets"]),"marts",len(m["metrics"]),"metrics")
