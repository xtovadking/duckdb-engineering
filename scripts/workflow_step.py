"""Execute one EDAP orchestration stage, with run-isolated artifacts and receipts."""
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

os.environ["RUNTIME__DLTHUB_TELEMETRY"]="false"
from run_pipeline import ROOT, run_batch, delta_manifest, status
from prepare_dbt import prepare
from governed_release import build_receipt, check_build, publish

def atomic_json(path,doc):
    fd,tmp=tempfile.mkstemp(prefix=".receipt-",dir=path.parent)
    try:
        with os.fdopen(fd,"w") as f:
            json.dump(doc,f,indent=2,sort_keys=True); f.write("\n"); f.flush(); os.fsync(f.fileno())
        os.replace(tmp,path)
    finally: Path(tmp).unlink(missing_ok=True)

@contextmanager
def own_run(run):
    run.mkdir(parents=True,exist_ok=True)
    with (run/".run.lock").open("a") as f:
        fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try: yield
        finally: fcntl.flock(f,fcntl.LOCK_UN)

def file_doc(p): return json.loads(p.read_text())

def run_dir(root,run_id):
    return root/hashlib.sha256(("edap_daily:"+run_id).encode()).hexdigest()

def identity(workdir,batch_dir,run_id):
    batch,_,_=delta_manifest(batch_dir)
    return {"run_id":run_id,"workdir":str(workdir),"batch_dir":str(batch_dir),
            "batch_id":batch,"release_id":"batch-"+batch}

def step(stage,workdir,batch_dir,runs,run_id,governed_root=None):
    workdir,batch_dir,runs=(p.resolve() for p in (workdir,batch_dir,runs))
    if runs==workdir or workdir in runs.parents or runs in workdir.parents:
        raise ValueError("Runs must use a separate directory from ingestion")
    run=run_dir(runs,run_id)
    with own_run(run):
        request=identity(workdir,batch_dir,run_id); request_file=run/"request.json"
        if request_file.exists():
            if file_doc(request_file)!=request: raise ValueError("Run input identity changed")
        elif stage=="ingest": atomic_json(request_file,request)
        else: raise ValueError("Ingestion not started")
        if stage=="ingest":
            result=run_batch(batch_dir,workdir)
            if result["batch_id"]!=request["batch_id"] or status(workdir)["serving_release"]!=request["release_id"]:
                raise ValueError("Requested batch is not the current committed release")
            atomic_json(run/"ingested.json",request)
            print("INGESTED",request["release_id"],result["status"]); return run
        if file_doc(run/"ingested.json")!=request: raise ValueError("Missing ingestion receipt")
        candidate=run/"candidate"; db=candidate/"edap.duckdb"; record=candidate/"input_release.json"
        if stage=="prepare":
            if not candidate.exists():
                tmp=run/"candidate.tmp"
                if tmp.exists(): shutil.rmtree(tmp)
                prepare(workdir,tmp)
                if file_doc(tmp/"input_release.json")["release_id"]!=request["release_id"]:
                    shutil.rmtree(tmp); raise ValueError("Ingestion advanced before snapshot")
                tmp.rename(candidate)
            if not db.is_file() or file_doc(record)["release_id"]!=request["release_id"]:
                raise ValueError("Candidate identity mismatch")
            print("PREPARED",db); return run
        if not db.is_file() or file_doc(record)["release_id"]!=request["release_id"]:
            raise ValueError("Candidate identity mismatch")
        project=run/"project"; ready=run/"ready.json"; built=run/"built.json"
        if stage=="transform":
            ready.unlink(missing_ok=True); built.unlink(missing_ok=True)
            if not project.exists():
                tmp=run/"project.tmp"
                if tmp.exists(): shutil.rmtree(tmp)
                shutil.copytree(ROOT/"analytics",tmp,ignore=shutil.ignore_patterns("target","logs",".user.yml"))
                tmp.rename(project)
            env={**os.environ,"EDAP_DBT_DATABASE":str(db)}
            subprocess.run([sys.executable,str(ROOT/"scripts/run_dbt_local.py"),"build",
                            "--project-dir",str(project),"--profiles-dir",str(project)],
                           env=env,check=True)
            atomic_json(built,build_receipt(run))
            print("TRANSFORMED",db); return run
        if stage=="validate":
            ready.unlink(missing_ok=True)
            receipt,metrics=check_build(run)
            atomic_json(ready,{**request,**receipt,"metrics":metrics})
            print("VALIDATED",ready); return run
        if stage=="publish":
            if governed_root is None: raise ValueError("Governed release root is required")
            pointer=publish(run,request,workdir,Path(governed_root))
            atomic_json(run/"published.json",pointer)
            print("PUBLISHED",pointer); return run
        raise ValueError("Unknown stage")

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage",choices=("ingest","prepare","transform","validate","publish"))
    a=p.parse_args()
    step(a.stage,Path(os.environ["EDAP_INGESTION_WORKDIR"]),Path(os.environ["EDAP_BATCH_DIR"]),
         Path(os.environ["EDAP_RUN_ROOT"]),os.environ["EDAP_RUN_ID"],
         os.environ.get("EDAP_GOVERNED_RELEASE_ROOT"))
