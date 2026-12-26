"""Fresh Chapter 5 -> five local workflow tasks -> governed release, replay and failure tests."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from test_ch06_dbt import ROOT, sha256, duckdb
from run_pipeline import initialize
from governed_release import current, publish, verify_release
from workflow_step import run_dir, own_run, identity
sys.path.insert(0,str(ROOT/"fixtures"))
from ch05_integrated_batches import make_batches

def check(raw,output):
    output.mkdir(parents=True,exist_ok=False)
    work=output/"ingestion"; runs=output/"runs"; root=output/"governed"
    first,_,second,*_=make_batches(raw,output/"batches")
    initialize(raw,work)
    env={**os.environ,"EDAP_INGESTION_WORKDIR":str(work),"EDAP_RUN_ROOT":str(runs),
         "EDAP_GOVERNED_RELEASE_ROOT":str(root)}
    def configure(batch,run_id):
        env.update(EDAP_BATCH_DIR=str(batch),EDAP_RUN_ID=run_id)
        return run_dir(runs,run_id)
    def call(stage,ok=True):
        r=subprocess.run([sys.executable,str(ROOT/"scripts/workflow_step.py"),stage],env=env)
        assert (r.returncode==0)==ok,(stage,r.returncode)
    def source_state():
        return sha256(work/"ingestion.duckdb"),sha256(work/"parquet_releases/CURRENT.json")
    def gate(batch,run_id):
        run=configure(batch,run_id)
        for stage in ("ingest","prepare","transform","validate"): call(stage)
        return run
    def inject(run,batch,run_id,point):
        with own_run(run):
            try: publish(run,identity(work,batch,run_id),work,root,failpoint=point)
            except RuntimeError as exc:
                assert "Injected failure" in str(exc),str(exc)
            else: raise AssertionError("Failure injection did not trigger")
    r1=configure(first,"manual__first")
    for stage in ("ingest","prepare","transform"): call(stage)
    call("publish",False)
    assert not (root/"CURRENT.json").exists()
    call("validate")
    source1=source_state()
    call("publish")
    f1,m1=current(root); ptr1=(root/"CURRENT.json").read_bytes()
    filehash1=sha256(f1/"governed.duckdb")
    assert source_state()==source1
    call("publish")
    assert (root/"CURRENT.json").read_bytes()==ptr1
    with duckdb.connect(str(f1/"governed.duckdb"),read_only=True) as old:
        old_values=old.execute("select * from analytics.business_kpis").fetchone()
        try: old.execute("update analytics.business_kpis set net_sales=0")
        except duckdb.Error: pass
        else: raise AssertionError("Released DB accepted write via read-only connection")
        r2=gate(second,"manual__second")
        source2=source_state()
        with duckdb.connect(str(r2/"candidate/edap.duckdb")) as con:
            con.execute("update dbt_analytics.business_kpis set net_sales=0")
        call("publish",False)
        assert (root/"CURRENT.json").read_bytes()==ptr1
        call("transform"); call("validate")
        with (root/".writer.lock").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            call("publish",False)
            fcntl.flock(lock,fcntl.LOCK_UN)
        assert (root/"CURRENT.json").read_bytes()==ptr1
        inject(r2,second,"manual__second","after_rename")
        assert (root/"CURRENT.json").read_bytes()==ptr1
        assert len([p for p in root.iterdir() if p.is_dir() and p.name.startswith("gov-")])==2
        inject(r2,second,"manual__second","after_pointer")
        f2,m2=current(root); ptr2=(root/"CURRENT.json").read_bytes()
        assert f1!=f2 and not (r2/"published.json").exists()
        call("publish")
        assert (root/"CURRENT.json").read_bytes()==ptr2
        assert json.loads((r2/"published.json").read_text())["release_id"]==f2.name
        assert source_state()==source2 and sha256(f1/"governed.duckdb")==filehash1
        assert old.execute("select * from analytics.business_kpis").fetchone()==old_values
        with duckdb.connect(str(f2/"governed.duckdb"),read_only=True) as new:
            new_values=new.execute("select * from analytics.business_kpis").fetchone()
            assert new_values!=old_values
            assert str(new.execute("select net_sales from analytics.business_kpis").fetchone()[0])=="36336397.55"
        print("PASS old reader stable; new source fence published; pointer failures recovered",f1.name,f2.name)
    configure(first,"manual__first")
    call("publish",False)
    assert (root/"CURRENT.json").read_bytes()==ptr2
    # New run with identical source and project reuses exactly the immutable release.
    r3=gate(second,"manual__same_source_new_run")
    call("publish")
    assert (root/"CURRENT.json").read_bytes()==ptr2 and source_state()==source2
    assert json.loads((r3/"published.json").read_text())["release_id"]==f2.name
    corrupted=output/"corrupted-release"; shutil.copytree(f2,corrupted)
    with (corrupted/"run_results.json").open("a") as f: f.write("\n")
    try: verify_release(corrupted)
    except ValueError as exc: assert "artifact integrity failure" in str(exc)
    else: raise AssertionError("Corrupted release accepted")
    print("PASS 5-stage local workflow, readiness gate, hash tamper, contention, stale-source rejection, retry, cross-run idempotency, release integrity; Airflow scheduler NOT exercised")
    print("FIRST_METRICS",m1["metrics"])
    print("FINAL_METRICS",m2["metrics"])

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args(); check(a.input.resolve(),a.output.resolve())
