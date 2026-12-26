"""Verify retained release backup, corrupt backup refusal, interrupted restore and service restart."""
import argparse
import json
from pathlib import Path
import shutil
import sys
from time import perf_counter

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from restore import backup,restore
from governed_release import current
from publish_files import sha256
from test_api_loopback import run as service_smoke

def run(root,output):
    if output.is_relative_to(root):raise ValueError("Output must be outside source")
    output.mkdir(parents=True,exist_ok=False)
    release,original=current(root)
    before=(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    backup_dir=output/"backup"
    started=perf_counter()
    receipt=backup(root,backup_dir)
    backup_seconds=perf_counter()-started
    digest=receipt["receipt_sha256"]
    negatives={}
    def must_refuse(name,action,dest,exc_type):
        try:action()
        except exc_type:negatives[name]="rejected"
        else:raise AssertionError(name+" unexpectedly accepted")
        assert not dest.exists()
    bad=output/"corrupt"
    shutil.copytree(backup_dir,bad)
    db=bad/release.name/"governed.duckdb"
    with db.open("r+b") as f:
        first=f.read(1);f.seek(0);f.write(bytes([first[0]^1]))
    must_refuse("corrupted_database",lambda:restore(bad,output/"bad_restore",digest),output/"bad_restore",ValueError)
    shutil.rmtree(bad)
    must_refuse("wrong_receipt",lambda:restore(backup_dir,output/"bad_receipt","0"*64),output/"bad_receipt",ValueError)
    must_refuse("interrupted_before_pointer",lambda:restore(backup_dir,output/"interrupted",digest,"before_pointer"),output/"interrupted",RuntimeError)
    restored_root=output/"restored"
    started=perf_counter()
    restored=restore(backup_dir,restored_root,digest)
    restore_seconds=perf_counter()-started
    smoke=service_smoke(restored_root,output/"http")
    elapsed=perf_counter()-started
    assert elapsed<=900
    assert restored["metrics"]==original["metrics"] and restored["release_id"]==release.name
    assert sha256(restored_root/release.name/"governed.duckdb")==before[1]
    try:restore(backup_dir,restored_root,digest)
    except FileExistsError:negatives["existing_restore_root"]="rejected"
    else:raise AssertionError("Overwrite allowed")
    assert current(restored_root)[0].name==release.name
    assert before==(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    result={"release_id":release.name,"receipt_sha256":digest,"watermark":restored["watermark"],
            "metrics":restored["metrics"],"backup_seconds":round(backup_seconds,4),
            "restore_seconds":round(restore_seconds,4),
            "restore_plus_service_smoke_seconds":round(elapsed,4),
            "rto_lab_budget_seconds":900,"rpo_scope":"latest backed-up governed release",
            "negatives":negatives,"database_byte_identical":True,"source_unchanged":True,
            "service_smoke":smoke}
    (output/"recovery_evidence.json").write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps(result,indent=2))

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.governed_root.resolve(),a.output.resolve())
