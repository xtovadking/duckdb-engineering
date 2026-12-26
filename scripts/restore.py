"""Backup/restore an immutable EDAP governed serving release; never overwrite a root."""
import argparse
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import re
import shutil

import duckdb
from governed_release import ARTIFACTS,current,verify_release,doc,atomic_pointer,fsync_dir
from publish_files import sha256,valid_id

def separate(source,dest):
    source,dest=source.resolve(),dest.resolve()
    if source.is_relative_to(dest) or dest.is_relative_to(source):
        raise ValueError("Backup/restore target must be separate from source")
    return source,dest

def reserve(dest):
    # Caller must control the destination parent; mkdir is exclusive.
    dest.parent.mkdir(parents=True,exist_ok=True)
    dest.mkdir(mode=0o700,exist_ok=False)
    fsync_dir(dest.parent)

def write_json(path,payload):
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"w") as f:
        json.dump(payload,f,sort_keys=True,indent=2)
        f.write("\n");f.flush();os.fsync(f.fileno())

def copy_release(source,dest):
    dest.mkdir(mode=0o700)
    for name in (*ARTIFACTS,"manifest.json"):
        src=source/name
        if src.is_symlink() or not src.is_file():raise ValueError("Invalid source artifact")
        fd=os.open(dest/name,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        with os.fdopen(fd,"wb") as out,src.open("rb") as f:
            shutil.copyfileobj(f,out);out.flush();os.fsync(out.fileno())
    fsync_dir(dest)

def validate_backup(root,receipt_sha256):
    if not re.fullmatch(r"[0-9a-f]{64}",receipt_sha256):raise ValueError("Invalid trusted receipt digest")
    path=root/"BACKUP.json"
    if path.is_symlink() or not path.is_file() or sha256(path)!=receipt_sha256:
        raise ValueError("Backup receipt hash mismatch")
    receipt=doc(path)
    if set(receipt)!={"format","pointer","watermark","duckdb_version","created_at_utc"} or receipt["format"]!="edap_serving_backup_v1":
        raise ValueError("Invalid backup format")
    pointer=receipt["pointer"]
    if set(pointer)!={"release_id","manifest_sha256"} or not re.fullmatch(r"[0-9a-f]{64}",pointer["manifest_sha256"]):
        raise ValueError("Invalid backup pointer")
    rid=valid_id(pointer["release_id"])
    if {p.name for p in root.iterdir()}!={rid,"BACKUP.json"}:
        raise ValueError("Unexpected backup contents")
    folder=root/rid
    manifest=verify_release(folder,pointer["manifest_sha256"])
    if manifest["release_id"]!=rid or manifest["watermark"]!=receipt["watermark"]:
        raise ValueError("Backup provenance mismatch")
    return receipt,folder

def backup(root,dest):
    root,dest=separate(root,dest)
    release,manifest=current(root)
    pointer={"release_id":release.name,"manifest_sha256":sha256(release/"manifest.json")}
    # Immutable retained source must stay available until copy is complete.
    reserve(dest)
    try:
        copy_release(release,dest/release.name)
        verify_release(dest/release.name,pointer["manifest_sha256"])
        receipt={"format":"edap_serving_backup_v1","pointer":pointer,
                 "watermark":manifest["watermark"],"duckdb_version":duckdb.__version__,
                 "created_at_utc":datetime.now(timezone.utc).isoformat()}
        write_json(dest/"BACKUP.json",receipt)
        fsync_dir(dest);fsync_dir(dest.parent)
        digest=sha256(dest/"BACKUP.json")
        validate_backup(dest,digest)
        return {**receipt,"receipt_sha256":digest}
    except Exception:
        shutil.rmtree(dest);fsync_dir(dest.parent);raise

def restore(backup_root,dest,receipt_sha256,failpoint=None):
    backup_root,dest=separate(backup_root,dest)
    receipt,release=validate_backup(backup_root,receipt_sha256)
    pointer=receipt["pointer"]
    reserve(dest)
    try:
        copy_release(release,dest/release.name)
        verify_release(dest/release.name,pointer["manifest_sha256"])
        fsync_dir(dest)
        if failpoint=="before_pointer":raise RuntimeError("Injected restore interruption")
        # Only publish the validated copy. A crash before this point leaves no CURRENT.
        atomic_pointer(dest,pointer)
        restored,manifest=current(dest)
        assert restored.name==release.name
        return {"release_id":restored.name,"manifest_sha256":pointer["manifest_sha256"],
                "watermark":manifest["watermark"],"metrics":manifest["metrics"]}
    except Exception:
        shutil.rmtree(dest);fsync_dir(dest.parent);raise

def main():
    p=argparse.ArgumentParser(description=__doc__)
    s=p.add_subparsers(dest="mode",required=True)
    b=s.add_parser("backup");b.add_argument("--governed-root",type=Path,required=True);b.add_argument("--backup-dir",type=Path,required=True)
    r=s.add_parser("restore");r.add_argument("--backup-dir",type=Path,required=True);r.add_argument("--restore-root",type=Path,required=True);r.add_argument("--receipt-sha256",required=True)
    a=p.parse_args()
    result=backup(a.governed_root,a.backup_dir) if a.mode=="backup" else restore(a.backup_dir,a.restore_root,a.receipt_sha256)
    print(json.dumps(result,indent=2))
if __name__=="__main__":main()
