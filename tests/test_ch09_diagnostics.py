"""Controlled local startup diagnostics and recovery, with no credentials saved."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from diagnose_service import diagnose
from governed_release import current,atomic_pointer
from publish_files import sha256

def run(root,output):
    if output.is_relative_to(root):raise ValueError("Output must be outside governed root")
    output.mkdir(parents=True,exist_ok=False)
    release,_=current(root)
    before=(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    key_file=output/"lab.key"
    key=secrets.token_hex(32)
    fd=os.open(key_file,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"w") as f:f.write(key)
    old_env=os.environ.get("EDAP_JWT_KEY_FILE")
    os.environ["EDAP_JWT_KEY_FILE"]=str(key_file)
    copy=output/"copy"
    shutil.copytree(root,copy)
    results={}
    def probe(name,source=root,scratch=output/"scratch",expected=0,stage=None):
        code,report=diagnose(source,scratch,True)
        assert code==expected and report.get("failed_stage")==stage,(name,report)
        assert key not in json.dumps(report)
        results[name]=report
    try:
        probe("ready")
        key_file.chmod(0o644)
        probe("unsafe_key",expected=1,stage="signing_key")
        key_file.chmod(0o600)
        probe("nested_scratch",scratch=root/"not-created",expected=1,stage="restricted_reader")
        probe("missing_release",source=output/"missing",expected=1,stage="release_verification")
        pointer=json.loads((copy/"CURRENT.json").read_text())
        atomic_pointer(copy,{**pointer,"manifest_sha256":"0"*64})
        probe("invalid_manifest",source=copy,expected=1,stage="release_verification")
        atomic_pointer(copy,pointer)
        probe("recovered",source=copy)
        assert before==(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
        assert not (root/"not-created").exists()
        (output/"diagnostics.json").write_text(json.dumps(results,indent=2)+"\n")
        print("PASS ready, four failures, restored readiness, unchanged source")
    finally:
        shutil.rmtree(copy)
        key_file.unlink(missing_ok=True)
        if old_env is None:os.environ.pop("EDAP_JWT_KEY_FILE",None)
        else:os.environ["EDAP_JWT_KEY_FILE"]=old_env

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.governed_root.resolve(),a.output.resolve())
