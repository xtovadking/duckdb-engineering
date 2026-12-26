"""Real loopback TCP HTTP service smoke; no external requests or identity provider."""
import argparse
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time
from urllib.request import Request,urlopen
from urllib.error import HTTPError,URLError

ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT),str(ROOT/"scripts")]
from api.auth import issue_lab_token
from governed_release import current
from publish_files import sha256

def run(root,output):
    output.mkdir(parents=True,exist_ok=False)
    release,_=current(root)
    before=(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    key=secrets.token_hex(32).encode()
    key_file=output/"jwt.key"
    fd=os.open(key_file,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"wb") as f:f.write(key)
    token=issue_lab_token("analyst-north",key)
    env={**os.environ,"EDAP_GOVERNED_ROOT":str(root),"EDAP_SCRATCH_ROOT":str(output/"scratch"),
         "EDAP_JWT_KEY_FILE":str(key_file)}
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
    command=[sys.executable,"-m","uvicorn","api.main:app_factory","--factory","--host","127.0.0.1",
             "--port",str(port),"--workers","1","--no-access-log"]
    p=None
    try:
        with (output/"server.log").open("w") as logs:
            p=subprocess.Popen(command,cwd=ROOT,env=env,stdout=logs,stderr=logs)
            base=f"http://127.0.0.1:{port}"
            def req(path,auth=False):
                q=Request(base+path,headers={"Authorization":"Bearer "+token} if auth else {})
                try:
                    with urlopen(q,timeout=2) as resp: return resp.status,json.loads(resp.read())
                except HTTPError as exc:return exc.code,json.loads(exc.read())
            for _ in range(100):
                if p.poll() is not None:raise RuntimeError("Server exited")
                try:
                    if req("/healthz")[0]==200:break
                except URLError:time.sleep(.05)
            else:raise RuntimeError("Server did not become ready")
            query="/v1/stores/S01/sales?start=2026-01-15&end=2026-01-22"
            ok,body=req(query,True)
            assert ok==200 and body=={"release_id":release.name,"store_id":"S01","sales_lines":7461,"net_sales":"2749671.69"}
            assert req(query)[0]==401 and req(query.replace("S01","S02"),True)[0]==403
    finally:
        if p is not None:
            p.terminate()
            try:p.wait(timeout=10)
            except subprocess.TimeoutExpired:p.kill();p.wait()
        key_file.unlink(missing_ok=True)
    raw=(output/"server.log").read_text()
    assert token not in raw and key.decode() not in raw and "2749671.69" not in raw
    assert before==(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    assert not list((output/"scratch").iterdir())
    report={"transport":"real TCP loopback HTTP","host":"127.0.0.1","authorized":body,
            "status_codes":[200,401,403],"access_log_disabled":True,"signing_key_removed":True,
            "secret_redaction_verified":True,"lifespan_cleanup":True,"source_unchanged":True}
    (output/"loopback_evidence.json").write_text(json.dumps(report,indent=2)+"\n")
    print("PASS actual loopback Uvicorn HTTP success, 401, 403 and shutdown")
    return report
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.governed_root.resolve(),a.output.resolve())
