"""Verify pinned readers, publication refusal, rollback and observability on a disposable copy."""
import argparse
from datetime import datetime, timezone
import json
import os
from contextlib import contextmanager
import socket
import subprocess
import time
from urllib.request import Request,urlopen
from urllib.error import HTTPError,URLError
from pathlib import Path
import secrets
import shutil
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
sys.path.insert(0,str(ROOT/"scripts"))
from api.auth import issue_lab_token
from governed_release import current,verify_release,atomic_pointer
from publish_files import sha256

QUERY="/v1/stores/S01/sales?start=2026-01-01&end=2026-01-02"

def hashes(root):
    return {str(p.relative_to(root)):sha256(p) for p in sorted(root.rglob("*")) if p.is_file()}

def run(root,output):
    if output.is_relative_to(root):raise ValueError("Output must be outside governed root")
    output.mkdir(parents=True,exist_ok=False)
    before=hashes(root)
    active,latest=current(root)
    candidates=[]
    for p in root.glob("gov-*"):
        m=verify_release(p)
        if m["watermark"]<latest["watermark"]:
            candidates.append((m["watermark"],p,m))
    if not candidates:raise ValueError("Two verified fixture releases required")
    _,prior,older=max(candidates,key=lambda x:x[0])
    assert older["watermark"]=="2026-01-26T00:00:00+00:00"
    assert latest["watermark"]=="2026-01-27T00:00:00+00:00"
    pointer=lambda p:{"release_id":p.name,"manifest_sha256":sha256(p/"manifest.json")}
    old_pointer,new_pointer=pointer(prior),pointer(active)
    clone=output/"governed-copy"
    shutil.copytree(root,clone)
    headers=lambda t:{"Authorization":"Bearer "+t}
    records=[]
    key_file=output/"jwt.key"
    key=secrets.token_hex(32).encode()
    fd=os.open(key_file,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"wb") as f:f.write(key)
    north=issue_lab_token("analyst-north",key)
    monitor=issue_lab_token("edap-monitor",key)
    as_of=datetime(2026,1,27,1,tzinfo=timezone.utc)
    events=[]
    process_number=0
    def request(base,path,token=None):
        req=Request(base+path,headers=headers(token) if token else {})
        try:
            with urlopen(req,timeout=3) as resp:return resp.status,resp.read().decode()
        except HTTPError as exc:return exc.code,exc.read().decode()
    def snapshot(base,release,amount,stage):
        status,body=request(base,QUERY,north)
        body=json.loads(body)
        assert status==200 and body=={"release_id":release,"store_id":"S01","sales_lines":1110,"net_sales":amount}
        records.append({"stage":stage,**body})
    def watch(expected):
        p=subprocess.run([sys.executable,str(ROOT/"scripts/monitor_release.py"),
                          "--governed-root",str(clone),"--max-age-seconds","86400",
                          "--as-of",as_of.isoformat()],capture_output=True,text=True,timeout=30)
        assert p.returncode==expected,(p.returncode,expected,p.stderr)
        events.extend(json.loads(line) for line in p.stderr.splitlines())
    @contextmanager
    def service(expect_refusal=False):
        nonlocal process_number
        process_number+=1
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
        base=f"http://127.0.0.1:{port}"
        env={**os.environ,"EDAP_GOVERNED_ROOT":str(clone),
             "EDAP_SCRATCH_ROOT":str(output/"scratch"),
             "EDAP_JWT_KEY_FILE":str(key_file)}
        log=output/f"service-{process_number}.log"
        with log.open("w") as f:
            p=subprocess.Popen([sys.executable,"-m","uvicorn","api.main:app_factory","--factory",
                                "--host","127.0.0.1","--port",str(port),"--workers","1","--no-access-log"],
                               cwd=ROOT,env=env,stdout=f,stderr=f)
            try:
                for _ in range(200):
                    if p.poll() is not None:
                        if expect_refusal:
                            assert p.returncode!=0 and "Governed manifest hash mismatch" in log.read_text()
                            break
                        raise RuntimeError("Service startup failed")
                    try:
                        if request(base,"/healthz")[0]==200:
                            assert not expect_refusal,"Invalid release admitted"
                            break
                    except URLError:time.sleep(.05)
                else:raise RuntimeError("Startup timeout")
                yield base
            finally:
                if p.poll() is None:
                    p.terminate()
                    try:p.wait(timeout=10)
                    except subprocess.TimeoutExpired:p.kill();p.wait()
        raw=log.read_text()
        assert north not in raw and monitor not in raw and key.decode() not in raw
        events.extend(json.loads(line) for line in raw.splitlines() if line.startswith("{"))
        log.unlink()
    try:
        atomic_pointer(clone,old_pointer)
        with service() as old_service:
            snapshot(old_service,prior.name,"412326.28","initial")
            watch(2)
            atomic_pointer(clone,new_pointer)
            watch(0)
            snapshot(old_service,prior.name,"412326.28","old_reader_after_publish")
            # Corrupt only the disposable pointer; the running reader stays pinned.
            atomic_pointer(clone,{**new_pointer,"manifest_sha256":"0"*64})
            watch(1)
            with service(expect_refusal=True):
                records.append({"stage":"invalid_pointer","startup":"rejected"})
            snapshot(old_service,prior.name,"412326.28","old_reader_after_refusal")
            atomic_pointer(clone,new_pointer)
            with service() as replacement:
                assert json.loads(request(replacement,"/healthz")[1])=={"status":"ready"}
                snapshot(replacement,active.name,"412324.28","replacement")
                assert request(replacement,QUERY)[0]==401
                assert request(replacement,QUERY.replace("S01","S02"),north)[0]==403
                assert request(replacement,"/metrics",north)[0]==403
                status,body=request(replacement,"/metrics",monitor)
                assert status==200 and 'edap_queries_total{outcome="success"} 1.0' in body
                (output/"metrics.prom").write_text(body)
                atomic_pointer(clone,old_pointer)
                watch(2)
                snapshot(replacement,active.name,"412324.28","new_reader_after_rollback")
            with service() as rolled_back:
                snapshot(rolled_back,prior.name,"412326.28","rolled_back")
            atomic_pointer(clone,new_pointer)
            watch(0)
        with service() as recovered:
            snapshot(recovered,active.name,"412324.28","restored")
        assert hashes(root)==before
        assert hashes(clone)==before
        raw_events="".join(json.dumps(e)+"\n" for e in events)
        assert north not in raw_events and monitor not in raw_events
        (output/"events.jsonl").write_text(raw_events)
        result={"stages":records,"source_unchanged":True,"copy_restored":True,
                "monitor_exit_codes":[2,0,1,2,0],"simulated_clock":as_of.isoformat(),
                "metrics_authenticated":True,"tokens_absent_from_logs":True}
        (output/"acceptance.json").write_text(json.dumps(result,indent=2)+"\n")
        print(json.dumps(result))
    finally:
        key_file.unlink(missing_ok=True)
        shutil.rmtree(clone)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    run(a.governed_root.resolve(),a.output.resolve())
