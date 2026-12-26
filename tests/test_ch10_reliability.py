"""Bounded local HTTP load, admission-control, alert and abrupt restart exercise."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import http.client
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import threading
from time import perf_counter,sleep

from prometheus_client.parser import text_string_to_metric_families
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT),str(ROOT/"scripts")]
from api.auth import issue_lab_token
from governed_release import current
from publish_files import sha256

QUERY="/v1/stores/S01/sales?start=2026-01-15&end=2026-01-22"

def percentile(samples,q):
    return sorted(samples)[math.ceil(q*len(samples))-1] if samples else None

def request(port,path,token=None):
    headers={"Authorization":"Bearer "+token} if token else {}
    start=perf_counter()
    conn=http.client.HTTPConnection("127.0.0.1",port,timeout=5)
    try:
        conn.request("GET",path,headers=headers)
        response=conn.getresponse()
        body=response.read().decode()
        return response.status,body,response.getheader("Retry-After"),(perf_counter()-start)*1000
    except (OSError,http.client.HTTPException):
        return 0,"",None,(perf_counter()-start)*1000
    finally:conn.close()

@contextmanager
def server(root,output,keyfile,port=None):
    output.mkdir(mode=0o700)
    if port is None:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
    env={**os.environ,"EDAP_GOVERNED_ROOT":str(root),"EDAP_SCRATCH_ROOT":str(output/"scratch"),
         "EDAP_JWT_KEY_FILE":str(keyfile)}
    cmd=[sys.executable,"-m","uvicorn","api.main:app_factory","--factory","--host","127.0.0.1",
         "--port",str(port),"--workers","1","--no-access-log"]
    p=None
    try:
        with (output/"server.log").open("w") as out:
            p=subprocess.Popen(cmd,cwd=ROOT,env=env,stdout=out,stderr=out)
            for _ in range(200):
                if p.poll() is not None:raise RuntimeError("Service startup failed")
                status,body,_,_=request(port,"/healthz")
                if status==200 and json.loads(body)=={"status":"ready"}:break
                sleep(.05)
            else:raise RuntimeError("Service startup timeout")
            yield p,port
    finally:
        if p is not None and p.poll() is None:
            p.terminate()
            try:p.wait(timeout=10)
            except subprocess.TimeoutExpired:p.kill();p.wait()

def sample_metrics(port,monitor):
    status,body,_,_=request(port,"/metrics",monitor)
    assert status==200
    return {(s.name,tuple(sorted(s.labels.items()))):s.value
            for family in text_string_to_metric_families(body) for s in family.samples}

def metric(samples,name,**labels):
    return samples.get((name,tuple(sorted(labels.items()))),0)

def phase(port,token,expected,count,workers):
    assert 1<=workers<=8 and workers<=count<=240
    barrier=threading.Barrier(workers)
    def client(n):
        barrier.wait(timeout=10)
        results=[]
        for _ in range(n):
            status,body,retry,ms=request(port,QUERY,token)
            if status==200:assert json.loads(body)==expected
            if status==503:assert retry=="1" and json.loads(body)=={"detail":"Analytical capacity busy"}
            results.append((status,ms))
        return results
    start=perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures=[pool.submit(client,count//workers+(i<count%workers)) for i in range(workers)]
        samples=[entry for f in futures for entry in f.result()]
    elapsed=perf_counter()-start
    counts=Counter(status for status,_ in samples)
    all_ms=[ms for _,ms in samples]
    ok_ms=[ms for status,ms in samples if status==200]
    return {"concurrent_clients":workers,"requests":count,"status_counts":{str(k):v for k,v in sorted(counts.items())},
            "elapsed_seconds":round(elapsed,4),"requests_per_second":round(count/elapsed,2),
            "successful_requests_per_second":round(len(ok_ms)/elapsed,2),
            "all_p50_ms":round(percentile(all_ms,.50),3),"all_p95_ms":round(percentile(all_ms,.95),3),
            "success_p95_ms":round(percentile(ok_ms,.95),3) if ok_ms else None}

def run(root,output):
    if root.is_relative_to(output) or output.is_relative_to(root):raise ValueError("Separate output required")
    output.mkdir(parents=True,exist_ok=False,mode=0o700)
    release,_=current(root)
    before=(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    expected={"release_id":release.name,"store_id":"S01","sales_lines":7461,"net_sales":"2749671.69"}
    key=secrets.token_hex(32).encode();keyfile=output/"jwt.key"
    fd=os.open(keyfile,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"wb") as f:f.write(key)
    north=issue_lab_token("analyst-north",key);monitor=issue_lab_token("edap-monitor",key)
    stages=[]
    try:
        with server(root,output/"first",keyfile) as (p,port):
            for _ in range(5):
                code,body,_,_=request(port,QUERY,north)
                assert code==200 and json.loads(body)==expected
            for count,workers in [(40,1),(120,4),(120,8)]:
                result=phase(port,north,expected,count,workers);stages.append(result)
                now=sample_metrics(port,monitor)
                result["rss_bytes_at_phase_end"]=int(metric(now,"process_resident_memory_bytes"))
                assert metric(now,"edap_queries_in_flight")==0
                assert set(result["status_counts"])<={"200","503"}
                assert result["status_counts"].get("200",0)>0
            assert stages[0]["status_counts"]=={"200":40}
            assert stages[0]["success_p95_ms"]<=250
            assert sum(x["status_counts"].get("503",0) for x in stages[1:])>0
            saturated=sample_metrics(port,monitor)
            total=Counter()
            for s in stages:total.update(s["status_counts"])
            total["200"]+=5
            for status,n in total.items():
                assert metric(saturated,"edap_http_requests_total",route="store_sales",status=status)==n
            assert metric(saturated,"edap_alert_active",alert="high_error_rate")==1
            # Clean sequential requests roll the previous 100-sample alert window out.
            for _ in range(100):
                status,body,_,_=request(port,QUERY,north)
                assert status==200 and json.loads(body)==expected
            recovered=sample_metrics(port,monitor)
            assert metric(recovered,"edap_alert_active",alert="high_error_rate")==0
            assert metric(recovered,"edap_queries_in_flight")==0
            assert metric(recovered,"edap_queries_total",outcome="success")==total["200"]+100
            # Interrupt only the disposable service process, not ingestion or the data files.
            stopped=perf_counter()
            p.kill();p.wait(timeout=10)
            assert request(port,"/healthz")[0]==0
        with server(root,output/"replacement",keyfile,port=port) as (_,replacement_port):
            status,body,_,_=request(replacement_port,QUERY,north)
            assert status==200 and json.loads(body)==expected
            restart_seconds=perf_counter()-stopped
            after_restart=sample_metrics(replacement_port,monitor)
            assert metric(after_restart,"edap_http_requests_total",route="store_sales",status="200")==1
            assert metric(after_restart,"edap_alert_active",alert="high_error_rate")==0
        assert restart_seconds<=15
        assert before==(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
        logs=[]
        for name in ("first","replacement"):
            path=output/name/"server.log";raw=path.read_text()
            assert north not in raw and monitor not in raw and key.decode() not in raw
            logs.extend(line for line in raw.splitlines() if line.startswith("{"))
            path.unlink()
        (output/"events.jsonl").write_text("\n".join(logs)+"\n")
        report={"test_model":"closed-loop TCP loopback, fixed request counts, no retries, no container",
                "release_id":release.name,"warmup_requests":5,"stages":stages,
                "server_metrics_reconciled":True,"overload_alert_activated":True,
                "alert_cleared_after_100_sequential_successes":True,
                "unexpected_statuses_or_transport_errors_during_load":0,
                "planned_interruption_probe_status":0,"restart_seconds":round(restart_seconds,4),
                "restart_lab_budget_seconds":15,"first_query_after_restart":expected,
                "metrics_reset_verified":True,"source_unchanged":True,"secret_redaction_verified":True,
                "scope":"local synthetic service; no production SLO or cgroup proof"}
        (output/"reliability_evidence.json").write_text(json.dumps(report,indent=2)+"\n")
        print(json.dumps(report,indent=2))
    finally:
        keyfile.unlink(missing_ok=True)
        # Abrupt termination may strand private scratch; remove only test-owned directory.
        for name in ("first","replacement"):
            scratch=output/name/"scratch"
            if scratch.exists():shutil.rmtree(scratch)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.governed_root.resolve(),a.output.resolve())
