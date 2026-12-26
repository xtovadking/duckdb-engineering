"""Chapter 9.3 ASGI tests with real DuckDB, signed local JWTs, and controlled failures."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import io
import json
import logging
from pathlib import Path
import secrets
import sys
import threading
import time
from unittest.mock import patch

import jwt
from fastapi.testclient import TestClient
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from api import main
from api.auth import ISSUER,AUDIENCE,issue_lab_token
from governed_release import current
from publish_files import sha256

QUERY="/v1/stores/S01/sales?start=2026-01-15&end=2026-01-22"

def run(root,output):
    output.mkdir(parents=True,exist_ok=False)
    release,_=current(root)
    before=(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    key=secrets.token_bytes(64)
    app=main.create_app(root,output/"scratch",key)
    north=issue_lab_token("analyst-north",key)
    monitor=issue_lab_token("edap-monitor",key)
    header=lambda token:{"Authorization":"Bearer "+token}
    now=int(time.time())
    claims={"sub":"analyst-north","iss":ISSUER,"aud":AUDIENCE,"iat":now,"nbf":now,"exp":now+100}
    token=lambda **change:jwt.encode({**claims,**change},key,algorithm="HS256")
    codes={}
    log=io.StringIO()
    handler=logging.StreamHandler(log)
    old_handlers=main.logger.handlers[:];main.logger.handlers=[handler]
    try:
        with TestClient(app) as client:
            def check(name,expected,path=QUERY,headers=None):
                res=client.get(path,headers=headers)
                assert res.status_code==expected,(name,res.status_code,res.text)
                assert res.headers["Cache-Control"]=="no-store" and len(res.headers["X-Request-ID"])==32
                codes[name]=expected
                return res
            ok=check("authorized",200,headers=header(north))
            assert ok.json()=={"release_id":release.name,"store_id":"S01","sales_lines":7461,"net_sales":"2749671.69"}
            check("missing_token",401)
            check("malformed_token",401,headers=header("invalid-token"))
            check("expired",401,headers=header(token(iat=now-300,nbf=now-300,exp=now-1)))
            check("future_nbf",401,headers=header(token(nbf=now+50)))
            check("wrong_issuer",401,headers=header(token(iss="wrong")))
            check("wrong_audience",401,headers=header(token(aud="wrong")))
            check("excess_lifetime",401,headers=header(token(exp=now+301)))
            check("bad_signature",401,headers=header(issue_lab_token("analyst-north",secrets.token_bytes(64))))
            check("wrong_alg",401,headers=header(jwt.encode(claims,key,algorithm="HS384")))
            no_exp={k:v for k,v in claims.items() if k!="exp"}
            check("missing_exp",401,headers=header(jwt.encode(no_exp,key,algorithm="HS256")))
            check("cross_store",403,QUERY.replace("S01","S02"),header(north))
            check("unknown_subject",403,headers=header(issue_lab_token("unknown",key)))
            check("monitor_no_sales",403,headers=header(monitor))
            check("injected_path",403,QUERY.replace("S01","S01%27%20OR%20%271%27=%271"),header(north))
            check("invalid_date",422,QUERY.replace("2026-01-15","invalid"),header(north))
            check("overlong_range",422,QUERY.replace("2026-01-22","2026-03-01"),header(north))
            check("reversed_date",422,QUERY.replace("2026-01-22","2026-01-14"),header(north))
            check("metrics_missing_token",401,"/metrics")
            check("metrics_denied",403,"/metrics",header(north))
            check("unknown_route",404,"/v1/sql",header(north))
            for i in range(10):assert client.get(QUERY,headers=header(north)).status_code==200
            # Hold an otherwise real query to deterministically exercise single-slot admission.
            entered=threading.Event();release_slot=threading.Event();original=main.store_sales
            def blocked(*args):
                entered.set()
                if not release_slot.wait(5):raise RuntimeError("Test timed out")
                return original(*args)
            with patch.object(main,"store_sales",blocked):
                with ThreadPoolExecutor(max_workers=1) as caller:
                    future=caller.submit(client.get,QUERY,headers=header(north))
                    try:
                        assert entered.wait(5)
                        busy=check("capacity_busy",503,headers=header(north))
                        assert busy.headers["Retry-After"]=="1"
                    finally:release_slot.set()
                    assert future.result(timeout=5).status_code==200
            # Inject an application exception, not an actual engine failure.
            marker="SENSITIVE_FAILURE_SENTINEL"
            with patch.object(main,"store_sales",side_effect=RuntimeError(marker)):
                fail=check("injected_query_failure",500,headers=header(north))
                assert marker not in fail.text
            check("recovered",200,headers=header(north))
            exposition=check("metrics_authorized",200,"/metrics",header(monitor)).text
            assert 'edap_http_requests_total{route="store_sales",status="401"} 10.0' in exposition,exposition
            assert 'edap_queries_total{outcome="error"} 1.0' in exposition
            assert 'edap_queries_in_flight 0.0' in exposition
            assert 'edap_alert_active{alert="high_error_rate"} 1.0' in exposition
            assert 'edap_http_request_duration_seconds_bucket' in exposition
            assert "process_resident_memory_bytes" in exposition and "process_cpu_seconds_total" in exposition
            assert "analyst-north" not in exposition and north not in exposition
            check("health",200,"/healthz")
        events=[json.loads(x) for x in log.getvalue().splitlines()]
        assert all("timestamp" in e and "event" in e for e in events)
        assert any(e["event"]=="alert_transition" and e["alert"]=="high_error_rate" and e["active"] for e in events)
        assert len([e for e in events if e["event"]=="query_completed" and e["outcome"]=="error"])==1
        assert all(x not in log.getvalue() for x in (north,monitor,"SENSITIVE_FAILURE_SENTINEL","Authorization","SELECT COUNT","2749671.69","analyst-north"))
        assert not list((output/"scratch").iterdir())
    finally:main.logger.handlers=old_handlers
    assert before==(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    report={"release_id":release.name,"authorized":ok.json(),"status_codes":codes,"request_events":sum(e["event"]=="http_request" for e in events),
            "query_events":sum(e["event"]=="query_completed" for e in events),"error_alert":True,
            "redaction_verified":True,"lifespan_cleanup":True,"source_unchanged":True,
            "simulated_controls":["held query for capacity rejection","injected application exception"],"transport":"FastAPI TestClient ASGI"}
    (output/"api_evidence.json").write_text(json.dumps(report,indent=2)+"\n")
    (output/"events.jsonl").write_text(log.getvalue())
    (output/"metrics.txt").write_text(exposition)
    print("PASS ASGI signed-token checks, exact results, authorization, capacity, failure recovery, metrics and redaction")
    return report

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.governed_root.resolve(),a.output.resolve())
