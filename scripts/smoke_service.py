"""Trusted host-side HTTP acceptance probe for the pinned synthetic EDAP release."""
import argparse
import json
from pathlib import Path
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from api.auth import issue_lab_token,load_key
from governed_release import current
from publish_files import sha256

def probe(port,root,key):
    base=f"http://127.0.0.1:{port}"
    release,_=current(root)
    before=(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    north=issue_lab_token("analyst-north",key)
    monitor=issue_lab_token("edap-monitor",key)
    query="/v1/stores/S01/sales?start=2026-01-15&end=2026-01-22"
    def call(path,token=None):
        req=Request(base+path,headers={"Authorization":"Bearer "+token} if token else {})
        try:
            with urlopen(req,timeout=10) as resp:return resp.status,resp.read().decode()
        except HTTPError as e:return e.code,e.read().decode()
    status,body=call("/healthz")
    assert status==200 and json.loads(body)=={"status":"ready"}
    status,body=call(query,north)
    result=json.loads(body)
    assert status==200 and result=={"release_id":release.name,"store_id":"S01",
                                   "sales_lines":7461,"net_sales":"2749671.69"}
    assert call(query)[0]==401
    assert call(query.replace("S01","S02"),north)[0]==403
    assert call("/metrics",north)[0]==403
    status,body=call("/metrics",monitor)
    assert status==200 and 'edap_queries_total{outcome="success"}' in body
    assert before==(sha256(root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    return {"health":200,"query":result,"missing_token":401,"cross_store":403,
            "metrics_unauthorized":403,"metrics_authorized":200,"source_unchanged":True}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--port",type=int,default=8000)
    p.add_argument("--governed-root",type=Path,required=True)
    a=p.parse_args()
    if not 1<=a.port<=65535:p.error("invalid port")
    print(json.dumps(probe(a.port,a.governed_root.resolve(),load_key()),indent=2))
