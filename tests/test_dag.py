"""Opt-in real Airflow scheduler acceptance. Requires prepared loopback service."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
import uuid

TASKS={"ingest","prepare","transform","validate","publish"}

def cli(airflow,*args):
    r=subprocess.run([str(airflow),*args],capture_output=True,text=True,check=True)
    return r.stdout

def test(airflow,output,timeout):
    required=("EDAP_ROOT","EDAP_PYTHON","EDAP_INGESTION_WORKDIR","EDAP_BATCH_DIR","EDAP_RUN_ROOT","EDAP_GOVERNED_RELEASE_ROOT")
    if any(not os.environ.get(k) for k in required):raise ValueError("Configure all trusted worker variables before starting services")
    root=Path(os.environ["EDAP_GOVERNED_RELEASE_ROOT"])
    runs=Path(os.environ["EDAP_RUN_ROOT"])
    output.mkdir(parents=True,exist_ok=False)
    # Real parser check; no static import substitute.
    errors=json.loads(cli(airflow,"dags","list-import-errors","-o","json"))
    if errors:raise ValueError("DAG import errors")
    cli(airflow,"dags","unpause","edap_daily")
    records=[]
    for _ in range(2):
        run_id="manual__edap_acceptance_"+uuid.uuid4().hex
        cli(airflow,"dags","trigger","edap_daily","--run-id",run_id)
        deadline=time.monotonic()+timeout
        while time.monotonic()<deadline:
            raw=json.loads(cli(airflow,"tasks","states-for-dag-run","edap_daily",run_id,"-o","json"))
            states={row["task_id"]:row["state"] for row in raw}
            if set(states)==TASKS and set(states.values())=={"success"}:break
            if any(s in {"failed","upstream_failed","removed"} for s in states.values()):
                raise RuntimeError(f"Actual scheduler failed: {states}")
            time.sleep(3)
        else:raise TimeoutError("DAG did not complete within the configured deadline")
        path=runs/hashlib.sha256(("edap_daily:"+run_id).encode()).hexdigest()/"published.json"
        receipt=json.loads(path.read_text())
        pointer=json.loads((root/"CURRENT.json").read_text())
        if receipt!=pointer:raise ValueError("Published receipt differs from current")
        records.append({"run_id":run_id,"task_states":states,"pointer":pointer})
    if records[0]["pointer"]!=records[1]["pointer"]:raise ValueError("Identical batch replay published a different release")
    (output/"dag_evidence.json").write_text(json.dumps({"status":"passed_scheduler_success_and_replay","runs":records},indent=2)+"\n")
    print("PASS scheduler-backed five-task success and replay")
    # Negative candidate/retry and concurrent scheduling acceptance are separate gates.
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--airflow",type=Path,default=Path(".venv-airflow/bin/airflow"))
    p.add_argument("--output",type=Path,required=True);p.add_argument("--timeout",type=int,default=1800)
    a=p.parse_args();test(a.airflow.resolve(),a.output,a.timeout)
