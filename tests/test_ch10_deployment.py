"""Static Docker/CI contract and staged application HTTP smoke, NOT a container run."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import socket
import subprocess
import time
from urllib.error import URLError
from urllib.request import urlopen

import yaml

ROOT=Path(__file__).resolve().parents[1]

def layout(output):
    dockerfile=(ROOT/"infra/Dockerfile").read_text()
    allow=(ROOT/".dockerignore").read_text().splitlines()
    staged=output/"app";staged.mkdir()
    copied=[]
    for line in dockerfile.splitlines():
        if not line.startswith("COPY "):continue
        *sources,dest=shlex.split(line)[1:]
        assert dest.endswith("/")
        for item in sources:
            source=ROOT/item
            assert source.is_file() and not source.is_symlink()
            assert "!"+item in allow
            path=staged/dest/source.name
            path.parent.mkdir(parents=True,exist_ok=True)
            shutil.copy2(source,path)
            copied.append(item)
    assert set(copied)=={x[1:] for x in allow if x.startswith("!") and not x.endswith("/") and x!="!infra/Dockerfile"}
    assert "api/issue_lab_token.py" not in copied and not any(x.startswith("data/") for x in copied)
    assert "FROM python:3.12.16-slim-bookworm" in dockerfile
    assert "USER 10001:10001" in dockerfile
    cmd=json.loads(next(line[4:] for line in dockerfile.splitlines() if line.startswith("CMD ")))
    assert cmd[-1]=="--no-access-log" and cmd[cmd.index("--workers")+1]=="1"
    c=yaml.safe_load((ROOT/"infra/compose.yml").read_text())["services"]["analytics-api"]
    assert c["build"]=={"context":"..","dockerfile":"infra/Dockerfile"}
    assert c["read_only"] is True and c["cap_drop"]==["ALL"]
    assert c["security_opt"]==["no-new-privileges:true"] and c["mem_limit"]=="1g"
    assert c["image"]=="${EDAP_API_IMAGE:-edap-analytics-api:2.0.1}"
    assert c["platform"]=="linux/amd64" and float(c["cpus"])==2 and c["pids_limit"]==256
    assert len(c["volumes"])==2 and {v["target"] for v in c["volumes"]}=={"/releases","/run/edap-jwt.key"}
    assert all(v["type"]=="bind" and v["read_only"] and not v["bind"]["create_host_path"] for v in c["volumes"])
    assert c["environment"]=={"EDAP_GOVERNED_ROOT":"/releases","EDAP_SCRATCH_ROOT":"/scratch","EDAP_JWT_KEY_FILE":"/run/edap-jwt.key"}
    assert c["ports"]==["127.0.0.1:${EDAP_PORT:-8000}:8000"]
    assert c["tmpfs"][0].startswith("/scratch:size=384m,mode=0700")
    assert "/healthz" in c["healthcheck"]["test"][-1]
    workflow=yaml.load((ROOT/".github/workflows/edap-ci.yml").read_text(),Loader=yaml.BaseLoader)
    assert set(workflow["on"])=={"push","pull_request","workflow_dispatch"}
    assert workflow["permissions"]=={"contents":"read"}
    runs="\n".join(s.get("run","") for s in workflow["jobs"]["verify"]["steps"])
    # The hosted workflow calls the integrated capstone, rather than repeating
    # its component tests. Check the entry point and the required delegation.
    capstone=(ROOT/"scripts/capstone.py").read_text()
    for required_test in ("tests/test_ch06_governed.py", "tests/test_ch09_integrated.py"):
        assert required_test in capstone, required_test
    for required in ("requirements.lock","requirements-api.lock","scripts/capstone.py",
                     "scripts/verify_readiness.py", "tests/test_readiness.py",
                     "docker compose -f infra/compose.yml config --quiet",
                     "up --build --wait --wait-timeout 120","scripts/smoke_service.py",
                     'edap-analytics-api:$GITHUB_SHA'):
        assert required in runs, required
    assert "docker push" not in runs and "docker save" in runs and "sha256sum" in runs
    return staged,cmd,copied

def run(root,output,api_python):
    if output.is_relative_to(root):raise ValueError("Output must be outside release root")
    output.mkdir(parents=True,exist_ok=False)
    staged,cmd,copied=layout(output)
    key=output/"jwt.key"
    secret=secrets.token_hex(32)
    fd=os.open(key,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"w") as f:f.write(secret)
    scratch=output/"scratch"
    env={**os.environ,"EDAP_GOVERNED_ROOT":str(root),"EDAP_SCRATCH_ROOT":str(scratch),
         "EDAP_JWT_KEY_FILE":str(key),"PYTHONDONTWRITEBYTECODE":"1",
         "PYTHONUNBUFFERED":"1","HOME":str(output)}
    # Substitute only local interpreter/loopback/ephemeral port for native smoke.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
    cmd[0]=str(api_python)
    cmd[cmd.index("--host")+1]="127.0.0.1"
    cmd[cmd.index("--port")+1]=str(port)
    p=None
    logfile=output/"server.log"
    try:
        with logfile.open("w") as f:
            p=subprocess.Popen(cmd,cwd=staged,env=env,stdout=f,stderr=f)
            ready=False
            for _ in range(200):
                if p.poll() is not None:raise RuntimeError("Staged API startup failed")
                try:
                    with urlopen(f"http://127.0.0.1:{port}/healthz",timeout=2) as response:
                        if response.status==200:ready=True;break
                except URLError:time.sleep(.05)
            if not ready:raise RuntimeError("Staged API readiness timeout")
            smoke=subprocess.run([str(api_python),str(ROOT/"scripts/smoke_service.py"),
                                  "--governed-root",str(root),"--port",str(port)],cwd=ROOT,
                                 env=env,capture_output=True,text=True,check=True,timeout=30)
            result=json.loads(smoke.stdout)
    finally:
        if p is not None:
            p.terminate()
            try:p.wait(timeout=15)
            except subprocess.TimeoutExpired:p.kill();p.wait()
        key.unlink(missing_ok=True)
    raw=logfile.read_text()
    assert secret not in raw and "Authorization" not in raw
    assert not list(scratch.iterdir())
    result.update({"scope":"native process staged from exact Dockerfile COPY sources; not Docker",
                   "dockerfile_static":"passed","compose_yaml_static":"passed","workflow_yaml_static":"passed",
                   "copied_inputs":sorted(copied),"scratch_cleanup":True,"signing_key_removed":True,
                   "docker_runtime":"pending","hosted_ci":"pending"})
    (output/"deployment_evidence.json").write_text(json.dumps(result,indent=2)+"\n")
    # Preserve sanitized structured events and omit native raw server log.
    (output/"events.jsonl").write_text("".join(line+"\n" for line in raw.splitlines() if line.startswith("{")))
    logfile.unlink()
    print(json.dumps(result,indent=2))

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--api-python",type=Path,required=True)
    a=p.parse_args()
    # Preserve the venv symlink path rather than resolving to base Python.
    run(a.governed_root.resolve(),a.output.resolve(),a.api_python.absolute())
