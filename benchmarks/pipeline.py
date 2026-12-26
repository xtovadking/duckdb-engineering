"""Measure the real six-source Chapter 5 pipeline; Linux process-tree RSS sampling."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import sys
import time
import duckdb

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from publish_files import read_current, sha256
from run_pipeline import connect, status
from analytics_validation import require_clean
from dlt_pipeline import TABLES

STAGES=("initialize","incremental_01","incremental_02","replay_02")
EXPECTED={
 "initialize":(100000,100322,"36336360.55",None),
 "incremental_01":(100001,100323,"36336399.55",(4,6)),
 "incremental_02":(100001,100323,"36336397.55",(0,2)),
 "replay_02":(100001,100323,"36336397.55",(0,0)),
}
def input_identity(directory,delta=False):
    path=directory/("delta_manifest.json" if delta else "manifest.json")
    spec=json.loads(path.read_text())
    files=spec["tables"] if delta else spec["files"]
    if delta:
        files={name+(".jsonl" if name=="inventory_movements" else ".csv"):v for name,v in files.items()}
    for name,v in files.items():
        p=directory/name
        if p.stat().st_size!=v["bytes"] or sha256(p)!=v["sha256"]:
            raise ValueError("Input identity mismatch: "+name)
    rows=sum(v["rows"] for v in files.values()) if delta else sum(spec["row_counts"].values())
    return {"manifest_sha256":sha256(path),"records":rows,"bytes":sum(v["bytes"] for v in files.values())}

def tree_rss(pid):
    # Linux /proc, sampled aggregate RSS (shared pages can be double-counted).
    seen=set()
    def visit(p):
        if p in seen:return 0
        seen.add(p)
        try:
            status=Path(f"/proc/{p}/status").read_text()
            rss=next(int(l.split()[1])*1024 for l in status.splitlines() if l.startswith("VmRSS:"))
            children=set()
            for file in Path(f"/proc/{p}/task").glob("*/children"):
                try:children.update(map(int,file.read_text().split()))
                except (OSError,ValueError):pass
            return rss+sum(visit(c) for c in children)
        except (OSError,ValueError,StopIteration):return 0
    return visit(pid)

def timed(command,log):
    start=time.perf_counter(); peak=0
    with log.open("wb") as f:
        p=subprocess.Popen(command,cwd=ROOT,stdout=f,stderr=subprocess.STDOUT,env={**os.environ,"RUNTIME__DLTHUB_TELEMETRY":"false"})
        try:
            while p.poll() is None:
                peak=max(peak,tree_rss(p.pid))
                time.sleep(.025)
        finally:
            if p.poll() is None:p.terminate();p.wait()
    elapsed=time.perf_counter()-start
    if p.returncode:raise RuntimeError(f"Pipeline stage failed; inspect {log.name}")
    if peak<=0:raise RuntimeError("No process-tree memory samples collected")
    return elapsed,peak

def state(workdir):
    pointer=(workdir/"parquet_releases/CURRENT.json").read_bytes()
    _,m=read_current(workdir/"parquet_releases")
    with connect(workdir,True) as con:
        require_clean(con)
        # Check all six business-key grains, not just fact count.
        for name,v in TABLES.items():
            keys=", ".join(v["key"])
            dup=con.sql(f"SELECT COUNT(*) FROM (SELECT {keys} FROM staging.{name} GROUP BY {keys} HAVING COUNT(*)>1)").fetchall()[0][0]
            if dup:raise ValueError(f"Duplicate staging keys in {name}")
    return m["metrics"],pointer,status(workdir)

def summarize(samples):
    def q(values):return sorted(values)[math.ceil(.95*len(values))-1]
    elapsed=[s["seconds"] for s in samples]
    return {"samples":len(samples),"p50_seconds":statistics.median(elapsed),"p95_seconds":q(elapsed),
            "median_input_records_per_second":statistics.median(s["input_records_per_second"] for s in samples),
            "median_input_bytes_per_second":statistics.median(s["input_bytes_per_second"] for s in samples),
            "peak_sampled_tree_rss_bytes":max(s["peak_sampled_tree_rss_bytes"] for s in samples)}

def environment(path):
    cpu=next((l.split(":",1)[1].strip() for l in Path("/proc/cpuinfo").read_text().splitlines() if l.startswith("model name")),None)
    limits={k:Path("/sys/fs/cgroup",k).read_text().strip() if Path("/sys/fs/cgroup",k).exists() else None for k in ("cpu.max","memory.max")}
    return {"python":platform.python_version(),"duckdb":duckdb.__version__,"platform":platform.platform(),
            "cpu_model":cpu,"cpu_affinity_count":len(os.sched_getaffinity(0)),
            "memory":Path("/proc/meminfo").read_text().splitlines()[0],"cgroup_limits":limits,
            "filesystem":subprocess.check_output(["stat","-f","-c","%T",str(path)],text=True).strip()}

def compare(baseline,candidate,tolerance):
    if not 0<=tolerance<=2:raise ValueError("Tolerance must be between 0 and 2")
    for k in ("source","batches","environment","workload_sha256","scope"):
        if baseline[k]!=candidate[k]:raise ValueError(f"Incomparable benchmark: {k}")
    for stage in STAGES:
        b,c=baseline["summary"][stage],candidate["summary"][stage]
        if b["samples"]!=c["samples"]:raise ValueError("Different sample counts")
        for metric in ("p50_seconds","p95_seconds","peak_sampled_tree_rss_bytes"):
            if c[metric]>b[metric]*(1+tolerance):raise ValueError(f"Regression: {stage} {metric}")
    return True

def run(source,batches,output,repeats):
    source,batches,output=source.resolve(),batches.resolve(),output.resolve()
    if not 1<=repeats<=20:raise ValueError("Use 1–20 repetitions; 20 recommended for p95")
    if any(output==p or output in p.parents or p in output.parents for p in (source,batches)):
        raise ValueError("Use independent fresh output")
    source_id=input_identity(source)
    if json.loads((source/"manifest.json").read_text())["seed"]!=42 or source_id["records"]!=200451:
        raise ValueError("This benchmark's fixed correctness checks require seed 42 / 100k sales")
    batch_ids=[input_identity(batches/f"batch_0{i}",True) for i in (1,2)]
    output.mkdir(parents=True,exist_ok=False)
    workload={p.relative_to(ROOT).as_posix():sha256(p) for p in [Path(__file__).resolve(),ROOT/"scripts/run_pipeline.py",ROOT/"scripts/full_release.py",ROOT/"scripts/dlt_pipeline.py"]}
    report={"scope":"Fresh directory; sequential independent subprocesses; no OS cache purge; stage time includes process startup, loading/merging and publication; validation outside timing; Linux RSS tree sampled 25ms, shared pages may be counted twice; spill not measured",
            "source":source_id,"batches":batch_ids,"environment":environment(output),"workload_sha256":workload,"repeats":repeats,"samples":{k:[] for k in STAGES}}
    for i in range(repeats):
        trial=output/f"trial-{i+1:02d}";trial.mkdir()
        work=trial/"pipeline"; prior=None
        for stage,inp,identity in zip(STAGES,(source,batches/"batch_01",batches/"batch_02",batches/"batch_02"),(source_id,*batch_ids,batch_ids[-1])):
            cmd=[sys.executable,str(ROOT/"scripts/run_pipeline.py"),"init" if stage=="initialize" else "run","--input",str(inp),"--workdir",str(work)]
            elapsed,rss=timed(cmd,trial/(stage+".log"))
            metrics,pointer,ledger=state(work)
            n,inv,net,change=EXPECTED[stage]
            assert (metrics["sales_line_count"],metrics["inventory_movement_count"],metrics["net_sales"])==(n,inv,net),metrics
            if stage=="initialize":
                assert not ledger["batches"]
                committed=identity["records"]
            elif stage=="replay_02":
                assert (metrics,pointer,ledger)==prior,"Replay changed business state or publication"
                committed=0
            else:
                row=ledger["batches"][-1]
                assert row["status"]=="published" and (row["inserted_rows"],row["updated_rows"])==change
                committed=sum(change)
            prior=(metrics,pointer,ledger)
            report["samples"][stage].append({"seconds":elapsed,"peak_sampled_tree_rss_bytes":rss,"input_records":identity["records"],
                "input_bytes":identity["bytes"],"input_records_per_second":identity["records"]/elapsed,"input_bytes_per_second":identity["bytes"]/elapsed,
                "committed_business_changes":committed,"committed_changes_per_second":committed/elapsed,"metrics":metrics,"spill_bytes":None})
            print(f"trial {i+1}/{repeats} {stage} {elapsed:.3f}s",flush=True)
        # Retain logs and receipts, remove large disposable databases after verified state.
        shutil.rmtree(work)
    assert input_identity(source)==source_id
    assert [input_identity(batches/f"batch_0{i}",True) for i in (1,2)]==batch_ids
    report["summary"]={k:summarize(v) for k,v in report["samples"].items()}
    report["status"]="passed_local_correctness"
    (output/"pipeline_report.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    return report

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source",type=Path);p.add_argument("--batches",type=Path);p.add_argument("--output",type=Path)
    p.add_argument("--repeats",type=int,default=5)
    p.add_argument("--compare",nargs=2,type=Path,metavar=("BASELINE","CANDIDATE"))
    p.add_argument("--tolerance",type=float,default=.5,help="Illustrative local regression allowance; approve against measured variability")
    a=p.parse_args()
    if a.compare:
        compare(*(json.loads(x.read_text()) for x in a.compare),a.tolerance);print("PASS same-profile pipeline regression")
    elif all((a.source,a.batches,a.output)):
        run(a.source,a.batches,a.output,a.repeats)
    else:p.error("Supply source, batches, output or two reports for --compare")
