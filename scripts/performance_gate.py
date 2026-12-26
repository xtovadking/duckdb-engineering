"""Chapter 8 local Linux regression gate; compare only equivalent releases and environments."""
import argparse
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import sys
import traceback
import duckdb
from governed_release import current as governed_current
from lakehouse_release import current as lake_current
from publish_files import sha256
from query_profiles import run as profile_run
from query_optimization import run as optimization_run, stats, POINT_EXPECTED, EXPECTED

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "benchmarks/ch08_policy.json"
CASES = {"mem512_threads1", "mem512_threads2", "mem64_threads1", "mem64_threads2"}

def environment(out):
    cpu = next((s.split(":",1)[1].strip() for s in Path("/proc/cpuinfo").read_text().splitlines() if s.startswith("model name")), None)
    limits = {}
    for f in ("cpu.max", "memory.max"):
        path = Path("/sys/fs/cgroup") / f
        limits[f] = path.read_text().strip() if path.exists() else None
    return {"duckdb":duckdb.__version__, "python":platform.python_version(),
            "platform":platform.platform(), "cpu_model":cpu, "cpu_affinity":sorted(os.sched_getaffinity(0)),
            "memtotal":Path("/proc/meminfo").read_text().splitlines()[0],
            "cgroup_limits":limits,
            "scratch_device":out.stat().st_dev,
            "scratch_type":subprocess.check_output(["stat","-f","-c","%T",str(out)],text=True).strip()}

def metrics(o, s, policy):
    if set(o["aggregation"]) != {"baseline","preaggregate","materialized"} or set(o["index"]) != {"art_index","scan_only"} or set(s["cases"]) != CASES:
        raise ValueError("Incomplete benchmark cases")
    expected = [[a,b,n,str(v)] for a,b,n,v in EXPECTED]
    point_expected = [[a,b,str(v)] for a,b,v in POINT_EXPECTED]
    if o["result"] != expected or o["point_result"] != point_expected or s["expected"] != [1000010,1000010,"363363975.50"]:
        raise ValueError("Incorrect fixed-fixture results")
    records = {**o["aggregation"], **o["index"], **s["cases"]}
    result = {}
    for name,r in records.items():
        samples = r["samples_ms"]
        if len(samples) != policy["repeats"] or not all(math.isfinite(x) and x > 0 for x in samples):
            raise ValueError(f"{name}: invalid sample set")
        calculated = stats(samples)
        if calculated["median_ms"] != r["median_ms"] or calculated["p95_ms"] != r["p95_ms"]:
            raise ValueError(f"{name}: inconsistent timing statistics")
        result[name] = {k:r[k] for k in ("median_ms","p95_ms")}
        if name in CASES:
            if r["rows"] != ["1000010","1000010","363363975.50"]:
                raise ValueError(f"{name}: incorrect scaled query result")
            result[name].update({k:r["system"][k] for k in ("peak_buffer_memory","total_bytes_spilled","peak_temp_dir_size")})
            result[name]["process_peak_rss_kib_linux"] = r["process_peak_rss_kib_linux"]
    return result

def evaluate(report, policy, reference=None):
    m=report["metrics"]
    failures=[]
    def check(ok, name):
        if not ok: failures.append(name)
    for key,r in m.items():
        if key in ("baseline","preaggregate","materialized"):
            limit=policy["aggregation_p95_ms"]
        elif key in ("art_index","scan_only"):
            limit=policy["point_p95_ms"]
        else:
            limit=(policy["high_memory_p95_ms"] if key.startswith("mem512") else policy["low_memory_p95_ms"])
            check(r["peak_temp_dir_size"] <= policy["peak_temp_bytes"], key+": peak temp budget")
            check(r["process_peak_rss_kib_linux"] <= policy["worker_peak_rss_kib"], key+": RSS budget")
            # Only asserted for this fixed fixture, pinned version and local lab.
            check((r["total_bytes_spilled"] == 0) if key.startswith("mem512") else (r["total_bytes_spilled"] > 0),
                  key+": expected spill behavior")
        check(r["p95_ms"] <= limit,key+": absolute p95 budget")
    check(m["materialized"]["p95_ms"] <= m["baseline"]["p95_ms"]*policy["relative_p95_factor"]+policy["relative_p95_slack_ms"],
          "materialized: same-run baseline")
    if reference is not None:
        for field in ("environment","source","policy_sha256","workload_sha256"):
            if report[field] != reference[field]:
                raise ValueError("Incomparable reference: "+field)
        if reference.get("status") != "passed" or set(reference["metrics"]) != set(m):
            raise ValueError("Reference must be an approved complete passing report")
        for key,r in m.items():
            ref=reference["metrics"][key]["p95_ms"]
            if not math.isfinite(ref) or ref<=0: raise ValueError("Invalid reference p95")
            check(r["p95_ms"] <= ref*policy["relative_p95_factor"]+policy["relative_p95_slack_ms"],
                  key+": reference p95 regression")
    return failures

def run(governed,lakehouse,output,reference):
    if sys.flags.optimize: raise RuntimeError("Assertions required; do not use python -O")
    governed,lakehouse,output=map(Path.resolve,(governed,lakehouse,output))
    if any(output==p or p in output.parents or output in p.parents for p in (governed,lakehouse)):
        raise ValueError("Fresh independent output required")
    output.mkdir(parents=True,exist_ok=False)
    policy=json.loads(POLICY.read_text())
    report={"status":"failed","policy":policy,"policy_sha256":sha256(POLICY),
            "reference_sha256":sha256(reference) if reference else None}
    try:
        src,_=governed_current(governed);lake,lm=lake_current(lakehouse)
        if lm["source"]["release_id"]!=src.name or lm["source"]["manifest_sha256"]!=sha256(src/"manifest.json"):
            raise ValueError("Mismatched governed and lakehouse lineage")
        report["source"]={"governed_release":src.name,"governed_manifest":sha256(src/"manifest.json"),
                          "lakehouse_release":lake.name,"lakehouse_manifest":sha256(lake/"manifest.json")}
        before=[sha256(p) for p in (governed/"CURRENT.json",src/"governed.duckdb",lakehouse/"CURRENT.json",lake/"manifest.json")]
        report["environment"]=environment(output)
        if report["environment"]["scratch_type"]=="tmpfs": raise ValueError("Use disk-backed scratch, not tmpfs")
        # Fingerprint the fixed workload (canonical queries, runner versions). Changes require a new reference.
        report["workload_sha256"]={p.relative_to(ROOT).as_posix():sha256(p) for p in sorted(list((ROOT/"sql").glob("08_*.sql"))+
            [ROOT/"scripts/query_profiles.py",ROOT/"scripts/query_optimization.py",ROOT/"benchmarks/ch08_spill.py"])}
        ref=json.loads(reference.read_text()) if reference else None
        if ref:
            for field in ("environment","source","policy_sha256","workload_sha256"):
                if report[field]!=ref[field]: raise ValueError("Incomparable reference: "+field)
            if ref.get("status")!="passed": raise ValueError("Reference must be passing")
        p=profile_run(governed,lakehouse,output/"profiles")
        o=optimization_run(governed,output/"optimization",policy["repeats"])
        subprocess.run([sys.executable,str(ROOT/"benchmarks/ch08_spill.py"),"--governed-root",str(governed),
                        "--output",str(output/"spill"),"--repeats",str(policy["repeats"])],check=True)
        s=json.loads((output/"spill/spill_evidence.json").read_text())
        if not (p["unchanged_releases"] and o["source_unchanged"] and s["source_unchanged"]):
            raise ValueError("Source integrity not verified")
        report["metrics"]=metrics(o,s,policy)
        report["evidence_sha256"]={f.relative_to(output).as_posix():sha256(f) for f in output.rglob("*") if f.is_file() and f.suffix in (".json",".txt")}
        governed_current(governed);lake_current(lakehouse)
        if before!=[sha256(x) for x in (governed/"CURRENT.json",src/"governed.duckdb",lakehouse/"CURRENT.json",lake/"manifest.json")]:
            raise ValueError("Source changed during benchmark")
        report["source_unchanged"]=True
        report["failures"]=evaluate(report,policy,ref)
        if report["failures"]: raise RuntimeError("; ".join(report["failures"]))
        report["status"]="passed"
    except Exception as exc:
        report["error"]=f"{type(exc).__name__}: {exc}"
        raise
    finally:
        (output/"performance_report.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print("PASS local Chapter 8 gate: exact results, profile and spill checks, budgets, immutable source, reference comparison" if reference
          else "PASS local Chapter 8 gate: exact results, profile and spill checks, budgets, immutable source; baseline candidate only",flush=True)
    return report

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--lakehouse-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--reference",type=Path)
    a=p.parse_args()
    run(a.governed_root,a.lakehouse_root,a.output,a.reference)
