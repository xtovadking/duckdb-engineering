"""Isolated, controlled buffer-budget benchmark using an immutable EDAP release."""
import argparse
from decimal import Decimal
import json
import os
from pathlib import Path
import platform
import random
import resource
import shutil
import subprocess
import sys
import time
import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from governed_release import current
from publish_files import sha256
from query_optimization import stats

SQL = (ROOT / "sql/08_spill.sql").read_text().strip()
CASES = [(512, 1), (512, 2), (64, 1), (64, 2)]

def worker(db, output, mem, threads, repeats, count, net):
    output.mkdir()
    spill = output / "temp"
    spill.mkdir()
    expected = [(count, count, Decimal(net))]
    with duckdb.connect(str(db), read_only=True) as con:
        con.execute("SET temp_directory = ?", [str(spill)])
        con.execute("SET max_temp_directory_size = '1GB'")
        con.execute("SET memory_limit = ?", [f"{mem}MB"])
        con.execute("SET threads = ?", [threads])
        settings = dict(con.execute("SELECT name,value FROM duckdb_settings() WHERE name IN ('threads','memory_limit','max_temp_directory_size','temp_directory')").fetchall())
        for _ in range(2):
            assert con.execute(SQL).fetchall() == expected
        samples = []
        for _ in range(repeats):
            start = time.perf_counter_ns()
            rows = con.execute(SQL).fetchall()
            samples.append((time.perf_counter_ns()-start)/1e6)
            assert rows == expected
        path = output / "profile.json"
        con.execute("CALL enable_profiling(format := 'json',save_location := ?)", [str(path)])
        try:
            assert con.execute(SQL).fetchall() == expected
        finally:
            con.execute("CALL disable_profiling()")
    profile = json.loads(path.read_text())
    result = {"settings":settings, **stats(samples), "rows":list(map(str, expected[0])), "system":profile["system"],
              "query":profile["query"], "profile_sha256":sha256(path),
              "process_peak_rss_kib_linux":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}
    (output / "result.json").write_text(json.dumps(result, indent=2))

def run(root, output, repeats):
    if repeats < 5:
        raise ValueError("At least five repetitions required")
    root, output = root.resolve(), output.resolve()
    if root == output or root in output.parents or output in root.parents:
        raise ValueError("Use a separate, fresh scratch directory")
    release, _ = current(root)
    source = release / "governed.duckdb"
    before = (sha256(root / "CURRENT.json"),sha256(source))
    output.mkdir(parents=True, exist_ok=False)
    free = shutil.disk_usage(output).free
    if free < 2 * 1024**3:
        raise OSError("Reserve at least 2 GiB scratch space")
    db = output / "scale.duckdb"
    with duckdb.connect(str(db)) as con:
        con.execute("SET threads=2; SET memory_limit='512MB'")
        con.execute("ATTACH ? AS gov (READ_ONLY)", [str(source)])
        count, net = con.execute("SELECT COUNT(*), SUM(net_sales) FROM gov.analytics.fact_sales").fetchone()
        con.execute("""CREATE TABLE scaled_sales AS
            SELECT r.replica::INTEGER AS replica, s.order_id,
                   s.line_number, s.net_sales
            FROM gov.analytics.fact_sales AS s
            CROSS JOIN range(10) AS r(replica)""")
        con.execute("DETACH gov")
        assert con.execute("SELECT COUNT(*), SUM(net_sales) FROM scaled_sales").fetchone() == (count*10, net*10)
    cases = CASES.copy()
    random.Random(42).shuffle(cases)
    results = {}
    for mem, threads in cases:
        name = f"mem{mem}_threads{threads}"
        out = output / name
        subprocess.run([sys.executable, __file__, "--worker", str(db), str(out),
                        str(mem), str(threads), str(repeats), str(count*10), str(net*10)],check=True)
        results[name] = json.loads((out / "result.json").read_text())
        r = results[name]
        print(name, "median_ms", round(r["median_ms"],3), "p95_ms", round(r["p95_ms"],3),
              "spilled_bytes", r["system"]["total_bytes_spilled"], flush=True)
    assert before == (sha256(root / "CURRENT.json"),sha256(source))
    result = {"release":release.name,"manifest_sha256":sha256(release/"manifest.json"),
              "python":platform.python_version(),"duckdb":duckdb.__version__,"platform":platform.platform(),
              "visible_cpus":len(os.sched_getaffinity(0)),"host_meminfo":Path("/proc/meminfo").read_text().splitlines()[0],
              "scratch_free_bytes_before":free,"scratch_filesystem":subprocess.check_output(["df","-T",str(output)],text=True),
              "database_size_bytes":db.stat().st_size,"source_rows":count,"scale":10,"expected":[count*10,count*10,str(net*10)],
              "warmups_per_case":2,"repeats":repeats,"case_order":list(results),
              "method":"Linux separate process per case; query+fetch time excludes setup/profiling; warm OS cache, no cache reset; profile from one additional execution; process RSS lifetime",
              "source_unchanged":True,"cases":results}
    (output/"spill_evidence.json").write_text(json.dumps(result,indent=2))
    print("PASS exact result parity and unchanged source across all cases",flush=True)

if __name__ == "__main__":
    if len(sys.argv)>1 and sys.argv[1]=="--worker":
        _,_,db,out,mem,threads,repeats,count,net=sys.argv
        worker(Path(db),Path(out),int(mem),int(threads),int(repeats),int(count),net)
    else:
        parser=argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--governed-root",type=Path,required=True)
        parser.add_argument("--output",type=Path,required=True)
        parser.add_argument("--repeats",type=int,default=20)
        args=parser.parse_args()
        run(args.governed_root,args.output,args.repeats)
