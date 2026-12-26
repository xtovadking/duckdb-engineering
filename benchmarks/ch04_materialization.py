"""Linux process-isolated comparison of five equivalent analytical workflows."""
import argparse
from collections import defaultdict
from decimal import Decimal
import json
import math
import os
from pathlib import Path
import platform
import resource
import statistics
import subprocess
import sys
import time

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from db import open_release
from polars_ops import duckdb_aggregate_frame, eager_store_totals, lazy_store_totals

CASES = ("duckdb_aggregate", "python_rows", "polars_eager", "polars_lazy", "arrow_batches")
EXPECTED = [
    ("S01", Decimal("8475070.42")),
    ("S02", Decimal("8531290.99")),
    ("S03", Decimal("8560399.64")),
    ("S04", Decimal("8345481.52")),
]

def run_case(session, case):
    if case == "duckdb_aggregate":
        return duckdb_aggregate_frame(session).rows()
    if case == "polars_eager":
        return eager_store_totals(session).rows()
    if case == "polars_lazy":
        return lazy_store_totals(session).collect(engine="streaming").rows()
    totals = defaultdict(Decimal)
    if case == "python_rows":
        rows = session.connection.execute(
            "SELECT store_id, quantity, net_sales FROM fact_sales"
        ).fetchall()
        for store, qty, net in rows:
            if qty >= 2:
                totals[store] += net
    elif case == "arrow_batches":
        relation = session.connection.sql(
            "SELECT store_id, quantity, net_sales FROM fact_sales"
        )
        with relation.to_arrow_reader(batch_size=8192) as reader:
            for batch in reader:
                table = pa.Table.from_batches([batch])
                selected = table.filter(pc.greater_equal(table["quantity"], 2))
                grouped = selected.group_by("store_id", use_threads=False).aggregate([("net_sales", "sum")])
                for store, net in zip(grouped["store_id"].to_pylist(), grouped["net_sales_sum"].to_pylist()):
                    totals[store] += net
    else:
        raise ValueError(case)
    return sorted(totals.items())

def worker(root, case, repeats):
    # Linux ru_maxrss is process-lifetime maximum resident set size in KiB.
    with open_release(root) as session:
        baseline = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        if run_case(session, case) != EXPECTED:
            raise AssertionError(f"Warmup mismatch: {case}")
        elapsed_ms = []
        for _ in range(repeats):
            start = time.perf_counter()
            result = run_case(session, case)
            elapsed_ms.append((time.perf_counter() - start) * 1000)
            if result != EXPECTED:
                raise AssertionError(f"Result mismatch: {case}")
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return {
            "case": case,
            "release_id": session.release_id,
            "repeats": repeats, "warmups": 1,
            "elapsed_ms": elapsed_ms,
            "p50_ms": statistics.median(elapsed_ms),
            "p95_ms": sorted(elapsed_ms)[math.ceil(.95 * repeats) - 1],
            "rss_after_setup_highwater_kib": baseline,
            "peak_process_rss_kib": peak,
            "polars_threads": pl.thread_pool_size(),
            "result": [[k, str(v)] for k, v in result],
        }

def read_optional(path):
    p = Path(path)
    return p.read_text().strip() if p.exists() else None

def run(root, output, repeats):
    if platform.system() != "Linux":
        raise RuntimeError("This RSS reporting experiment is specified for Linux.")
    env = dict(os.environ)
    env["POLARS_MAX_THREADS"] = "2"
    reports = []
    for case in CASES:
        completed = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "--worker", case,
             "--release-root", str(root), "--repeats", str(repeats)],
            env=env, capture_output=True, text=True, check=True,
        )
        reports.append(json.loads(completed.stdout))
    pointer = json.loads((root / "CURRENT.json").read_text())
    manifest = json.loads((root / pointer["release_id"] / "manifest.json").read_text())
    if any(item["release_id"] != pointer["release_id"] for item in reports):
        raise AssertionError("Release changed during comparison")
    stat = os.statvfs(root)
    data = {
        "python": platform.python_version(), "duckdb": duckdb.__version__,
        "polars": pl.__version__, "pyarrow": pa.__version__,
        "platform": platform.platform(), "cpu_count": os.cpu_count(),
        "cpu_affinity_count": len(os.sched_getaffinity(0)),
        "memtotal": next((line for line in Path("/proc/meminfo").read_text().splitlines() if line.startswith("MemTotal:")), None),
        "cgroup_memory_max": read_optional("/sys/fs/cgroup/memory.max"),
        "filesystem_capacity_bytes": stat.f_blocks * stat.f_frsize,
        "duckdb_threads": 2, "duckdb_memory_limit": "512MB",
        "release_id": pointer["release_id"], "source_manifest_sha256": manifest["source_manifest_sha256"],
        "manifest_sha256": pointer["manifest_sha256"],
        "rows": manifest["datasets"]["fact_sales"]["rows"],
        "fact_file_bytes": sum(item["bytes"] for item in manifest["datasets"]["fact_sales"]["files"]),
        "scope": "Warm query/transform/result conversion; one warmup and 20+ repeats per separate Linux process; setup and file validation excluded from timing but included in process peak RSS; no cache purge, no query-only RSS claim",
        "reports": reports,
    }
    rendered = json.dumps(data, indent=2)
    print(rendered)
    if output:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(rendered + "\n")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-root", type=Path, default=ROOT / "data/parquet_releases")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--repeats", type=int, default=20)
    parser.add_argument("--worker", choices=CASES)
    args = parser.parse_args()
    if args.repeats < 20:
        parser.error("At least 20 repeats are required.")
    if args.worker:
        print(json.dumps(worker(args.release_root.resolve(), args.worker, args.repeats)))
    else:
        run(args.release_root.resolve(), args.output, args.repeats)
