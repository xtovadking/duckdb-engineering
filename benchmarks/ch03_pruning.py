"""Warm Parquet query comparison, with exact result checks and actual plans."""
import argparse
import json
import math
import os
import platform
import statistics
import sys
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from check_ch03_examples import check_equal

QUERY = """
SELECT COUNT(*) AS sales_lines, SUM(net_sales) AS net_sales
FROM {relation}
WHERE store_id = 'S01'
  AND sales_date >= DATE '2026-01-10'
  AND sales_date < DATE '2026-01-12'
"""
UNPARTITIONED = "read_parquet('data/ch03_lab/sales_zstd.parquet')"
PARTITIONED = "read_parquet('data/ch03_lab/partitioned_sales/store_id=*/*.parquet', hive_partitioning=true)"

def run(workdir, output, repeats=20):
    prev = Path.cwd()
    os.chdir(workdir)
    try:
        with duckdb.connect(str(Path("data/edap.duckdb").resolve()), read_only=True) as con:
            con.execute("SET threads=1")
            con.execute("SET memory_limit='512MB'")
            con.execute("SET TimeZone='UTC'")
            expected = con.execute(QUERY.format(relation="analytics.fact_sales")).fetchone()
            # Hive key is reconstructed and may have a different ordinal column position.
            fact_fields = [r[0] for r in con.execute("DESCRIBE SELECT * FROM analytics.fact_sales").fetchall()]
            projection = ", ".join(fact_fields)
            observed_types = con.execute(f"DESCRIBE SELECT {projection} FROM {PARTITIONED}").fetchall()
            expected_types = con.execute("DESCRIBE SELECT * FROM analytics.fact_sales").fetchall()
            assert [(r[0],r[1]) for r in observed_types] == [(r[0],r[1]) for r in expected_types]
            check_equal(con, "analytics.fact_sales", f"(SELECT {projection} FROM {PARTITIONED})")
            queries = {"unpartitioned": QUERY.format(relation=UNPARTITIONED), "partitioned": QUERY.format(relation=PARTITIONED)}
            plans = {}
            timings = {name: [] for name in queries}
            for name, query in queries.items():
                assert con.execute(query).fetchone() == expected
                plans[name] = con.execute("EXPLAIN ANALYZE " + query).fetchall()[0][1]
            for i in range(repeats):
                # Alternate order to reduce systematic first-query bias.
                order = list(queries) if i % 2 == 0 else list(reversed(queries))
                for name in order:
                    start = time.perf_counter()
                    result = con.execute(queries[name]).fetchone()
                    timings[name].append((time.perf_counter()-start)*1000)
                    if result != expected:
                        raise AssertionError("Result changed during timed iteration")
            data = {
                "duckdb": duckdb.__version__, "python": platform.python_version(),
                "platform": platform.platform(), "threads": 1, "memory_limit": "512MB",
                "rows_total": con.execute("SELECT COUNT(*) FROM analytics.fact_sales").fetchone()[0],
                "manifest_sha256": con.execute("SELECT manifest_sha256 FROM edap_meta.foundation").fetchone()[0],
                "cpu_count_reported": os.cpu_count(),
                "cpu_affinity_count": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
                "unpartitioned_size_bytes": Path("data/ch03_lab/sales_zstd.parquet").stat().st_size,
                "partitioned_size_bytes": sum(p.stat().st_size for p in Path("data/ch03_lab/partitioned_sales").rglob("*.parquet")),
                "result": [expected[0], str(expected[1])], "queries": queries,
                "warmups_per_query": 1, "explain_analyze_runs_per_query": 1,
                "repeats_per_query": repeats, "mode": "warm local file scans; elapsed query+fetch; export excluded",
                "files": sorted(str(p) for p in Path("data/ch03_lab/partitioned_sales").rglob("*.parquet")),
                "plans": plans, "elapsed_ms": timings,
                "summary": {name: {"p50_ms": statistics.median(t),
                                   "p95_ms": sorted(t)[math.ceil(.95*len(t))-1]}
                            for name,t in timings.items()},
            }
        print(json.dumps(data, indent=2))
        if output:
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(data, indent=2)+"\n")
        return data
    finally:
        os.chdir(prev)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workdir", type=Path, default=ROOT)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--repeats", type=int, default=20)
    args = parser.parse_args()
    if args.repeats < 20:
        parser.error("At least 20 repeats required.")
    run(args.workdir.resolve(), args.output.resolve() if args.output else None, args.repeats)
