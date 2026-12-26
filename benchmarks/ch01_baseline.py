"""Warm-query baseline only; excludes database opening, CSV ingestion and cold I/O."""
import argparse
import hashlib
import json
import math
import os
import platform
import statistics
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
QUERY = """
SELECT store_id,
       SUM(quantity * unit_price - discount_amount) AS net_sales
FROM sales_preview
WHERE quantity >= 2
GROUP BY store_id
ORDER BY store_id
"""

def run(workdir, output, repeats):
    os.chdir(workdir)
    with duckdb.connect(":memory:") as con:
        settings = dict(con.execute((ROOT / "sql/01_resource_budget.sql").read_text()).fetchall())
        con.execute((ROOT / "sql/01_execution.sql").read_text())
        rows = con.execute("SELECT COUNT(*) FROM sales_preview").fetchone()[0]
        expected = con.execute(QUERY).fetchall()
        elapsed_ms = []
        for _ in range(repeats):
            start = time.perf_counter()
            result = con.execute(QUERY).fetchall()
            elapsed_ms.append((time.perf_counter() - start) * 1000)
            if result != expected:
                raise RuntimeError("Query result changed across benchmark runs")

    sorted_ms = sorted(elapsed_ms)
    data = {
        "python": platform.python_version(),
        "duckdb": duckdb.__version__,
        "platform": platform.platform(),
        "arch": platform.machine(),
        "cpu_count_reported": os.cpu_count(),
        "cpu_affinity_count": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
        "settings": settings,
        "fixture_sha256": hashlib.sha256(Path("data/raw/sales_lines.csv").read_bytes()).hexdigest(),
        "rows": rows,
        "query": QUERY.strip(),
        "result": [[store, str(net)] for store, net in expected],
        "mode": "warm, in-memory table; includes fetchall; excludes import",
        "warmups": 1,
        "repeats": repeats,
        "elapsed_ms": elapsed_ms,
        "p50_ms": statistics.median(elapsed_ms),
        "p95_ms": sorted_ms[math.ceil(0.95 * repeats) - 1],
        "p95_method": "nearest rank",
    }
    rendered = json.dumps(data, indent=2)
    print(rendered)
    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(rendered + "\n", encoding="utf-8")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workdir", type=Path, default=ROOT)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--repeats", type=int, default=20)
    args = parser.parse_args()
    if args.repeats < 20:
        parser.error("Specify at least 20 repeats for the p95 baseline.")
    run(args.workdir.resolve(), args.output.resolve() if args.output else None, args.repeats)
