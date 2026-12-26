"""Integrated 100k EDAP Python/Arrow/Polars acceptance and negative controls."""
import argparse
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
import shutil
import sys
import tempfile
from unittest.mock import patch

import duckdb
import pyarrow as pa

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from db import open_release, filtered_store_totals
from diagnose_python import resource_snapshot
from interop import validate_arrow_schema, sales_batches
from transforms import build_report, decimal_json

START = date(2026, 1, 10)
END = date(2026, 1, 12)
EXPECTED_TOTALS = [
    {"store_id": "S01", "net_sales": Decimal("8475070.42")},
    {"store_id": "S02", "net_sales": Decimal("8531290.99")},
    {"store_id": "S03", "net_sales": Decimal("8560399.64")},
    {"store_id": "S04", "net_sales": Decimal("8345481.52")},
]

def rejects(exception, action):
    try:
        action()
    except exception:
        return
    raise AssertionError(f"Expected {exception.__name__}")

def run(root):
    reports = [build_report("S01", START, END, root=root, engine=engine,
                            batch_size=size)
               for engine, size in (("duckdb", 8192), ("polars", 2048))]
    for report, size in zip(reports, (8192, 2048)):
        assert report["release_id"] == "seed42-v1"
        assert report["store_window"] == {
            "store_id": "S01", "start": "2026-01-10",
            "end_exclusive": "2026-01-12", "sales_lines": 2205,
            "net_sales": Decimal("789624.51"),
        }
        assert report["filtered_store_totals"] == EXPECTED_TOTALS
        summary = report["full_release"]
        assert (summary["rows"], summary["net_sales"],
                summary["unidentified_sales_lines"]) == (
                    100000, Decimal("36336360.55"), 10002)
        assert 0 < summary["max_batch_rows"] <= size
        wire = json.loads(json.dumps(report, default=decimal_json))
        assert wire["store_window"]["net_sales"] == "789624.51"
        assert wire["full_release"]["net_sales"] == "36336360.55"
        assert isinstance(wire["full_release"]["rows"], int)
        print("PASS", report["aggregation_engine"], "batch size", size,
              "batches", summary["batches"], "max batch rows",
              summary["max_batch_rows"], "max logical bytes",
              summary["max_batch_nbytes"])

    # Bound SQL value cannot change query structure; empty SUM remains None.
    empty = build_report("S01' OR 1=1 --", START, END, root=root)
    assert empty["store_window"]["sales_lines"] == 0
    assert empty["store_window"]["net_sales"] is None
    assert json.loads(json.dumps(empty, default=decimal_json))["store_window"]["net_sales"] is None
    rejects(ValueError, lambda: build_report("S01", END, START, root=root))
    rejects(ValueError, lambda: build_report("S01", START, END, root=root, engine="unknown"))
    rejects(ValueError, lambda: build_report("S01", START, END, root=root, batch_size=0))
    rejects(ValueError, lambda: build_report("S01", START, END, root=root, batch_size=True))
    rejects(TypeError, lambda: decimal_json(object()))
    print("PASS invalid interval, engine, batch sizes, JSON type and empty query")

    # Schema failure and reader cleanup on exceptional exit.
    with open_release(root) as session:
        with sales_batches(session) as reader:
            original = reader.schema
            i = original.get_field_index("net_sales")
            wrong = original.set(i, pa.field("net_sales", pa.float64()))
            rejects(ValueError, lambda: validate_arrow_schema(wrong))
            i = original.get_field_index("sold_at")
            wrong = original.set(i, pa.field("sold_at", pa.timestamp("us")))
            rejects(ValueError, lambda: validate_arrow_schema(wrong))
        def abandon():
            with sales_batches(session) as reader:
                next(reader)
                raise RuntimeError("Injected consumer failure")
        rejects(RuntimeError, abandon)
        assert session.connection.sql("SELECT 1").fetchall() == [(1,)]
        filtered_store_totals(session).fetchall()
        snapshot = resource_snapshot(session)
        assert snapshot["release_id"] == "seed42-v1"
        assert snapshot["threads"] == 2
        assert snapshot["versions"]["duckdb"] == duckdb.__version__
        assert all(r["memory_usage_bytes"] >= 0 for r in snapshot["memory_by_tag"])
        print("PASS schema negative controls, reader cleanup and diagnostic SQL",
              "settings", snapshot["threads"], snapshot["memory_limit"],
              "temporary files", snapshot["temporary_file_count"],
              "temporary bytes", snapshot["temporary_file_bytes"])

    # Simulated report failure still closes its owned connection.
    captured = []
    def fail(session, batch_size):
        captured.append(session.connection)
        raise RuntimeError("Injected processing failure")
    with patch("transforms.summarize_batches", side_effect=fail):
        rejects(RuntimeError, lambda: build_report("S01", START, END, root=root))
    assert len(captured) == 1
    rejects(duckdb.ConnectionException, lambda: captured[0].sql("SELECT 1").fetchall())
    print("PASS report connection cleanup on injected exception")

    # An isolated release copy, never approved data, is corrupted.
    with tempfile.TemporaryDirectory(prefix="edap-interop-") as tmp:
        copy = Path(tmp) / "releases"
        shutil.copytree(root, copy)
        pointer = json.loads((copy / "CURRENT.json").read_text())
        file = next((copy / pointer["release_id"] / "fact_sales").rglob("*.parquet"))
        with file.open("ab") as f:
            f.write(b"corruption-test")
        rejects(ValueError, lambda: build_report("S01", START, END, root=copy))
    print("PASS altered release rejected before report; approved release untouched")
    print("PASS Chapter 4 integrated Python analytical processing checkpoint")

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--release-root", type=Path, default=ROOT / "data/parquet_releases")
    run(p.parse_args().release_root)
