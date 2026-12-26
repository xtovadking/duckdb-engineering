"""Reusable EDAP report service over one validated Parquet release."""
import argparse
from datetime import date
from decimal import Decimal
import json
from pathlib import Path

from db import ROOT, open_release, store_sales, filtered_store_totals
from interop import summarize_batches
from polars_ops import lazy_store_totals

def build_report(store_id: str, start: date, end: date, *,
                 root: Path = ROOT / "data/parquet_releases",
                 engine: str = "duckdb", batch_size: int = 8192) -> dict:
    """Return detached business metrics, with Decimal values kept exact.

    engine selects the full-release filtered-store aggregation only.
    The requested date-window query uses SQL and the full summary uses Arrow.
    """
    if engine not in ("duckdb", "polars"):
        raise ValueError("engine must be duckdb or polars")
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")
    if not isinstance(store_id, str) or not store_id:
        raise ValueError("store_id must be a nonempty string")
    if type(start) is not date or type(end) is not date or start >= end:
        raise ValueError("Supply a nonempty half-open date interval")
    with open_release(root) as session:
        count, net = store_sales(session, store_id, start, end)
        if engine == "duckdb":
            totals = filtered_store_totals(session).fetchall()
        else:
            totals = lazy_store_totals(session).collect(
                engine="streaming"
            ).rows()
        summary = summarize_batches(session, batch_size)
        return {
            "release_id": session.release_id,
            "aggregation_engine": engine,
            "store_window": {
                "store_id": store_id, "start": start.isoformat(),
                "end_exclusive": end.isoformat(), "sales_lines": count,
                "net_sales": net,
            },
            "filtered_store_totals": [
                {"store_id": store, "net_sales": value}
                for store, value in totals
            ],
            "full_release": summary,
        }

def decimal_json(value):
    """Use decimal strings at the JSON boundary; reject other unknown types."""
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"Unsupported JSON value: {type(value).__name__}")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-root", type=Path,
                        default=ROOT / "data/parquet_releases")
    parser.add_argument("--store", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--engine", choices=("duckdb", "polars"), default="duckdb")
    parser.add_argument("--batch-size", type=int, default=8192)
    args = parser.parse_args()
    report = build_report(args.store, args.start, args.end,
                          root=args.release_root, engine=args.engine,
                          batch_size=args.batch_size)
    print(json.dumps(report, default=decimal_json, indent=2))

if __name__ == "__main__":
    main()
