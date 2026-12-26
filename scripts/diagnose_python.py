"""Collect current DuckDB resource diagnostics after a fully consumed result."""
import argparse
import json
from pathlib import Path

import duckdb
import polars as pl
import pyarrow as pa

from db import ROOT, open_release, filtered_store_totals

def resource_snapshot(session):
    con = session.connection
    threads, memory_limit, temp_directory = con.sql("""
        SELECT current_setting('threads'),
               current_setting('memory_limit'),
               current_setting('temp_directory')
    """).fetchall()[0]
    rows = con.sql("""
        SELECT tag, memory_usage_bytes, temporary_storage_bytes
        FROM duckdb_memory()
        WHERE memory_usage_bytes <> 0 OR temporary_storage_bytes <> 0
        ORDER BY memory_usage_bytes DESC, tag
    """).fetchall()
    count, size = con.sql("""
        SELECT COUNT(*), COALESCE(SUM(size), 0)
        FROM duckdb_temporary_files()
    """).fetchall()[0]
    return {
        "release_id": session.release_id,
        "versions": {"duckdb": duckdb.__version__,
                     "polars": pl.__version__, "pyarrow": pa.__version__},
        "threads": threads, "memory_limit": memory_limit,
        "temp_directory": temp_directory,
        "memory_by_tag": [
            {"tag": tag, "memory_usage_bytes": mem,
             "temporary_storage_bytes": disk}
            for tag, mem, disk in rows
        ],
        "temporary_file_count": count, "temporary_file_bytes": size,
    }

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-root", type=Path,
                        default=ROOT / "data/parquet_releases")
    args = parser.parse_args()
    with open_release(args.release_root) as session:
        filtered_store_totals(session).fetchall()
        print(json.dumps(resource_snapshot(session), indent=2))

if __name__ == "__main__":
    main()
