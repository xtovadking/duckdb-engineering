"""Test Chapter 3.1–3.2 file labs with an isolated built EDAP foundation."""
import argparse
import os
from pathlib import Path
import shutil
import tempfile
from decimal import Decimal

import duckdb

from bootstrap import bootstrap, ROOT
from build_analytics import build_analytics
from shard_ch03_fixture import make_shards, verify_shards

def check_equal(con, left, right):
    # The inputs are fixed internal SQL relation expressions, not user input.
    mismatch = con.execute(f"""
        SELECT COUNT(*) FROM (
            (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})
            UNION ALL
            (SELECT * FROM {right} EXCEPT ALL SELECT * FROM {left})
        )
    """).fetchone()[0]
    if mismatch:
        raise AssertionError(f"Row differences: {mismatch}")

def run(directory):
    directory = directory.resolve()
    previous_cwd = Path.cwd()
    with tempfile.TemporaryDirectory(prefix="edap-ch03-") as tmp:
        work = Path(tmp)
        db = work / "data/edap.duckdb"
        lab = work / "data/ch03_lab"
        lab.mkdir(parents=True)
        _, counts, metrics = bootstrap(db, directory)
        build_analytics(db, directory)
        manifest = make_shards(directory, lab / "input", 50000)
        try:
            os.chdir(work)
            with duckdb.connect(str(db), read_only=True) as con:
                meta = con.execute((ROOT / "sql/03_parquet.sql").read_text()).fetchall()
                print("ZSTD date row-group metadata:", meta)
                left_types = con.execute("DESCRIBE SELECT * FROM analytics.fact_sales").fetchall()
                for variant in ("zstd", "snappy"):
                    path = f"data/ch03_lab/sales_{variant}.parquet"
                    right_types = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall()
                    assert [(r[0],r[1]) for r in left_types] == [(r[0],r[1]) for r in right_types], (left_types,right_types)
                    check_equal(con, "analytics.fact_sales", f"read_parquet('{path}')")
                    rowgroups = con.execute(f"""
                        SELECT DISTINCT row_group_id,row_group_num_rows,compression
                        FROM parquet_metadata('{path}') WHERE path_in_schema='sales_date'
                        ORDER BY row_group_id
                    """).fetchall()
                    assert sum(r[1] for r in rowgroups) == counts["sales_lines"]
                    assert all(r[2].lower() == variant for r in rowgroups)
                    assert con.execute(f"SELECT SUM(net_sales) FROM read_parquet('{path}')").fetchone() == (metrics[1],)
                    print("PASS", variant, "size_bytes", Path(path).stat().st_size, "row groups", rowgroups)
                observed = con.execute((ROOT / "sql/03_ingest_files.sql").read_text()).fetchall()
                print("Source sales shard counts:", observed)
                for entity, batch in [("sales_lines","sales_file_batch"), ("inventory_movements","inventory_file_batch")]:
                    types = con.execute(f"DESCRIBE SELECT * FROM staging.{entity}").fetchall()
                    loaded_types = con.execute(f"DESCRIBE SELECT * EXCLUDE(source_file) FROM {batch}").fetchall()
                    assert [(r[0],r[1]) for r in types] == [(r[0],r[1]) for r in loaded_types]
                    check_equal(con, f"staging.{entity}", f"(SELECT * EXCLUDE(source_file) FROM {batch})")
                    shards = con.execute(f"SELECT source_file, COUNT(*) FROM {batch} GROUP BY source_file").fetchall()
                    observed_counts = {Path(path).relative_to("data/ch03_lab/input").as_posix(): n for path,n in shards}
                    prefix = "sales/" if entity == "sales_lines" else "inventory/"
                    expected_counts = {p: v["rows"] for p,v in manifest["files"].items() if p.startswith(prefix)}
                    assert observed_counts == expected_counts, (observed_counts, expected_counts)
                    print("PASS", entity, "source file counts", observed_counts)
                assert con.execute("SELECT SUM(quantity*unit_price-discount_amount) FROM sales_file_batch").fetchone() == (metrics[1],)
                assert con.execute("SELECT SUM(quantity_delta) FROM inventory_file_batch").fetchone() == (metrics[4],)
                assert con.execute("SELECT COUNT(*) FROM sales_file_batch WHERE customer_id IS NULL").fetchone() == (10002,)
                print("PASS: exact monetary, inventory and nullable customer parity")
        finally:
            os.chdir(previous_cwd)
        # The checked manifest prevents a glob from silently accepting an extra copy.
        copied = lab / "input/sales/part-duplicate.csv"
        shutil.copyfile(lab / "input/sales/part-000.csv", copied)
        try:
            verify_shards(lab / "input")
        except ValueError as exc:
            assert "Unexpected" in str(exc)
            print("PASS duplicate-file negative control:", exc)
        else:
            raise AssertionError("Extra shard not rejected")
        copied.unlink()
        verify_shards(lab / "input")
        print("PASS Chapter 3.1–3.2 checks")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    run(parser.parse_args().input)
