"""Verify completed file candidate, stable keyset pages and PostgreSQL extraction shape."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path

import duckdb
import pyarrow as pa

from dlt_pipeline import (
    ROOT, TABLES, file_relation, arrow_tables, postgres_sales_relation,
    run_files,
)
from watermarks import sales_page

def verify(raw, database):
    manifest = json.loads((raw / "manifest.json").read_text())
    batch_id = hashlib.sha256((raw / "manifest.json").read_bytes()).hexdigest()
    with duckdb.connect(":memory:") as con:
        quoted = str(database).replace("'", "''")
        con.execute(f"ATTACH '{quoted}' AS candidate (READ_ONLY)")
        con.execute("CREATE SCHEMA raw")
        for name in TABLES:
            con.execute(f"CREATE VIEW raw.{name} AS SELECT * FROM candidate.raw.{name}")
        con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
        for name, definition in TABLES.items():
            projection = ", ".join(definition["columns"])
            file_relation(con, raw, name).create_view("source_fixture")
            expected_types = [(key, val.replace("TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE"))
                              for key, val in definition["columns"].items()]
            actual = [(r[0], r[1]) for r in con.sql(f"DESCRIBE SELECT {projection} FROM raw.{name}").fetchall()]
            assert actual == expected_types, (name, actual, expected_types)
            actual_count = con.sql(f"SELECT COUNT(*) FROM raw.{name}").fetchall()[0][0]
            assert actual_count == manifest["row_counts"][name]
            for left, right in [(f"raw.{name}", "source_fixture"), ("source_fixture", f"raw.{name}")]:
                diff = con.sql(f"""
                    SELECT COUNT(*) FROM (
                      SELECT {projection} FROM {left}
                      EXCEPT ALL SELECT {projection} FROM {right}
                    )
                """).fetchall()[0][0]
                assert diff == 0, (name, left, diff)
            keys = ", ".join(definition["key"])
            assert con.sql(f"SELECT COUNT(*) FROM (SELECT {keys} FROM raw.{name} GROUP BY {keys} HAVING COUNT(*) > 1)").fetchall()[0][0] == 0
            required = [c for c in definition["columns"] if c not in definition["nullable"]]
            predicate = " OR ".join(c + " IS NULL" for c in required)
            assert con.sql(f"SELECT COUNT(*) FROM raw.{name} WHERE {predicate}").fetchall()[0][0] == 0
            ids = con.sql(f"SELECT DISTINCT batch_id,source_id FROM raw.{name}").fetchall()
            assert ids == [(batch_id, "files:retail_v1")], ids
            assert con.sql(f"SELECT COUNT(DISTINCT ingested_at), COUNT(*) FILTER (WHERE ingested_at IS NULL) FROM raw.{name}").fetchall()[0] == (1, 0)
            print("PASS exact typed row parity and metadata", name, actual_count)
            con.sql("DROP VIEW source_fixture")
        actual = con.sql("""SELECT SUM(quantity * unit_price), SUM(quantity * unit_price - discount_amount),
            SUM(quantity), COUNT(DISTINCT order_id), COUNT(*) FILTER (WHERE customer_id IS NULL)
            FROM raw.sales_lines""").fetchall()[0]
        assert actual == (Decimal("38247798.63"), Decimal("36336360.55"), 300294, 33334, 10002)
        assert con.sql("SELECT SUM(quantity_delta) FROM raw.inventory_movements").fetchall()[0][0] == 21706
        assert con.sql("SELECT COUNT(*) FROM candidate.raw._dlt_loads WHERE status=0").fetchall()[0][0] == 1
        print("PASS five baseline KPIs and null customers", actual, "inventory", 21706)
        start = datetime(2026, 1, 10, tzinfo=timezone.utc)
        end = datetime(2026, 1, 12, tzinfo=timezone.utc)
        expected = con.execute("""SELECT updated_at,order_id,line_number,source_version FROM raw.sales_lines
            WHERE updated_at >= ? AND updated_at < ? ORDER BY updated_at,order_id,line_number""",
            [start, end]).fetchall()
        all_rows, after, pages, ties = [], None, 0, 0
        while True:
            page = sales_page(con, start, end, after, 257)
            if not page:
                break
            if after is not None and page[0][0] == after[0]:
                ties += 1
            all_rows.extend(page)
            after = page[-1][:3]
            pages += 1
        assert all_rows == expected and len(all_rows) == 8640 and ties > 0
        assert len({(r[1], r[2]) for r in all_rows}) == len(all_rows)
        print("PASS bounded keyset window", len(all_rows), "rows", pages,
              "nonempty pages;", ties, "same-timestamp page boundaries")
        try:
            sales_page(con, end, start)
        except ValueError:
            print("PASS invalid inverted interval rejected")
        else:
            raise AssertionError("Invalid window accepted")
        # Use a local source alias to exercise exact projection and Arrow shape;
        # this is NOT PostgreSQL connectivity or transaction validation.
        con.execute("ATTACH ':memory:' AS local_src")
        con.execute("CREATE SCHEMA local_src.public")
        con.execute("CREATE TABLE local_src.public.sales_lines AS SELECT * EXCLUDE (batch_id,source_id,ingested_at) FROM raw.sales_lines LIMIT 3")
        relation = postgres_sales_relation(con, "local_src")
        batches = list(arrow_tables(relation, "test-pg-shape", "postgres:retail_v1", start))
        table = pa.concat_tables(batches)
        assert table.num_rows == 3
        assert table.schema.field("unit_price").type == pa.decimal128(18,2)
        assert table.schema.field("sold_at").type == pa.timestamp("us", tz="UTC")
        assert table.column("source_id").to_pylist() == ["postgres:retail_v1"] * 3
        print("PASS local-only PostgreSQL projection/Arrow shape (3 rows, no service)")
    try:
        run_files(raw, database.parent)
    except ValueError as exc:
        assert "empty candidate" in str(exc)
        print("PASS populated candidate directory rejected")
    else:
        raise AssertionError("Existing candidate was reused")
    print("PASS Chapter 5.1–5.2 local ingestion checkpoint")

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", type=Path, default=ROOT / "data/raw")
    p.add_argument("--database", type=Path, default=ROOT / "data/ch05_file_lab/ingestion.duckdb")
    args = p.parse_args()
    verify(args.input.resolve(), args.database.resolve())
