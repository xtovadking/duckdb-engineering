"""Focused Python API / Arrow checks on the validated Chapter 3 publication."""
import argparse
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc

from db import ROOT, open_release, store_sales, filtered_store_totals
from interop import sales_batches, summarize_batches, validate_arrow_schema

def run(root: Path):
    with open_release(root) as session:
        con = session.connection
        print("Release", session.release_id)
        result = store_sales(session, "S01", date(2026,1,10), date(2026,1,12))
        assert result == (2205, Decimal("789624.51")), result
        assert store_sales(session, "S01' OR 1=1 --", date(2026,1,10), date(2026,1,12)) == (0, None)
        try:
            store_sales(session, "S01", date(2026,1,12), date(2026,1,10))
        except ValueError:
            print("PASS parameter binding, empty filter result and rejected inverted interval", result)
        else:
            raise AssertionError("Invalid interval accepted")
        expected_totals = [
            ("S01", Decimal("8475070.42")),
            ("S02", Decimal("8531290.99")),
            ("S03", Decimal("8560399.64")),
            ("S04", Decimal("8345481.52")),
        ]
        assert filtered_store_totals(session).fetchall() == expected_totals
        table = filtered_store_totals(session).to_arrow_table()
        assert table.num_rows == 4
        assert table.column("net_sales").type == pa.decimal128(38, 2)
        assert pc.sum(table.column("net_sales")).as_py() == Decimal("33912242.57")
        print("PASS relational operations, small Arrow Table", table.schema)

        summary = summarize_batches(session, 8192)
        assert summary["rows"] == 100000
        assert summary["net_sales"] == Decimal("36336360.55")
        assert summary["unidentified_sales_lines"] == 10002
        assert summary["max_batch_rows"] <= 8192
        print("PASS full streaming Arrow summary", summary)

        # Round-trip every batch through a separate DuckDB connection.
        rows = 0
        net = Decimal("0.00")
        nulls = 0
        with duckdb.connect(":memory:") as other, sales_batches(session, 8192) as reader:
            other.execute("SET TimeZone='UTC'")
            validate_arrow_schema(reader.schema)
            for batch in reader:
                imported = other.from_arrow(batch)
                assert imported.to_arrow_table().equals(pa.Table.from_batches([batch])), "Arrow value/type round-trip mismatch"
                result = imported.aggregate(
                    "COUNT(*) AS n, SUM(net_sales) AS total, COUNT(*) FILTER (WHERE customer_id IS NULL) AS missing"
                ).fetchall()[0]
                assert result[0] == batch.num_rows
                assert result[1] == pc.sum(batch.column("net_sales")).as_py()
                assert result[2] == batch.column("customer_id").null_count
                rows += result[0]
                net += result[1]
                nulls += result[2]
            assert (rows, net, nulls) == (100000, Decimal("36336360.55"), 10002)
        print("PASS exact typed reimport of every Arrow batch in a separate DuckDB connection", rows, net, nulls)

        # Intentionally abandon a reader after the first batch; close it via context.
        with sales_batches(session, 8192) as reader:
            b = next(reader)
            assert b.num_rows > 0
            try:
                con.execute("SELECT 1")
            except duckdb.ResourceInUseException as exc:
                print("PASS active reader blocks same-connection query:", exc)
            else:
                raise AssertionError("Unexpected concurrent operation on active reader")
        assert con.execute("SELECT 1").fetchone() == (1,)
        print("PASS early reader close releases connection")
    try:
        con.execute("SELECT 1")
    except duckdb.ConnectionException as exc:
        print("PASS connection closed with session:", exc)
    else:
        raise AssertionError("Connection not closed")
    print("PASS Chapter 4.1–4.2 Python/Arrow checks")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-root", type=Path, default=ROOT / "data/parquet_releases")
    run(parser.parse_args().release_root)
