"""DuckDB/Arrow/Polars exact value and logical type parity."""
import argparse
from decimal import Decimal
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

from db import ROOT, open_release, filtered_store_totals
from interop import validate_arrow_schema
from polars_ops import (
    aggregate_store, duckdb_aggregate_frame, eager_store_totals,
    duckdb_lazy_store_totals, lazy_store_totals,
)

PROJECTION = ["order_id", "line_number", "store_id", "customer_id", "sold_at", "quantity", "net_sales"]

def assert_arrow_equivalent(frame, expected):
    if frame.schema["net_sales"] != pl.Decimal(19, 2):
        raise AssertionError("Decimal precision or scale changed")
    if frame.schema["sold_at"] != pl.Datetime("us", "UTC"):
        raise AssertionError("Timestamp precision/zone changed")
    normalized = frame.to_arrow().cast(expected.schema, safe=True)
    if not normalized.equals(expected):
        raise AssertionError("Arrow-normalized frame differs from source")

def run(root):
    with open_release(root) as session:
        con = session.connection
        relation = con.sql("SELECT " + ", ".join(PROJECTION) +
                           " FROM fact_sales ORDER BY order_id,line_number")
        table = relation.to_arrow_table()
        validate_arrow_schema(table.schema)
        assert table.num_rows == 100000
        eager = relation.pl()
        arrow_frame = pl.from_arrow(table, rechunk=False)
        lazy_full = (pl.scan_parquet(list(session.sales_files), hive_partitioning=True)
                     .select(PROJECTION).sort(["order_id", "line_number"])
                     .collect(engine="streaming"))
        for frame in (eager, arrow_frame, lazy_full):
            assert_arrow_equivalent(frame, table)
        assert eager["customer_id"].null_count() == 10002
        assert eager["net_sales"].sum() == Decimal("36336360.55")
        print("PASS 100000 projected rows: DuckDB .pl, pl.from_arrow, direct lazy scan")
        print("Logical Polars schema", eager.schema, "estimated_size", eager.estimated_size())
        print("Arrow physical string types:", table.schema.field("order_id").type, eager.to_arrow().schema.field("order_id").type)
        print("PASS safe Arrow normalization, exact values, decimals, UTC, nulls")

        expected = filtered_store_totals(session).fetchall()
        eager_totals = eager_store_totals(session)
        lazy_plan = lazy_store_totals(session)
        assert "PROJECT 3/15 COLUMNS" in lazy_plan.explain(optimized=True)
        assert "SELECTION" in lazy_plan.explain(optimized=True)
        for result in (duckdb_aggregate_frame(session), eager_totals,
                       duckdb_lazy_store_totals(session).collect(),
                       lazy_plan.collect(engine="streaming")):
            assert result.rows() == expected
        print("PASS same filtered store totals:", expected)
        print("Lazy optimized scan projects 3 of 15 columns and pushes filter")
        # Explicit registration and reverse DuckDB SQL over eager and lazy inputs.
        con.register("polars_sales", eager)
        try:
            actual = con.sql("""
                SELECT store_id, SUM(net_sales) AS net_sales
                FROM polars_sales WHERE quantity >= 2
                GROUP BY store_id ORDER BY store_id
            """).fetchall()
            assert actual == expected
        finally:
            con.unregister("polars_sales")
        con.register("polars_lazy_sales", pl.scan_parquet(list(session.sales_files), hive_partitioning=True))
        try:
            assert con.sql("""
                SELECT store_id, SUM(net_sales) AS net_sales
                FROM polars_lazy_sales WHERE quantity >= 2
                GROUP BY store_id ORDER BY store_id
            """).fetchall() == expected
        finally:
            con.unregister("polars_lazy_sales")
        print("PASS DuckDB queries over registered Polars DataFrame and native LazyFrame")
    print("PASS Chapter 4.3 integration")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-root", type=Path, default=ROOT / "data/parquet_releases")
    run(parser.parse_args().release_root)
