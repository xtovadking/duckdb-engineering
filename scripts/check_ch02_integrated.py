"""Integration and SQL troubleshooting controls; only temporary databases."""
import argparse
import tempfile
from pathlib import Path
from unittest.mock import patch

import duckdb
import build_analytics as builder
from bootstrap import bootstrap, ROOT
from analytics_validation import load_golden, calculate, compare, require_clean, violations, validate_reports

def expect_failure(db, directory, invalid_script):
    with patch.object(builder, "MODEL_SCRIPTS", (*builder.MODEL_SCRIPTS, invalid_script)):
        try:
            builder.build_analytics(db, directory)
        except AssertionError as exc:
            if "Report mismatch: daily_store_sales" not in str(exc):
                raise
            print("PASS model failure rejected:", exc)
        else:
            raise AssertionError("Bad report build succeeded")

def run(directory):
    directory = directory.resolve()
    with tempfile.TemporaryDirectory(prefix="edap-ch02-integrated-") as tmp:
        work = Path(tmp)
        db = work / "edap.duckdb"
        bootstrap(db, directory)
        invalid = work / "invalid.sql"
        invalid.write_text("""
            CREATE OR REPLACE VIEW analytics.daily_store_sales AS
            SELECT sales_date, store_id, COUNT(*) AS sales_line_count,
                   COUNT(DISTINCT order_id) AS order_count,
                   SUM(quantity) AS units_sold, SUM(net_sales) AS net_sales
            FROM analytics.fact_sales WHERE store_id <> 'S01'
            GROUP BY sales_date, store_id;
        """)
        expect_failure(db, directory, invalid)
        with duckdb.connect(str(db), read_only=True) as con:
            cols = con.execute("""
                SELECT table_name FROM information_schema.views
                WHERE table_schema = 'analytics' ORDER BY table_name
            """).fetchall()
            assert cols == [("inventory_baseline",), ("sales_baseline",)], cols
        print("PASS failed first build left only Chapter 1 baseline views")
        counts = builder.build_analytics(db, directory)
        assert builder.build_analytics(db, directory) == counts
        expect_failure(db, directory, invalid)
        golden = load_golden(directory)
        with duckdb.connect(str(db), read_only=True) as con:
            compare(calculate(con, golden["exclusive_cutoff_utc"]), golden["metrics"])
            require_clean(con)
            assert validate_reports(con, directory) == counts
        print("PASS failed rebuild preserves previous validated analytics")
        with duckdb.connect(str(db)) as con:
            # Distinct order counts are not additive across categories.
            total = con.execute("SELECT COUNT(DISTINCT order_id) FROM analytics.fact_sales").fetchone()[0]
            category_sum = con.execute("SELECT SUM(order_count) FROM analytics.category_sales").fetchone()[0]
            assert category_sum > total
            print("PASS non-additive order counts:", category_sum, "vs", total)
            nulls = con.execute("""
                SELECT COUNT(*), COUNT(customer_id),
                       COUNT(*) FILTER (WHERE customer_id IS NULL)
                FROM analytics.fact_sales
            """).fetchone()
            assert nulls == (100000, 89998, 10002)
            print("PASS NULL-aware counts:", nulls)
            # Reject a missing dimension member but preserve legitimate anonymous customers.
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute("""
                    CREATE OR REPLACE VIEW analytics.dim_customer AS
                    SELECT customer_id, customer_segment
                    FROM staging.customers WHERE customer_id <> 'C0001'
                """)
                bad = violations(con)
                assert bad["missing_customer_dimension"] > 0, bad
                print("PASS missing customer defect:", bad["missing_customer_dimension"])
            finally:
                con.execute("ROLLBACK")
            require_clean(con)
            plan = con.execute("""
                EXPLAIN ANALYZE
                SELECT store_id, SUM(net_sales)
                FROM analytics.fact_sales GROUP BY store_id
            """).fetchall()
            assert "GROUP BY" in str(plan).upper().replace("_", " ") and "100,000 rows" in str(plan) and "4 rows" in str(plan), str(plan)
            print("PASS EXPLAIN ANALYZE: scan of 100,000 rows and grouped results")
        print("PASS Chapter 2 integrated build, replay, rollback and troubleshooting")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    run(parser.parse_args().input)
