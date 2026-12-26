"""Fixed seed-42 / 100k KPI cases and failure-sensitive reconciliation gates."""
import argparse
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from bootstrap import bootstrap

from analytics_validation import load_golden, calculate, compare, violations, require_clean

def run(directory):
    directory = directory.resolve()
    golden = load_golden(directory)
    with tempfile.TemporaryDirectory(prefix="edap-kpis-") as tmp:
        db = Path(tmp) / "edap.duckdb"
        bootstrap(db, directory)
        with duckdb.connect(str(db)) as con:
            con.execute((ROOT / "sql/02_dims_facts.sql").read_text())
            con.execute((ROOT / "sql/02_kpis.sql").read_text())
            con.execute("SET TimeZone = 'America/Los_Angeles'")
            actual = calculate(con, golden["exclusive_cutoff_utc"])
            compare(actual, golden["metrics"])
            print("PASS", len(actual), "fixed KPI cases:", actual)
            require_clean(con)
            print("PASS", len(violations(con)), "zero-violation checks:", violations(con))

            # A duplicate dimension key simulates an unsafe enrichment join.
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute("""
                    CREATE OR REPLACE VIEW analytics.dim_product AS
                    WITH p AS (
                        SELECT p.product_id, p.product_name, p.category,
                               p.supplier_id, s.supplier_name
                        FROM staging.products p
                        JOIN staging.suppliers s USING (supplier_id)
                    )
                    SELECT * FROM p UNION ALL SELECT * FROM p WHERE product_id = 'P001'
                """)
                bad = violations(con)
                assert bad["sales_join_grain"] > 0, bad
                try:
                    require_clean(con)
                except AssertionError as exc:
                    print("PASS fanout negative control:", exc)
                else:
                    raise AssertionError("Fanout accepted")
            finally:
                con.execute("ROLLBACK")
            require_clean(con)

            # Alter the expected result by one cent to confirm exact money comparison.
            wrong = dict(golden["metrics"])
            wrong["net_sales"] = str(Decimal(wrong["net_sales"]) + Decimal("0.01"))
            try:
                compare(actual, wrong)
            except AssertionError as exc:
                print("PASS monetary negative control:", exc)
            else:
                raise AssertionError("One-cent discrepancy accepted")
        with duckdb.connect(str(db), read_only=True) as con:
            compare(calculate(con, golden["exclusive_cutoff_utc"]), golden["metrics"])
            require_clean(con)
    print("PASS: fixed KPI suite, two negative controls and persistent reopening")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    run(parser.parse_args().input)
