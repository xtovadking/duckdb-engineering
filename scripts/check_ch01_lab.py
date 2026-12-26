"""Validate the disposable Chapter 1 database; use a fresh lab file."""
import argparse
from decimal import Decimal
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
BASELINE = (2, Decimal("60.00"))
QUERY = """
SELECT COUNT(*), SUM(quantity * unit_price - discount_amount)
FROM lab.sales_sample
WHERE store_id = ?
"""
def run(db):
    db.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(db)) as con:
        for _ in range(2):
            con.execute((ROOT / "sql/01_lab_schema.sql").read_text())
        assert con.execute(QUERY, ["S01"]).fetchone() == BASELINE
        con.execute("BEGIN TRANSACTION")
        con.execute("INSERT INTO lab.sales_sample VALUES ('O1002', 1, 'S02', 1, 20.00, 0.00)")
        con.execute("ROLLBACK")
        assert con.execute("SELECT COUNT(*) FROM lab.sales_sample WHERE order_id = 'O1002'").fetchone() == (0,)
        print("PASS: rollback leaves no O1002 rows")
        for label, sql in [
            ("invalid quantity", "INSERT INTO lab.sales_sample VALUES ('BAD', 1, 'S02', 0, 10.00, 0.00)"),
            ("excess discount", "INSERT INTO lab.sales_sample VALUES ('BAD', 1, 'S02', 1, 10.00, 11.00)"),
            ("duplicate key", "INSERT INTO lab.sales_sample VALUES ('O1001', 1, 'S01', 2, 25.00, 5.00)"),
        ]:
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute(sql)
            except duckdb.ConstraintException:
                print(f"PASS: {label} rejected")
            else:
                raise AssertionError(f"{label} accepted")
            finally:
                con.execute("ROLLBACK")
        assert con.execute("SELECT COUNT(*) FROM lab.sales_sample").fetchone() == (2,)
    with duckdb.connect(str(db)) as left, duckdb.connect(str(db)) as right:
        left.execute("BEGIN TRANSACTION")
        right.execute("BEGIN TRANSACTION")
        try:
            left.execute("UPDATE lab.sales_sample SET discount_amount = 4.00 WHERE order_id = 'O1001' AND line_number = 1")
            try:
                right.execute("UPDATE lab.sales_sample SET discount_amount = 3.00 WHERE order_id = 'O1001' AND line_number = 1")
            except duckdb.TransactionException as exc:
                print(f"PASS: overlapping update rejected: {exc}")
            else:
                raise AssertionError("Conflicting update accepted")
        finally:
            right.execute("ROLLBACK")
            left.execute("ROLLBACK")
    with duckdb.connect(str(db), read_only=True) as con:
        assert con.execute(QUERY, ["S01"]).fetchone() == BASELINE
        assert con.execute("SELECT COUNT(*) FROM lab.sales_sample").fetchone() == (2,)
        print("PASS: reopened read-only database", con.execute(QUERY, ["S01"]).fetchone())

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=ROOT / "data/ch01_lab.duckdb")
    run(parser.parse_args().database.resolve())
