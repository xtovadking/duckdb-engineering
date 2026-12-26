"""Test session-local DuckDB SQL extensions on an isolated EDAP foundation."""
import argparse
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import tempfile
import duckdb
from bootstrap import bootstrap, ROOT

def run(directory):
    with tempfile.TemporaryDirectory(prefix="edap-extensions-") as tmp:
        db = Path(tmp) / "edap.duckdb"
        _, counts, metrics = bootstrap(db, directory)
        with duckdb.connect(str(db)) as con:
            con.execute((ROOT / "sql/02_dims_facts.sql").read_text())
            con.execute((ROOT / "sql/02_extensions.sql").read_text())
            history = {
                "P001": [(datetime.fromisoformat("2026-01-01T00:00:00+00:00"), Decimal("12.00")),
                         (datetime.fromisoformat("2026-01-10T00:00:00+00:00"), Decimal("14.00"))],
                "P002": [(datetime.fromisoformat("2026-01-05T00:00:00+00:00"), Decimal("18.00"))],
            }
            rows = con.execute("SELECT * FROM sales_with_reference_cost").fetchall()
            assert len(rows) == counts["sales_lines"]
            assert len({(r[0], r[1]) for r in rows}) == len(rows)
            matched = 0
            for order, line, product, sold_at, effective_at, cost in rows:
                expected = next(((t, c) for t, c in reversed(history.get(product, [])) if t <= sold_at), (None, None))
                assert (effective_at, cost) == expected
                matched += cost is not None
            print("PASS ASOF:", len(rows), "matched", matched, "unmatched", len(rows)-matched)
            pivot_rows = con.execute("SELECT * FROM daily_store_pivot ORDER BY sales_date").fetchall()
            grouped = dict(((day, store), amount) for day, store, amount in con.execute("""
                SELECT sales_date, store_id, SUM(net_sales)
                FROM analytics.fact_sales GROUP BY sales_date, store_id
            """).fetchall())
            for day, *amounts in pivot_rows:
                assert amounts == [grouped.get((day, f"S0{i}")) for i in range(1, 5)]
            assert sum(amount for row in pivot_rows for amount in row[1:] if amount is not None) == metrics[1]
            print("PASS PIVOT:", len(pivot_rows), "date rows, four fixed store columns")
            assert con.execute("""
                SELECT COUNT(*) FROM analytics.fact_sales
                WHERE line_net(quantity, unit_price, discount_amount) IS DISTINCT FROM net_sales
            """).fetchone() == (0,)
            print("PASS macro: exact row-wise net sales")
            assert con.execute("SELECT COUNT(*), SUM(len(lines)) FROM order_details").fetchone() == (
                metrics[3], counts["sales_lines"]
            )
            assert con.execute("""
                WITH flattened AS (
                    SELECT order_id, UNNEST(lines) AS item FROM order_details
                )
                SELECT COUNT(*), SUM(item.net_sales) FROM flattened
            """).fetchone() == (counts["sales_lines"], metrics[1])
            assert con.execute("""
                WITH flattened AS (
                    SELECT order_id, UNNEST(lines) AS item FROM order_details
                )
                SELECT COUNT(*) FROM (
                    (SELECT order_id, item.line_number, item.product_id, item.quantity, item.net_sales FROM flattened
                     EXCEPT ALL SELECT order_id, line_number, product_id, quantity, net_sales FROM analytics.fact_sales)
                    UNION ALL
                    (SELECT order_id, line_number, product_id, quantity, net_sales FROM analytics.fact_sales
                     EXCEPT ALL SELECT order_id, item.line_number, item.product_id, item.quantity, item.net_sales FROM flattened)
                )
            """).fetchone() == (0,)
            print("PASS nested order facts:", metrics[3], "orders; 100% original projected lines recovered")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    run(parser.parse_args().input)
