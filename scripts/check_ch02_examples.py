"""Chapter 2.1–2.2 checks against Chapter 1's immutable fixture."""
import argparse
import csv
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import tempfile

import duckdb
from bootstrap import bootstrap, ROOT

def require(condition, message):
    if not condition:
        raise AssertionError(message)

def read_rows(directory, table):
    with (directory / f"{table}.csv").open(newline="", encoding="utf-8") as fd:
        yield from csv.DictReader(fd)

def run(directory):
    directory = directory.resolve()
    products = {r["product_id"]: r["category"] for r in read_rows(directory, "products")}
    regions = {r["store_id"]: r["region"] for r in read_rows(directory, "stores")}
    segments = {r["customer_id"]: r["customer_segment"] for r in read_rows(directory, "customers")}
    segments_by_category = defaultdict(lambda: [0, Decimal(0)])
    day_store = defaultdict(Decimal)
    store_sales = defaultdict(Decimal)
    region_sales = defaultdict(Decimal)
    guest_lines = 0
    for row in read_rows(directory, "sales_lines"):
        net = int(row["quantity"]) * Decimal(row["unit_price"]) - Decimal(row["discount_amount"])
        day = datetime.fromisoformat(row["sold_at"]).astimezone(timezone.utc).date()
        store = row["store_id"]
        catseg = (products[row["product_id"]], segments.get(row["customer_id"], "Unidentified"))
        segments_by_category[catseg][0] += 1
        segments_by_category[catseg][1] += net
        day_store[(day, store)] += net
        store_sales[store] += net
        region_sales[regions[store]] += net
        guest_lines += not row["customer_id"]

    with tempfile.TemporaryDirectory(prefix="edap-ch02-") as tmp:
        db = Path(tmp) / "edap.duckdb"
        _, counts, metrics = bootstrap(db, directory)
        with duckdb.connect(str(db)) as con:
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute((ROOT / "sql/02_dims_facts.sql").read_text())
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            con.execute((ROOT / "sql/02_dims_facts.sql").read_text())
        with duckdb.connect(str(db), read_only=True) as con:
            # Switching the session's display timezone should not change model dates.
            con.execute("SET TimeZone = 'America/Los_Angeles'")
            for table, expected in [("dim_product", counts["products"]), ("dim_store", counts["stores"]),
                                    ("dim_customer", counts["customers"]), ("fact_sales", counts["sales_lines"]),
                                    ("fact_inventory_movements", counts["inventory_movements"])]:
                require(con.execute(f"SELECT COUNT(*) FROM analytics.{table}").fetchone()[0] == expected,
                        f"Incorrect grain: {table}")
            require(con.execute("""
                SELECT COUNT(*) FROM (
                    SELECT order_id, line_number FROM analytics.fact_sales
                    GROUP BY order_id, line_number HAVING COUNT(*) > 1
                )
            """).fetchone()[0] == 0, "Duplicate fact key")
            joined = con.execute("""
                SELECT COUNT(*), SUM(f.gross_sales), SUM(f.net_sales), SUM(f.quantity),
                       COUNT(DISTINCT f.order_id), COUNT(*) FILTER (WHERE f.customer_id IS NULL)
                FROM analytics.fact_sales f
                JOIN analytics.dim_product p ON f.product_id = p.product_id
                JOIN analytics.dim_store s ON f.store_id = s.store_id
                JOIN analytics.dim_date d ON f.sales_date = d.date_key
                LEFT JOIN analytics.dim_customer c ON f.customer_id = c.customer_id
            """).fetchone()
            require(joined == (counts["sales_lines"], *metrics[:4], guest_lines), f"Join grain mismatch: {joined}")
            inv = con.execute("""
                SELECT COUNT(*), SUM(f.quantity_delta)
                FROM analytics.fact_inventory_movements f
                JOIN analytics.dim_product p USING (product_id)
                JOIN analytics.dim_store s USING (store_id)
                JOIN analytics.dim_date d ON f.movement_date = d.date_key
            """).fetchone()
            require(inv == (counts["inventory_movements"], metrics[4]), f"Inventory join mismatch: {inv}")
            dates = con.execute("SELECT date_key FROM analytics.dim_date ORDER BY date_key").fetchall()
            require(all(dates[i][0] - dates[i-1][0] == timedelta(days=1) for i in range(1, len(dates))),
                    "Date spine contains gaps or duplicates")
            print("PASS: dimensions and facts; joined sales", joined, "inventory", inv,
                  "date spine", dates[0][0], dates[-1][0], len(dates))

            observed = {(p, s): [n, net] for p, s, n, net in con.execute(
                (ROOT / "sql/02_dimensional_joins.sql").read_text()).fetchall()}
            require(observed == dict(segments_by_category), "Category/customer segment mismatch")
            print("PASS: dimension join / segment groups", len(observed), "unidentified lines", guest_lines)

            rollup = con.execute((ROOT / "sql/02_rollup.sql").read_text()).fetchall()
            expected = {(regions[k], k, 0, 0): v for k, v in store_sales.items()}
            expected.update({(r, None, 0, 1): v for r, v in region_sales.items()})
            expected[(None, None, 1, 1)] = metrics[1]
            require({tuple(r[:4]): r[4] for r in rollup} == expected, "ROLLUP mismatch")
            print("PASS: rollup", len(rollup), "rows; grand total", metrics[1])

            result = con.execute((ROOT / "sql/02_windows.sql").read_text()).fetchall()
            by_date = defaultdict(list)
            for (day, store), net in day_store.items():
                by_date[day].append(net)
            ranks = {day: {net: i + 1 for i, net in enumerate(sorted(set(nets), reverse=True))}
                     for day, nets in by_date.items()}
            cumulative = defaultdict(Decimal)
            expected_windows = []
            for (day, store), net in sorted(day_store.items()):
                cumulative[store] += net
                expected_windows.append((day, store, net, cumulative[store], ranks[day][net]))
            require(result == expected_windows, "Window results mismatch")
            require(dict(cumulative) == dict(store_sales), "Running totals mismatch")
            print("PASS: daily window rows", len(result), "first", result[0], "last", result[-1])
        print("PASS: Chapter 2.1–2.2 checks; retained original Chapter 1 baseline")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    run(parser.parse_args().input)
