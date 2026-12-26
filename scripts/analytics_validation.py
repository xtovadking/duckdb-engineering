"""Reusable Chapter 2 fixed-fixture verification functions."""
import hashlib
import json
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

GOLDEN = ROOT / "fixtures/reference/ch02_kpis_seed42_100k.json"

def load_golden(directory):
    golden = json.loads(GOLDEN.read_text())
    if hashlib.sha256((directory / "manifest.json").read_bytes()).hexdigest() != golden["manifest_sha256"]:
        raise ValueError("KPI suite requires the exact seed-42 100k fixture")
    return golden

def calculate(con, cutoff):
    cursor = con.execute("SELECT * FROM analytics.business_kpis")
    actual = dict(zip((c[0] for c in cursor.description), cursor.fetchone()))
    for store, amount in con.execute("""
        SELECT store_id, SUM(net_sales)
        FROM analytics.fact_sales GROUP BY store_id
    """).fetchall():
        actual[f"store_{store}_net"] = amount
    actual["sales_before_cutoff"] = con.execute("""
        SELECT SUM(net_sales) FROM analytics.fact_sales WHERE sold_at < CAST(? AS TIMESTAMPTZ)
    """, [cutoff]).fetchone()[0]
    actual["inventory_before_cutoff"] = con.execute("""
        SELECT SUM(quantity_delta) FROM analytics.fact_inventory_movements
        WHERE movement_at < CAST(? AS TIMESTAMPTZ)
    """, [cutoff]).fetchone()[0]
    return actual

def compare(actual, expected):
    if set(actual) != set(expected):
        raise AssertionError("Metric keys differ")
    for name, value in expected.items():
        target = Decimal(value) if isinstance(value, str) else value
        if actual[name] != target:
            raise AssertionError(f"{name}: expected {target}, got {actual[name]}")

def violations(con):
    return dict(con.execute((ROOT / "sql/02_reconciliation.sql").read_text()).fetchall())

def require_clean(con):
    bad = {name: n for name, n in violations(con).items() if n != 0}
    if bad:
        raise AssertionError(f"Reconciliation failed: {bad}")


def validate_reports(con, directory):
    """Check every reporting grain against independent raw-file calculations."""
    import csv
    from collections import defaultdict
    from datetime import datetime, timezone

    with (directory / "products.csv").open(newline="", encoding="utf-8") as stream:
        categories = {r["product_id"]: r["category"] for r in csv.DictReader(stream)}
    daily = defaultdict(lambda: [0, set(), 0, Decimal("0.00")])
    category = defaultdict(lambda: [0, set(), 0, Decimal("0.00")])
    sales = defaultdict(lambda: [0, Decimal("0.00")])
    inventory = defaultdict(int)
    with (directory / "sales_lines.csv").open(newline="", encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            qty = int(row["quantity"])
            net = qty * Decimal(row["unit_price"]) - Decimal(row["discount_amount"])
            day = datetime.fromisoformat(row["sold_at"]).astimezone(timezone.utc).date()
            store, product = row["store_id"], row["product_id"]
            for bucket in (daily[(day, store)], category[categories[product]]):
                bucket[0] += 1
                bucket[1].add(row["order_id"])
                bucket[2] += qty
                bucket[3] += net
            sales[(store, product)][0] += qty
            sales[(store, product)][1] += net
    with (directory / "inventory_movements.jsonl").open(encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            inventory[(event["store_id"], event["product_id"])] += event["quantity_delta"]
    expected_reports = {
        "daily_store_sales": sorted((*key, values[0], len(values[1]), values[2], values[3])
                                    for key, values in daily.items()),
        "category_sales": sorted((key, values[0], len(values[1]), values[2], values[3])
                                 for key, values in category.items()),
        "inventory_balance_by_store_product": sorted((*key, value) for key, value in inventory.items()),
        "store_product_summary": sorted((*key, *sales.get(key, [0, Decimal("0.00")]), inventory.get(key))
                                        for key in sales.keys() | inventory.keys()),
    }
    counts = {}
    for name, expected in expected_reports.items():
        observed = sorted(con.execute(f"SELECT * FROM analytics.{name}").fetchall())
        if observed != expected:
            raise AssertionError(f"Report mismatch: {name}")
        counts[name] = len(observed)
    return counts
