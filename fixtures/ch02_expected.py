"""Derive fixed reference metrics independently from raw fixture data."""
import argparse
import csv
import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

CUTOFF = datetime(2026, 1, 2, tzinfo=timezone.utc)
MONEY_KEYS = ("gross_sales", "total_discount", "net_sales", "sales_before_cutoff",
              "store_S01_net", "store_S02_net", "store_S03_net", "store_S04_net")

def calculate(directory):
    sums = {k: Decimal("0.00") for k in MONEY_KEYS}
    values = {k: 0 for k in ("sales_line_count", "units_sold", "unidentified_sales_lines",
                            "inventory_movement_count", "inventory_on_hand", "inventory_before_cutoff")}
    orders = set()
    with (directory / "sales_lines.csv").open(newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            gross = int(row["quantity"]) * Decimal(row["unit_price"])
            discount = Decimal(row["discount_amount"])
            net = gross - discount
            sums["gross_sales"] += gross
            sums["total_discount"] += discount
            sums["net_sales"] += net
            sums[f"store_{row['store_id']}_net"] += net
            if datetime.fromisoformat(row["sold_at"]) < CUTOFF:
                sums["sales_before_cutoff"] += net
            values["sales_line_count"] += 1
            values["units_sold"] += int(row["quantity"])
            values["unidentified_sales_lines"] += not row["customer_id"]
            orders.add(row["order_id"])
    values["order_count"] = len(orders)
    with (directory / "inventory_movements.jsonl").open(encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            values["inventory_movement_count"] += 1
            values["inventory_on_hand"] += row["quantity_delta"]
            if datetime.fromisoformat(row["movement_at"]) < CUTOFF:
                values["inventory_before_cutoff"] += row["quantity_delta"]
    return {
        "manifest_sha256": hashlib.sha256((directory / "manifest.json").read_bytes()).hexdigest(),
        "exclusive_cutoff_utc": CUTOFF.isoformat(),
        "metrics": {**values, **{k: str(v) for k, v in sums.items()}},
    }

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.output.open("x", encoding="utf-8") as f:
        json.dump(calculate(args.input), f, indent=2, sort_keys=True)
        f.write("\n")
