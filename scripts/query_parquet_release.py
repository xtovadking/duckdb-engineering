"""Read only the manifest-listed files from the currently approved local release."""
import argparse
from decimal import Decimal
from pathlib import Path

import duckdb
from publish_files import ROOT, read_current, verified_paths

def query(root):
    release, manifest = read_current(root)
    datasets = manifest["datasets"]
    sales_files = verified_paths(release, "fact_sales", datasets["fact_sales"]["files"])
    movement_files = verified_paths(release, "fact_inventory_movements", datasets["fact_inventory_movements"]["files"])
    with duckdb.connect(":memory:") as con:
        sales = con.execute("""
            SELECT COUNT(*), SUM(gross_sales), SUM(net_sales), SUM(quantity),
                   COUNT(DISTINCT order_id)
            FROM read_parquet(?, hive_partitioning=true)
        """, [sales_files]).fetchone()
        stock = con.execute("""
            SELECT SUM(quantity_delta)
            FROM read_parquet(?, hive_partitioning=true)
        """, [movement_files]).fetchone()[0]
    result = (*sales, stock)
    m = manifest["metrics"]
    if result != (m["sales_line_count"], Decimal(m["gross_sales"]), Decimal(m["net_sales"]),
                  m["units_sold"], m["order_count"], m["inventory_on_hand"]):
        raise AssertionError("Published KPI mismatch")
    print("RELEASE", release.name, "sales_lines, gross_sales, net_sales, units_sold, orders, inventory:", result)
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "data/parquet_releases")
    query(parser.parse_args().output)
