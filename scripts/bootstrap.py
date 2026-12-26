"""Initialize one persistent EDAP fixture; reject differing snapshots."""
import argparse
import hashlib
import json
from decimal import Decimal
from pathlib import Path

import duckdb
from validate_fixture import validate

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = json.loads((ROOT / "fixtures/contracts/retail_v1.json").read_text())
LOAD_ORDER = ("suppliers", "products", "stores", "customers", "sales_lines", "inventory_movements")

def reconcile(con, manifest):
    counts = {
        table: con.execute(f"SELECT COUNT(*) FROM staging.{table}").fetchone()[0]
        for table in LOAD_ORDER
    }
    if counts != manifest["row_counts"]:
        raise ValueError(f"Row count mismatch: {counts}")
    gross, net, units, orders = con.execute("SELECT * FROM analytics.sales_baseline").fetchone()
    (stock,) = con.execute("SELECT * FROM analytics.inventory_baseline").fetchone()
    observed = (gross, net, units, orders, stock)
    expected = manifest["expected"]
    if observed != (
        Decimal(expected["gross_sales"]), Decimal(expected["net_sales"]),
        expected["units_sold"], expected["order_count"], expected["inventory_on_hand"],
    ):
        raise ValueError(f"KPI reconciliation failed: {observed}")
    return counts, observed

def load_table(con, directory, table):
    # Identifiers and types come from the checked-in contract, never user input.
    fields = CONTRACT["tables"][table]["columns"]
    columns = ", ".join(fields)
    types = "{" + ", ".join(f"'{name}':'{kind}'" for name, kind in fields.items()) + "}"
    if table == "inventory_movements":
        source = f"read_json(?, format='newline_delimited', columns={types})"
        path = directory / (table + ".jsonl")
    else:
        source = f"read_csv(?, header=true, columns={types}, nullstr='')"
        path = directory / (table + ".csv")
    con.execute(f"INSERT INTO staging.{table} ({columns}) SELECT {columns} FROM {source}", [str(path)])

def bootstrap(database, directory):
    database, directory = database.resolve(), directory.resolve()
    manifest_bytes = (directory / "manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
    validate(directory)
    if (directory / "manifest.json").read_bytes() != manifest_bytes:
        raise ValueError("Source manifest changed during validation")
    database.parent.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(str(database)) as con:
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET threads = 2")
        con.execute("SET memory_limit = '512MB'")
        con.execute("BEGIN TRANSACTION")
        try:
            exists = con.execute("""
                SELECT COUNT(*) FROM information_schema.tables
                WHERE table_schema = 'edap_meta' AND table_name = 'foundation'
            """).fetchone()[0]
            if exists:
                marker = con.execute("""
                    SELECT contract_version, manifest_sha256
                    FROM edap_meta.foundation WHERE singleton = 1
                """).fetchone()
                if marker != (manifest["contract_version"], manifest_hash):
                    raise ValueError("Different or incomplete foundation; use a new database")
                counts, metrics = reconcile(con, manifest)
                status = "UNCHANGED"
            else:
                con.execute((ROOT / "sql/01_bootstrap.sql").read_text())
                for table in LOAD_ORDER:
                    load_table(con, directory, table)
                counts, metrics = reconcile(con, manifest)
                con.execute("""
                    INSERT INTO edap_meta.foundation
                        (singleton, contract_version, manifest_sha256)
                    VALUES (1, ?, ?)
                """, [manifest["contract_version"], manifest_hash])
                status = "INITIALIZED"
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
    print(status, counts, metrics)
    return status, counts, metrics

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=ROOT / "data/edap.duckdb")
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    args = parser.parse_args()
    bootstrap(args.database, args.input)
