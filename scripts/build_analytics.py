"""Transactionally install and verify the Chapter 2 models for the fixed fixture."""
import argparse
import json
from pathlib import Path

import duckdb
from bootstrap import ROOT, reconcile
from validate_fixture import validate
from analytics_validation import load_golden, calculate, compare, require_clean, validate_reports

MODEL_SCRIPTS = (
    ROOT / "sql/02_dims_facts.sql",
    ROOT / "sql/02_kpis.sql",
    ROOT / "sql/02_business_analytics.sql",
)

def build_analytics(database, directory):
    database, directory = database.resolve(), directory.resolve()
    if not database.is_file():
        raise FileNotFoundError(f"Initialize EDAP first: {database}")
    golden = load_golden(directory)
    validate(directory)
    manifest = json.loads((directory / "manifest.json").read_text())

    with duckdb.connect(str(database)) as con:
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET threads = 2")
        con.execute("SET memory_limit = '512MB'")
        con.execute("BEGIN TRANSACTION")
        try:
            marker = con.execute("""
                SELECT contract_version, manifest_sha256
                FROM edap_meta.foundation WHERE singleton = 1
            """).fetchone()
            if marker != (manifest["contract_version"], golden["manifest_sha256"]):
                raise ValueError("Foundation and reference fixture do not match")
            reconcile(con, manifest)
            for script in MODEL_SCRIPTS:
                con.execute(script.read_text())
            metrics = calculate(con, golden["exclusive_cutoff_utc"])
            compare(metrics, golden["metrics"])
            require_clean(con)
            report_counts = validate_reports(con, directory)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
    print("ANALYTICS READY", report_counts, "KPI cases:", len(metrics))
    return report_counts

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=ROOT / "data/edap.duckdb")
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    args = parser.parse_args()
    build_analytics(args.database, args.input)
