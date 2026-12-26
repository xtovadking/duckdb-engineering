"""Optional live PostgreSQL sales-only validation; keep the source static during lab."""
import argparse
from pathlib import Path
import os
from datetime import datetime, timezone

import duckdb

from dlt_pipeline import ROOT, TABLES, postgres_sales_relation

def verify(database):
    for key in ("PGHOST", "PGDATABASE", "PGUSER"):
        if not os.environ.get(key):
            raise ValueError(f"Set {key} for the PostgreSQL source")
    if not database.is_file():
        raise FileNotFoundError(database)
    with duckdb.connect(":memory:") as con:
        con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
        con.execute("LOAD postgres")
        con.execute("ATTACH '' AS pg_src (TYPE postgres, READ_ONLY)")
        quoted = str(database.resolve()).replace("'", "''")
        con.execute(f"ATTACH '{quoted}' AS candidate (READ_ONLY)")
        postgres_sales_relation(con).create_view("source_sales")
        cols = ", ".join(TABLES["sales_lines"]["columns"])
        source_count = con.sql("SELECT COUNT(*) FROM source_sales").fetchall()[0][0]
        target_count = con.sql("SELECT COUNT(*) FROM candidate.raw.sales_lines").fetchall()[0][0]
        if source_count == 0 or source_count != target_count:
            raise AssertionError("Expected a nonempty static source matching the landed count")
        for left, right in (
            ("source_sales", "candidate.raw.sales_lines"),
            ("candidate.raw.sales_lines", "source_sales"),
        ):
            diff = con.sql(f"""
                SELECT count(*) FROM (
                    SELECT {cols} FROM {left}
                    EXCEPT ALL SELECT {cols} FROM {right}
                )
            """).fetchall()[0][0]
            if diff:
                raise AssertionError(f"PostgreSQL/landing row differences: {diff}")
        if con.sql("""SELECT COUNT(*) FROM candidate.raw.sales_lines
                      WHERE source_id <> 'postgres:retail_v1'
                         OR source_id IS NULL OR batch_id IS NULL OR ingested_at IS NULL""").fetchall()[0][0]:
            raise AssertionError("Missing PostgreSQL source lineage")
        # Bound the extraction by a fixed source window and deterministic tie-breaker.
        lower,upper=con.sql("SELECT min(updated_at), max(updated_at) + INTERVAL 1 MICROSECOND FROM source_sales").fetchall()[0]
        ordered="SELECT updated_at, order_id, line_number, source_version FROM source_sales WHERE updated_at >= ? AND updated_at < ?"
        reference=con.execute(ordered+" ORDER BY updated_at,order_id,line_number",[lower,upper]).fetchall()
        received=[]; after=None
        while True:
            clause=" AND (updated_at,order_id,line_number) > (?,?,?)" if after else ""
            params=[lower,upper]+(list(after) if after else [])+[1000]
            chunk=con.execute(ordered+clause+" ORDER BY updated_at,order_id,line_number LIMIT ?",params).fetchall()
            if not chunk:break
            received.extend(chunk);after=chunk[-1][:3]
        assert received==reference and len(received)==source_count
        # Check enforced read-only attachment and independently inspect server grants.
        try:
            con.execute("DELETE FROM pg_src.public.sales_lines WHERE FALSE")
        except duckdb.Error as exc:
            if not any(w in str(exc).lower() for w in ("read-only","read only","permission","denied")):raise
        else:raise AssertionError("Read-only attachment allowed a write statement")
        # An operator must separately check server-side role grants via psql.
        print("PASS live static PostgreSQL source parity, bounded keyset and read-only attachment", source_count)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path,
                        default=ROOT / "data/ch05_postgres_lab/ingestion.duckdb")
    verify(parser.parse_args().database)
