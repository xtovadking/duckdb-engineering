"""Explicitly owned DuckDB session over one validated immutable EDAP release."""
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import duckdb

from publish_files import ROOT, read_current, verified_paths

@dataclass(frozen=True)
class ReleaseSession:
    release_id: str
    connection: duckdb.DuckDBPyConnection
    sales_files: tuple[str, ...]

@contextmanager
def open_release(root: Path = ROOT / "data/parquet_releases"):
    # Resolve CURRENT exactly once; files are assumed immutable for this session.
    release, manifest = read_current(root)
    files = verified_paths(release, "fact_sales", manifest["datasets"]["fact_sales"]["files"])
    with duckdb.connect(":memory:") as con:
        con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
        con.read_parquet(files, hive_partitioning=True).create_view("fact_sales")
        yield ReleaseSession(release.name, con, tuple(files))

def store_sales(session: ReleaseSession, store_id: str, start: date, end: date):
    """Count and exact net sales for the half-open UTC date interval."""
    if not isinstance(store_id, str) or not store_id:
        raise ValueError("store_id must be a nonempty string")
    if type(start) is not date or type(end) is not date or start >= end:
        raise ValueError("Supply a nonempty half-open date interval")
    rows = session.connection.execute("""
        SELECT COUNT(*) AS sales_lines, SUM(net_sales) AS net_sales
        FROM fact_sales
        WHERE store_id = ? AND sales_date >= ? AND sales_date < ?
    """, [store_id, start, end]).fetchall()
    return rows[0]

def filtered_store_totals(session: ReleaseSession):
    """Return a relation with the Chapter 1 quantity filter; small aggregate."""
    return (session.connection.table("fact_sales")
            .filter("quantity >= 2")
            .project("store_id, net_sales")
            .aggregate("store_id, SUM(net_sales) AS net_sales", "store_id")
            .order("store_id"))
