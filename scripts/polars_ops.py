"""Polars operations over the captured, manifest-validated EDAP release."""
import polars as pl

from db import ReleaseSession, filtered_store_totals

def aggregate_store(frame):
    """Same quantity >= 2 filter and exact net-sales calculation for eager/lazy frames."""
    return (
        frame.filter(pl.col("quantity") >= 2)
        .group_by("store_id")
        .agg(pl.col("net_sales").sum().alias("net_sales"))
        .sort("store_id")
    )

def duckdb_aggregate_frame(session: ReleaseSession) -> pl.DataFrame:
    return filtered_store_totals(session).pl()

def eager_store_totals(session: ReleaseSession) -> pl.DataFrame:
    frame = session.connection.sql(
        "SELECT store_id, quantity, net_sales FROM fact_sales"
    ).pl()
    return aggregate_store(frame)

def duckdb_lazy_store_totals(session: ReleaseSession) -> pl.LazyFrame:
    frame = session.connection.sql(
        "SELECT store_id, quantity, net_sales FROM fact_sales"
    ).pl(lazy=True)
    return aggregate_store(frame)

def lazy_store_totals(session: ReleaseSession) -> pl.LazyFrame:
    frame = pl.scan_parquet(list(session.sales_files), hive_partitioning=True)
    return aggregate_store(frame)
