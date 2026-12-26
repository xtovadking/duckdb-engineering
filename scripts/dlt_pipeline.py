"""Chapter 5.2 isolated file or PostgreSQL sales snapshot into DuckDB raw tables."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path

# EDAP's local engineering profile does not authorize usage telemetry.
os.environ['RUNTIME__DLTHUB_TELEMETRY'] = 'false'
import dlt
import duckdb
import pyarrow as pa

from validate_fixture import ROOT, validate

CONTRACT = json.loads((ROOT / "fixtures/contracts/retail_v1.json").read_text())
TABLES = CONTRACT["tables"]
BATCH_SIZE = 8192

def file_relation(con, directory, table):
    definition = TABLES[table]
    columns = definition["columns"]
    spec = "{" + ",".join(f"'{name}':'{kind}'" for name, kind in columns.items()) + "}"
    projection = ", ".join(columns)
    if table == "inventory_movements":
        return con.sql(
            f"SELECT {projection} FROM read_json(?, format='newline_delimited', columns={spec})",
            params=[str(directory / f"{table}.jsonl")],
        )
    return con.sql(
        f"SELECT {projection} FROM read_csv(?, header=true, columns={spec}, nullstr='')",
        params=[str(directory / f"{table}.csv")],
    )

def arrow_tables(relation, batch_id, source_id, ingested_at):
    """Emit bounded Arrow tables and explicit ingestion metadata."""
    with relation.to_arrow_reader(batch_size=BATCH_SIZE) as reader:
        for batch in reader:
            size = batch.num_rows
            table = pa.Table.from_batches([batch])
            table = table.append_column("batch_id", pa.array([batch_id] * size, type=pa.string()))
            table = table.append_column("source_id", pa.array([source_id] * size, type=pa.string()))
            table = table.append_column(
                "ingested_at", pa.array([ingested_at] * size, type=pa.timestamp("us", tz="UTC"))
            )
            yield table

def file_resource(directory, table, batch_id, ingested_at):
    if table not in TABLES:
        raise ValueError("Unknown source table")
    def extract():
        with duckdb.connect(":memory:") as con:
            con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
            relation = file_relation(con, directory, table)
            yield from arrow_tables(relation, batch_id, "files:retail_v1", ingested_at)
    return dlt.resource(extract, name=table, primary_key=TABLES[table]["key"],
                        write_disposition="replace")

def postgres_sales_relation(con, catalog="pg_src"):
    # Only these internal catalog aliases are allowed; never arbitrary user SQL.
    if catalog not in ("pg_src", "local_src"):
        raise ValueError("Unknown source catalog")
    projection = ", ".join(TABLES["sales_lines"]["columns"])
    return con.sql(f"SELECT {projection} FROM {catalog}.public.sales_lines")

def postgres_resource(batch_id, ingested_at):
    @dlt.resource(name="sales_lines", primary_key=["order_id", "line_number"],
                  write_disposition="replace")
    def extract():
        for key in ("PGHOST", "PGDATABASE", "PGUSER"):
            if not os.environ.get(key):
                raise ValueError(f"Set {key} for the PostgreSQL source")
        with duckdb.connect(":memory:") as con:
            con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
            con.execute("LOAD postgres")
            con.execute("ATTACH '' AS pg_src (TYPE postgres, READ_ONLY)")
            relation = postgres_sales_relation(con)
            yield from arrow_tables(relation, batch_id, "postgres:retail_v1", ingested_at)
    return extract()

def load_snapshot(resources, workdir, pipeline_name):
    """Fresh isolated candidate only; not a recoverable incremental load."""
    workdir = workdir.resolve()
    workdir.mkdir(parents=True, exist_ok=True)
    if any(workdir.iterdir()):
        raise ValueError(f"Chapter 5.2 requires an empty candidate directory: {workdir}")
    database = workdir / "ingestion.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name=pipeline_name,
        pipelines_dir=str(workdir / "dlt_state"),
        destination=dlt.destinations.duckdb(credentials=str(database)),
        dataset_name="raw",
    )
    info = pipeline.run(resources, loader_file_format="parquet")
    info.raise_on_failed_jobs()
    if not info.loads_ids:
        raise RuntimeError("No load package completed")
    return database, list(info.loads_ids)

def run_files(directory, workdir):
    directory = directory.resolve()
    validate(directory)
    batch_id = hashlib.sha256((directory / "manifest.json").read_bytes()).hexdigest()
    ingested_at = datetime.now(timezone.utc)
    resources = [file_resource(directory, table, batch_id, ingested_at) for table in TABLES]
    return load_snapshot(resources, workdir, "edap_file_ingestion")

def run_postgres(workdir, batch_id):
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("Supply a nonempty source batch label")
    resource = postgres_resource(batch_id, datetime.now(timezone.utc))
    return load_snapshot([resource], workdir, "edap_postgres_ingestion")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="source", required=True)
    files = sub.add_parser("files")
    files.add_argument("--input", type=Path, default=ROOT / "data/raw")
    files.add_argument("--workdir", type=Path, default=ROOT / "data/ch05_file_lab")
    pg = sub.add_parser("postgres")
    pg.add_argument("--batch-id", required=True)
    pg.add_argument("--workdir", type=Path, default=ROOT / "data/ch05_postgres_lab")
    args = parser.parse_args()
    if args.source == "files":
        database, loads = run_files(args.input, args.workdir)
    else:
        database, loads = run_postgres(args.workdir, args.batch_id)
    print(json.dumps({"candidate_database": str(database), "load_ids": loads}))

if __name__ == "__main__":
    main()
