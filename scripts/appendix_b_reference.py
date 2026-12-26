"""Executable DuckDB quick-reference checks against a verified local capstone."""
import argparse
from decimal import Decimal
import json
from pathlib import Path
import duckdb

from governed_release import current as governed_current
from lakehouse_release import current as lakehouse_current
from publish_files import read_current, verified_paths, sha256

QUERY = """
SELECT COUNT(*) AS sales_lines, SUM(net_sales) AS net_sales
FROM analytics.fact_sales
WHERE store_id = ? AND sales_date >= CAST(? AS DATE)
  AND sales_date < CAST(? AS DATE)
"""
PARAMS = ["S01", "2026-01-15", "2026-01-22"]

def run(root, output):
    root, output = root.resolve(), output.resolve()
    if output.is_relative_to(root):
        raise ValueError("Use fresh output outside the capstone root")
    g, gm = governed_current(root/"pipeline/governed")
    p, pm = read_current(root/"pipeline/ingestion/parquet_releases")
    l, lm = lakehouse_current(root/"lakehouse_checks/lakehouse")
    if (gm["identity"]["input_release_id"] != p.name
            or gm["identity"]["input_manifest_sha256"] != sha256(p/"manifest.json")
            or lm["source"]["release_id"] != g.name
            or lm["source"]["manifest_sha256"] != sha256(g/"manifest.json")
            or gm["metrics"] != pm["metrics"] or gm["metrics"] != lm["metrics"]):
        raise ValueError("Release lineage mismatch")
    output.mkdir(parents=True, exist_ok=False)
    scratch = output/"spill"; scratch.mkdir()
    export = output/"sales_reference.parquet"
    hashes = {"governed":sha256(g/"governed.duckdb"),
              "parquet_manifest":sha256(p/"manifest.json"),
              "lakehouse_manifest":sha256(l/"manifest.json")}
    with duckdb.connect(str(g/"governed.duckdb"), read_only=True) as con:
        con.execute("SET threads=2; SET memory_limit='512MB'; SET max_temp_directory_size='1GB'")
        con.execute("SET temp_directory = ?", [str(scratch)])
        result = con.execute(QUERY, PARAMS).fetchall()[0]
        assert result == (7461, Decimal("2749671.69"))
        grouped = con.sql("""
            SELECT store_id, SUM(net_sales) AS net_sales
            FROM analytics.fact_sales GROUP BY ALL ORDER BY store_id
        """)
        totals = grouped.fetchall()
        assert len(totals)==4 and sum(x[1] for x in totals)==Decimal(gm["metrics"]["net_sales"])
        arrow_total = Decimal(0); batches = 0
        with grouped.to_arrow_reader(batch_size=2048) as reader:
            for batch in reader:
                arrow_total += sum(batch.column(1).to_pylist()); batches += 1
        assert arrow_total==Decimal(gm["metrics"]["net_sales"])
        assert grouped.pl().height==4
        rank = con.execute("""
            SELECT store_id, sales_date, net_sales,
                   ROW_NUMBER() OVER (
                      PARTITION BY store_id ORDER BY net_sales DESC, sales_date
                   ) AS sales_rank
            FROM analytics.daily_store_sales
            QUALIFY sales_rank=1 ORDER BY store_id
        """).fetchall()
        assert len(rank)==4 and all(x[3]==1 for x in rank)
        explain=con.execute("EXPLAIN ANALYZE "+QUERY, PARAMS).fetchall()
        assert explain
        con.execute("""
            COPY (SELECT store_id, sales_date, net_sales
                  FROM analytics.fact_sales)
            TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
        """, [str(export)])
        settings=con.execute("""
            SELECT name,value FROM duckdb_settings()
            WHERE name IN ('threads','memory_limit','temp_directory','max_temp_directory_size')
            ORDER BY name
        """).fetchall()
    paths = verified_paths(p, "fact_sales", pm["datasets"]["fact_sales"]["files"])
    with duckdb.connect() as con:
        pq = con.execute("""
            SELECT COUNT(*), SUM(net_sales) FROM read_parquet(?, hive_partitioning=true)
            WHERE store_id=? AND sales_date>=CAST(? AS DATE) AND sales_date<CAST(? AS DATE)
        """, [paths,*PARAMS]).fetchall()[0]
        assert pq==result
        exported=con.execute("SELECT COUNT(*),SUM(net_sales) FROM read_parquet(?)",[str(export)]).fetchall()[0]
        assert exported==(gm["metrics"]["sales_line_count"],Decimal(gm["metrics"]["net_sales"]))
        row_groups=con.execute("SELECT COUNT(DISTINCT row_group_id) FROM parquet_metadata(?)",[str(export)]).fetchall()[0][0]
        assert row_groups>=1
        con.execute("SET autoinstall_known_extensions=false; SET allow_unsigned_extensions=false; LOAD ducklake; LOAD iceberg")
        sid=lm["ducklake_snapshot"]
        assert type(sid) is int and sid>=1
        con.execute("ATTACH ? AS lake (READ_ONLY)", ["ducklake:"+str(l/"metadata.ducklake")])
        lake=con.execute(f"SELECT COUNT(*),SUM(net_sales) FROM lake.analytics.fact_sales AT (VERSION => {sid})").fetchall()[0]
        iceberg=con.execute("SELECT COUNT(*),SUM(net_sales) FROM iceberg_scan(?)",[str(l/lm["products"]["fact_sales"]["metadata"])]).fetchall()[0]
        assert lake==iceberg==exported
    assert hashes=={"governed":sha256(g/"governed.duckdb"),"parquet_manifest":sha256(p/"manifest.json"),"lakehouse_manifest":sha256(l/"manifest.json")}
    report={"status":"passed_local","engine":duckdb.__version__,"source_release":g.name,
            "scoped":{"sales_lines":result[0],"net_sales":str(result[1])},
            "total":{"sales_lines":exported[0],"net_sales":str(exported[1])},
            "arrow_batches":batches,"polars_rows":4,"window_rows":len(rank),"parquet_row_groups":row_groups,
            "explain_analyze":"executed","settings":dict(settings),"ducklake_snapshot":sid,
            "iceberg_snapshot":lm["products"]["fact_sales"]["snapshot_id"],"source_hashes_unchanged":True,
            "pending":["live S3","shared PostgreSQL catalog","authenticated REST catalog writes","MotherDuck cloud"]}
    (output/"reference_report.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print(json.dumps(report,indent=2,sort_keys=True))

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    run(a.run_root,a.output)
