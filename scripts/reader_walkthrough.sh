#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONDONTWRITEBYTECODE=1
source .venv/bin/activate
duckdb() { "$PWD/.venv-cli/bin/duckdb" "$@"; }
export RUNTIME__DLTHUB_TELEMETRY=false DBT_SEND_ANONYMOUS_USAGE_STATS=false DBT_VERSION_CHECK=false POLARS_MAX_THREADS=2
run() { printf '\n>>> '; printf '%q ' "$@"; printf '\n'; "$@"; printf 'PASS: %s\n' "$1"; }
run python fixtures/generate.py --rows 100000 --seed 42 --output data/raw
run python scripts/verify_reference_fixture.py --input data/raw
run python tests/test_reference_fixture.py --input data/raw
run duckdb --version
run python scripts/check_environment.py
run duckdb data/ch01_lab.duckdb < sql/01_lab_schema.sql
run duckdb data/ch01_lab.duckdb -c "SELECT COUNT(*), SUM(quantity * unit_price - discount_amount) FROM lab.sales_sample"
run python scripts/check_ch01_lab.py
run python benchmarks/ch01_baseline.py --output data/ch01_baseline.json
run python scripts/bootstrap.py
run python scripts/bootstrap.py
run python scripts/check_ch01_foundation.py
run duckdb -readonly data/edap.duckdb -c "SELECT * FROM analytics.sales_baseline"
run duckdb data/edap.duckdb < sql/02_dims_facts.sql
run duckdb -readonly data/edap.duckdb < sql/02_dimensional_joins.sql
run duckdb -readonly data/edap.duckdb < sql/02_rollup.sql
run duckdb -readonly data/edap.duckdb < sql/02_windows.sql
run python scripts/check_ch02_examples.py
run duckdb -readonly data/edap.duckdb < sql/02_extensions.sql
run duckdb data/edap.duckdb < sql/02_kpis.sql
run duckdb -readonly data/edap.duckdb < sql/02_reconciliation.sql
run python scripts/check_ch02_extensions.py
run python tests/test_kpis.py
run python scripts/build_analytics.py
run python scripts/check_ch02_integrated.py
mkdir -p data/ch03_lab
run duckdb -readonly data/edap.duckdb < sql/03_parquet.sql
run python scripts/shard_ch03_fixture.py
run python scripts/shard_ch03_fixture.py --verify-only
run python scripts/check_ch03_examples.py
run duckdb -readonly data/edap.duckdb < sql/03_partitioned_lab.sql
run python benchmarks/ch03_pruning.py --output data/ch03_pruning.json
run python scripts/check_ch03_http.py
run python scripts/publish_files.py --release-id seed42-v1
run python scripts/publish_files.py --verify-current
run python scripts/query_parquet_release.py
run python scripts/check_ch03_release.py
run duckdb -readonly data/edap.duckdb < sql/03_schema_evolution_lab.sql
run python scripts/check_ch04_examples.py
run python scripts/check_ch04_polars.py
run python benchmarks/ch04_materialization.py --output data/ch04_materialization.json
run python scripts/transforms.py --store S01 --start 2026-01-10 --end 2026-01-12 --engine polars --batch-size 8192
run python tests/test_interop.py
run python scripts/diagnose_python.py
run python scripts/dlt_pipeline.py files --input data/raw --workdir data/ch05_file_lab
run python scripts/check_ch05_ingestion.py --input data/raw --database data/ch05_file_lab/ingestion.duckdb
run python scripts/incremental_sales.py init
run python fixtures/ch05_deltas.py
run python scripts/incremental_sales.py run --input data/ch05_deltas/sales_delta_01.csv --upper 2026-01-26T00:00:00+00:00
run python scripts/incremental_sales.py run --input data/ch05_deltas/sales_delta_02.csv --upper 2026-01-27T00:00:00+00:00
run python tests/test_replay.py
run python scripts/run_pipeline.py init
export BASELINE_MANIFEST_SHA256="$(python -c 'import json; print(json.load(open("data/ch05_pipeline/parquet_releases/CURRENT.json"))["manifest_sha256"])')"
run python fixtures/ch05_integrated_batches.py
run python scripts/run_pipeline.py run --input data/ch05_integrated_batches/batch_01
run python scripts/run_pipeline.py run --input data/ch05_integrated_batches/batch_02
run python scripts/query_parquet_release.py --output data/ch05_pipeline/parquet_releases
run python scripts/run_pipeline.py status
run python tests/test_integrated_pipeline.py
run python scripts/prepare_dbt.py --workdir data/ch05_pipeline --candidate data/ch06_dbt
export EDAP_DBT_DATABASE="$PWD/data/ch06_dbt/edap.duckdb"
run dbt build --project-dir analytics --profiles-dir analytics
run python scripts/prepare_dbt.py --workdir data/ch05_pipeline --candidate data/ch06_incremental
export EDAP_DBT_DATABASE="$PWD/data/ch06_incremental/edap.duckdb"
run python scripts/seed_dbt_facts.py --database "$EDAP_DBT_DATABASE" --release data/ch05_pipeline/parquet_releases/baseline --manifest-sha256 "$BASELINE_MANIFEST_SHA256"
run dbt build --project-dir analytics --profiles-dir analytics
run python scripts/validate_dbt.py --database "$EDAP_DBT_DATABASE"
export EDAP_INGESTION_WORKDIR="$PWD/data/ch05_pipeline" EDAP_BATCH_DIR="$PWD/data/ch05_integrated_batches/batch_02" EDAP_RUN_ROOT="$PWD/data/ch06_runs" EDAP_RUN_ID="manual__governed_analytics" EDAP_GOVERNED_RELEASE_ROOT="$PWD/data/ch06_governed_releases"
for stage in ingest prepare transform validate publish; do run python scripts/workflow_step.py "$stage"; done
run python scripts/governed_release.py --root "$EDAP_GOVERNED_RELEASE_ROOT"
echo "PASS reader progressive principal command sequence"
