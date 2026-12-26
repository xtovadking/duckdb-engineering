# EDAP: detailed chapter guide
This is the complete progressive chapter-by-chapter implementation guide for the first-edition candidate. Run commands from the repository root. For the clean capstone and current gate status, see README.md and VERIFICATION.md.

From the edap repository root, with CPython 3.12:
```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.lock
python -m pip check
python scripts/check_environment.py
python scripts/validate_contract.py
python -c "import duckdb; duckdb.connect().execute('SET allow_unsigned_extensions=false; INSTALL avro; INSTALL ducklake; INSTALL iceberg; INSTALL httpfs; INSTALL postgres')"
python fixtures/generate.py --rows 100000 --seed 42 --output data/raw
python scripts/validate_fixture.py --input data/raw
```
Use a new empty output directory for each generator invocation. The generated directory and virtual environment are excluded from version control. The bundled freeze is the Linux x86-64 CPython 3.12.16 resolution; revalidate on other environment profiles. Do not blindly apply it to an Airflow environment. Docker smoke check (requires a working Docker/Compose installation):
```bash
docker compose -f infra/compose.smoke.yml config
docker compose -f infra/compose.smoke.yml run --rm duckdb
```
Container runtime and image digest are pending a Docker-capable host.

## Chapter 1.3–1.4: isolated native-file lab and warm-query baseline

With the core environment active and the 100,000-line fixture generated as above,
install the pinned CLI separately if it is not already available:

```bash
python3.12 -m venv .venv-cli
. .venv-cli/bin/activate
python -m pip install duckdb-cli==2.0.1
duckdb --version
duckdb data/ch01_lab.duckdb < sql/01_lab_schema.sql
duckdb data/ch01_lab.duckdb -c "SELECT COUNT(*), SUM(quantity * unit_price - discount_amount) FROM lab.sales_sample"
deactivate
source .venv/bin/activate
duckdb() { "$PWD/.venv-cli/bin/duckdb" "$@"; }
python scripts/check_ch01_lab.py
python benchmarks/ch01_baseline.py --output data/ch01_baseline.json
```

Run the native-file checks only against the disposable lab database (fresh or seeded by the lab script); never point them at a production database. Close the CLI before opening the Python connection. The benchmark uses the seed-42 100k fixture; its warm-query latency excludes CSV loading and is not an end-to-end pipeline benchmark. A recorded reference run, not a speed guarantee, resides in `benchmarks/reference/ch01_baseline_linux.json`.

## Chapter 1.5–1.6: persistent EDAP foundation

With the source fixture generated and the core Python environment active, run:

```bash
python scripts/bootstrap.py
python scripts/bootstrap.py
python scripts/check_ch01_foundation.py
```

The first bootstrap initializes `data/edap.duckdb`; an identical manifest is
reconciled without reinserting data and reports UNCHANGED. A different manifest
is rejected. The source directory must remain unchanged throughout the build.
This is a one-time snapshot initialization, not an incremental merge pipeline.
The six constrained tables in `staging`, aggregate baseline views in `analytics`,
and initialization marker in `edap_meta.foundation` commit in one transaction.
Use `--database` and `--input` to choose an isolated database and trusted fixture.

Close the writer before opening the database using the CLI or another process:

```bash
duckdb -readonly data/edap.duckdb -c "SELECT * FROM analytics.sales_baseline"
duckdb -readonly data/edap.duckdb -c "SELECT * FROM analytics.inventory_baseline"
```

The acceptance script builds independent temporary databases, verifies an
identical replay, checks rollback of a failed schema/data load, rejects a
different snapshot, and reproduces missing files, read-only DDL, cross-process
lock conflicts, and incompatible connection configurations. All destructive
negative controls are confined to temporary fixtures and databases.

## Chapter 2.1–2.2: dimensional model and advanced SQL

After initializing the Chapter 1 foundation, close other sessions and run:

```bash
duckdb data/edap.duckdb < sql/02_dims_facts.sql
duckdb -readonly data/edap.duckdb < sql/02_dimensional_joins.sql
duckdb -readonly data/edap.duckdb < sql/02_rollup.sql
duckdb -readonly data/edap.duckdb < sql/02_windows.sql
python scripts/check_ch02_examples.py
```

These current-snapshot views preserve the staging business keys and use UTC
calendar dates irrespective of the query session timezone. Sales fact grain is
(order_id, line_number); inventory movement grain is movement_id. The date
spine spans both event streams. Product dimension contains the supplier
attributes. Customer_id remains nullable, with the report presentation label
Unidentified; no synthetic customer identity is created. Do not join facts
at their raw grains; aggregate them separately to a common reporting grain.
The verification script uses an independently rebuilt temporary foundation and
reconciles dimensional joins, rollup and window outputs with Python Decimal
calculations over CSV. Historical dimension versioning is outside this current-snapshot exercise. Chapter 2.4 and 2.5 implement the subsequent KPI and integration checks.

## Chapter 2.3–2.4: SQL extensions and reconciliation

After completing the dimensional views, close other sessions and open a
read-only DuckDB CLI session from the EDAP root:

```bash
duckdb -readonly data/edap.duckdb
```
```sql
.read sql/02_extensions.sql
SELECT COUNT(*) FROM sales_with_reference_cost;
SELECT * FROM daily_store_pivot ORDER BY sales_date;
SELECT * FROM order_details LIMIT 3;
SELECT line_net(2, 25.00, 5.00);
.quit
```

The extension script creates only temporary objects and is intended for one
fresh session. The three synthetic reference costs are illustrative, not actual
EDAP costs or a profit model. ASOF LEFT JOIN retains unmatched facts with NULL
costs. The fixed store-column pivot applies to the four-store fixture only.
The nested list is ordered by line_number; unnesting restores the projected
order-line attributes.

Install the persistent KPI view and run the read-only reconciliation script,
then execute the two isolated test suites in the core Python environment:

```bash
duckdb data/edap.duckdb < sql/02_kpis.sql
duckdb -readonly data/edap.duckdb -c "SELECT * FROM analytics.business_kpis"
duckdb -readonly data/edap.duckdb < sql/02_reconciliation.sql
python scripts/check_ch02_extensions.py
python tests/test_kpis.py
```

The fixed KPI suite requires the exact seed-42 100,000-line fixture; its
independent Python reference values are frozen in
`fixtures/reference/ch02_kpis_seed42_100k.json`. The reference generator
`fixtures/ch02_expected.py` is for reviewing new fixture profiles, not
automatically replacing the golden file to match changed SQL outputs.
All eight reconciliation counts must be zero; displaying the SQL results alone
does not enforce a nonzero process exit. The Python gate enforces failures,
including a synthetic join-fanout defect and a one-cent expected-value
mismatch. This is a focused lab, not the complete release publication gate.

## Chapter 2.5–2.6: integrated analytics build

After the seed-42 100,000-line fixture has been initialized by Chapter 1,
close all other database sessions and execute the transactional builder.
It supersedes the manual model-install commands from Sections 2.1 and 2.4
for this particular fixed fixture, keeping those example scripts unchanged.

```bash
python scripts/build_analytics.py
python scripts/check_ch02_integrated.py
```

The builder requires the exact registered source manifest, installs the six
dimensional/fact views, business_kpis and four reporting views in one transaction,
then compares 15 fixed KPIs, eight integrity checks and all report rows with
independent raw-file results. Failure rolls back candidate definitions; a repeat
build re-creates equivalent views without inserting staging rows. The Chapter 1
database and its baseline views remain unchanged. This is a fixed local
engineering checkpoint, not an incremental pipeline or immutable release.

```bash
duckdb -readonly data/edap.duckdb -c "SELECT * FROM analytics.category_sales ORDER BY net_sales DESC"
duckdb -readonly data/edap.duckdb -c "SELECT SUM(net_sales), SUM(units_sold), SUM(inventory_on_hand) FROM analytics.store_product_summary"
```

The diagnostic integration test uses temporary databases and intentionally
injects a missing store's daily report, a missing customer dimension,
non-additive distinct counts and NULL-aware counts. No production data is
modified. The validation helpers formerly implemented in tests/test_kpis.py are
now shared via scripts/analytics_validation.py; the original test command
remains supported.

## Chapter 3.1–3.2: disposable Parquet and multi-file labs

With Chapter 2 analytics built and all write sessions closed, use a fresh
`data/ch03_lab` directory:

```bash
mkdir -p data/ch03_lab
duckdb -readonly data/edap.duckdb < sql/03_parquet.sql
python scripts/shard_ch03_fixture.py
python scripts/shard_ch03_fixture.py --verify-only
duckdb -readonly data/edap.duckdb
```
```sql
.read sql/03_ingest_files.sql
SELECT COUNT(*), SUM(quantity * unit_price - discount_amount)
FROM sales_file_batch;
SELECT COUNT(*), SUM(quantity_delta) FROM inventory_file_batch;
.quit
```

The first script compares two disposable Parquet files with identical sorting
and selected columns, using one writer thread and a 16,384-row target.
The source sharder generates two CSV sales parts and three JSONL movement parts
for the registered 100,000-line dataset. Verify the exact file set and SHA-256
before scanning the fixed glob; do not change files during validation or import.
The source_file field is diagnostic file lineage only; the temporary batches
do not write to staging or implement the later pipeline's upsert policy.
Run the independent isolated check:

```bash
python scripts/check_ch03_examples.py
```

The Parquet and staging comparisons check names/types and bidirectional
EXCEPT ALL (including nullable values and duplicates), as well as totals and
metadata. The fixture shard output must be new/empty. Neither raw fixture,
generated shards nor mutable database files are bundled.

## Chapter 3.3–3.4: partition pruning and HTTPFS

After Chapter 3.1 has created `sales_zstd.parquet`, create the store-partitioned
snapshot in a fresh lab folder and run the measured warm-query comparison:

```bash
duckdb -readonly data/edap.duckdb < sql/03_partitioned_lab.sql
python benchmarks/ch03_pruning.py --output data/ch03_pruning.json
python scripts/check_ch03_http.py
```

The benchmark validates identical complete fact rows and schema (partition
columns can appear in a different ordinal position), compares the same filtered
query against the original ZSTD file and four Hive store partitions, and records
20 interleaved measurements per layout, actual EXPLAIN ANALYZE plans, source
manifest, sizes, CPU count, and exact results. The reference run
`benchmarks/reference/ch03_pruning_linux.json` is historical evidence only,
not a speed guarantee. The HTTP test starts its own loopback HTTP range-capable
server, reads only the selected lab file, and closes it automatically.
HTTPFS installation may require extension repository access.
No public remote asset or paid service is required.

### Optional live S3-compatible lab (unverified service profile)

A Docker Engine/Compose v2 environment capable of pulling SeaweedFS 4.59 is
required. Use disposable local credentials, not cloud credentials. The service
publishes only S3 port 8333 on loopback; the Compose definition is a lab
configuration pending actual container, authentication and image digest tests.
The `edap-lab/workshop/` prefix is disposable and the upload may replace the
lab object; do not point it at real business data.

```bash
export EDAP_S3_ACCESS_KEY=edap-local-lab
export EDAP_S3_SECRET_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose -f infra/compose.storage.yml config --quiet
docker compose -f infra/compose.storage.yml up -d
# Wait until the local S3 endpoint and edap-lab bucket are ready.
python scripts/check_ch03_s3.py
```

The optional script sets process-local AWS environment credentials and uses an
explicit scoped temporary DuckDB secret. It tests upload, glob/list, exact
Parquet row parity, and rejection of disposable invalid credentials.
`sql/03_remote_io.sql` contains the same local configuration and queries.
SSL is disabled ONLY for the local loopback lab; deployments must use TLS and
least-privilege credentials. No Docker execution was available on the authoring
runner; the SQL secret creation and extension loads were verified separately,
not the S3 service or authentication.

## Chapter 3.5–3.6: validated local Parquet release

After Chapters 1–2 and with all unrelated write connections closed:

```bash
python scripts/publish_files.py --release-id seed42-v1
python scripts/publish_files.py --verify-current
python scripts/query_parquet_release.py
python scripts/check_ch03_release.py
```

The publication is local, fixed seed-42 100k fixture only, and uses one
coordinated publisher. The `data/parquet_releases/seed42-v1/` directory
contains store-partitioned fact_sales and fact_inventory_movements, four
dimension Parquet datasets, and manifest.json. The manifest stores canonical
DuckDB schemas, counts, partition keys, file paths, sizes, SHA-256 and fixed
metrics. The builder verifies upstream quality/reconciliation, validates
candidate file sets, types, per-file counts and hashes, and compares all six
datasets to native views using bidirectional EXCEPT ALL before promoting
the same-filesystem candidate directory. It refuses an existing release ID.
CURRENT.json points to the approved release and manifest SHA-256; it is
replaced atomically under the single-writer assumption. Failed validation
does not advance CURRENT. A failure after directory rename but before pointer
replacement can leave an unreferenced validated directory; do not delete it
automatically. OS crash durability, distributed concurrency and S3 publication
are not established by this local test.

Readers capture CURRENT, validate its manifest/file integrity, and scan only
manifest-listed paths rather than globbing all historical versions. The
reference `fixtures/reference/ch03_release_seed42_v1_manifest.json` is a
record of the authoring run, not a usable manifest without its matching files.
Actual data files are not shipped. Release directory immutability is an
application convention, not WORM enforcement; keep the root trusted and
restrict external modification. SHA-256 checks detect changes relative to a
trusted manifest, not malicious replacement of both data and manifest.

For the separate schema evolution workshop:

```bash
mkdir -p data/ch03_lab
duckdb -readonly data/edap.duckdb < sql/03_schema_evolution_lab.sql
```

The workshop uses a synthetic optional channel attribute on six non-overlapping
projected sales lines only, never adds it to the locked source contract.
The integration suite also verifies strict CSV failure, stored reject
diagnostics, missing paths, altered content and incompatible Parquet schema.
Live S3 acceptance remains an optional unverified service profile.

## Chapter 4.1–4.2: Python relations and Arrow streaming

After publishing the Chapter 3 release, run the examples against its verified
manifest. Use the locked core Python environment (DuckDB 2.0.1, PyArrow 25.0.1).

```bash
python scripts/check_ch04_examples.py
```

The reusable `scripts/db.py` module resolves CURRENT once, validates the
manifest-listed Parquet files and creates a session-local fact_sales view in
an explicitly owned in-memory DuckDB connection. It exposes
`open_release(root)`, `store_sales(session, store_id, start, end)` and
`filtered_store_totals(session)`. Parameterized aggregate queries fetch
their one-row output fully; incomplete DB-API results may otherwise block
later relation execution in DuckDB 2.0. A relation is connection-bound; do not
return it past the owning context. The provided view and fixed query shapes
are application conventions, not a sandbox for arbitrary SQL.

`scripts/interop.py` owns a relation-based Arrow RecordBatchReader via
`sales_batches(session, batch_size=8192)` and performs exact batch reduction
through `summarize_batches(session, batch_size)`. The test checks Arrow schema
(decimal128(19,2), timestamp[us, tz=UTC], nullable customer_id), an aggregate
Arrow Table, exact reimport of every batch on a separate connection,
same-session query rejection during active streaming, and cleanup on early
reader closure. Logical batch sizes are not peak application RSS or a
guarantee of constant query memory. No Polars-specific changes yet.


## Chapter 4.3–4.4: Polars interoperability and materialization lab

Use the same approved seed-42 100,000-row local release and the locked
DuckDB 2.0.1 / Polars 2.2.0 / PyArrow 25.0.1 environment.

```bash
POLARS_MAX_THREADS=2 python scripts/check_ch04_polars.py
python benchmarks/ch04_materialization.py --output data/ch04_materialization.json
```

The release session now also exposes the immutable tuple `sales_files`, the
same verified paths used by DuckDB, allowing Polars to scan the captured
release without independently resolving CURRENT. `scripts/polars_ops.py`
provides an eager and lazy aggregation, direct lazy Parquet scan, and
DuckDB-first aggregation. The test compares all 100,000 projected records
through DuckDB, Polars and Arrow, checking logical decimal/timestamp/null
types and safe Arrow offset-width normalization, plus exact aggregate parity
and SQL over registered eager and lazy frames. The optimized direct scan plan
projects three of fifteen columns and pushes the quantity filter.

The Linux benchmark launches five independent processes, sets both engine
thread pools to two, uses one warmup and 20 measured end-to-end repeats per
workflow, and checks the same frozen exact per-store totals every time.
Manifest verification and startup are outside timing; process-lifetime peak
RSS includes imports and setup. No cache purge, query-only RSS or proof of
disk spilling is implied. The recorded authoring-run raw samples and
environment are in `benchmarks/reference/ch04_materialization_linux.json`;
this is not a universal performance ranking. Integrated module testing and
larger-scale resource profiling remain pending.


## Chapter 4.5–4.6: reusable reporting and troubleshooting

Use the approved seed42-v1 release from Chapter 3 and the locked core
environment. On a POSIX shell set the Polars thread pool before importing it:

```bash
export POLARS_MAX_THREADS=2
python scripts/transforms.py --store S01 --start 2026-01-10 --end 2026-01-12 --engine polars --batch-size 8192
python tests/test_interop.py
python scripts/diagnose_python.py
python -m pip check
```

`build_report(store_id, start, end, *, root, engine, batch_size)` opens
one validated release and selects only the full-release filtered-store
aggregation implementation (DuckDB or direct lazy Polars). The date-window
metric always uses bound DuckDB SQL, and the separate full-release summary
always uses the Arrow stream. The store window is half-open and UTC-based;
the full-release aggregates are not scoped to the store or date interval.
Return detached Python records with Decimal money, never connection-bound
relations/readers. JSON serialization uses decimal strings (empty SUM remains
null) and ISO date strings; no arbitrary type fallback. The module is
read-only against the immutable release, no data publication or new DB.

The integrated tests validate fixed expected results for both engines and
8192/2048-row Arrow settings, null values, exact JSON monetary representation,
rejection of invalid interval/engine/batch size, decimal and timestamp schema
drift, reader and connection cleanup after injected failures, and failure
on an altered disposable release copy. Earlier Chapter 4 example and
Chapter 3 query checks remain applicable. Resource diagnostics query active
connection settings, DuckDB tracked memory tags and temporary files after
consuming the query result. These are point-in-time counters, not Python
process peak RSS; zero temporary files then does not prove no earlier spill.
The module uses the validated local release, not a new service or a production
authorization boundary. Full platform load, API and distributed tests remain
pending.


## Chapter 5.1–5.2: typed snapshot ingestion and paged watermarks

Run from repository root in the existing core environment (dlt 1.33.0,
DuckDB 2.0.1, PyArrow 25.0.1). The file workshop takes the generated immutable
retail_v1 snapshot, verifies its manifest and source rules, and emits bounded
Arrow batches. It is separate from the Chapter 1 database and the Chapter 3
published serving release.

```bash
python scripts/dlt_pipeline.py files --input data/raw --workdir data/ch05_file_lab
python scripts/check_ch05_ingestion.py --input data/raw --database data/ch05_file_lab/ingestion.duckdb
```

Use a new or empty workdir for each candidate. The loader uses dlt
replace disposition **only** for the isolated snapshot lab; never run this
against the approved analytical database. It loads all six named source
resources into the raw schema using Parquet load packages, preserving
business columns plus batch_id (source manifest SHA-256), source_id
(files:retail_v1), ingested_at (one timestamp per run). dlt schema hints
are not physical uniqueness or full source-contract constraints; key-hint
nullability differences may produce warnings. The acceptance test checks
types, both directions of EXCEPT ALL, keys, nulls, metadata and five KPI
totals for the fixed 100k fixture. Watermark pagination on raw.sales_lines
uses inclusive lower and exclusive upper event-update timestamps with a
strict composite continuation key (updated_at, order_id, line_number);
it demonstrates extraction only and never commits a checkpoint. Current
source directory and snapshots are assumed immutable during the run.

### Optional PostgreSQL 17.12 source lab (service validation pending)

A separate sales-only source database is required. Use an existing
authorized lab PostgreSQL 17.12 service or the optional Compose profile.
Docker, network service/authentication and image digest were not available
in the authoring environment. The core file lab needs neither service nor
additional driver. The PostgreSQL scanner extension was installed/loaded
for DuckDB 2.0.1; initialize once if needed:

```bash
python -c "import duckdb; duckdb.connect().execute('INSTALL postgres')"
# Set EDAP_POSTGRES_ADMIN_PASSWORD securely in your environment first.
docker compose -f infra/compose.postgres.yml up -d
```

The optional Compose init creates public.sales_lines and a NOLOGIN reader
group role in edap_source. For an existing empty lab database run
infra/postgres/init.sql as its admin. Connect as edap_admin using psql and
create a distinct login (one time) and grant the reader group; set its
password interactively with psql's password prompt, not in source code.
In psql connected to edap_source as admin, from the repository root:

```sql
CREATE ROLE edap_loader LOGIN;
GRANT edap_source_reader TO edap_loader;
\password edap_loader
\copy public.sales_lines FROM 'data/raw/sales_lines.csv' WITH (FORMAT csv, HEADER true, NULL '')
```

Run the copy only on an empty lab sales table, keep source static until
verification finishes. Configure libpq environment variables (PGHOST,
PGPORT, PGDATABASE, PGUSER and a securely managed PGPASSFILE or injected
credential). For the local profile PGHOST=127.0.0.1, PGPORT=5432,
PGDATABASE=edap_source, PGUSER=edap_loader. For remote access use an
authorized endpoint with certificate-verifying TLS and least privilege.
No admin credentials should be supplied to the loading process.

```bash
python scripts/dlt_pipeline.py postgres --batch-id pg-lab-001 --workdir data/ch05_postgres_lab
python scripts/check_ch05_postgres.py --database data/ch05_postgres_lab/ingestion.duckdb
```

This reads only public.sales_lines through DuckDB's READ_ONLY postgres
attachment, yielding typed Arrow tables to dlt; separate candidate
workdir and dlt state from the file load. batch_id is a caller-supplied
source snapshot label, not a proven replay identifier. The live verifier
requires an externally authorized, static nonempty service and compares
all business columns in both directions. Local projection/Arrow shape
passed with an in-memory source alias; no live PostgreSQL transfer, source
snapshot consistency under concurrent writes, privilege-denial test, or
watermark progress/recovery gate is established. These are initial snapshot
workshops, not merge, quarantine or atomic publication.


## Chapter 5.3–5.4: version-aware merge, quarantine and recovery

The sales-only incremental workshop uses a closed, validated Chapter 5.2
candidate with the fixed seed-42 100k data. It copies that database into a
new work directory and populates the existing staging contract without
changing the original candidate, foundation database, or published Chapter 3
release. Initial extraction fence is the known static fixture boundary
2026-01-25T00:00:00+00:00, not a live source watermark. The workshop changes
sales only; dimensions and independently sourced inventory remain unchanged.
It does not present a new all-domain approved analytical release.

dlt telemetry is disabled explicitly in the companion ingestion modules.
In the local test, Python socket connection/DNS attempts are rejected
and counted, and the resolved dlt telemetry configuration is checked.

```bash
export RUNTIME__DLTHUB_TELEMETRY=false
python scripts/incremental_sales.py init
python fixtures/ch05_deltas.py
python scripts/incremental_sales.py run --input data/ch05_deltas/sales_delta_01.csv --upper 2026-01-26T00:00:00+00:00
python scripts/incremental_sales.py run --input data/ch05_deltas/sales_delta_02.csv --upper 2026-01-27T00:00:00+00:00
python tests/test_replay.py
```

The first three commands require fresh work/output directories; the acceptance
test uses its own disposable directory. The delta loader captures input into
input_batches/<SHA-256>.csv, validates exact header, uses the explicit typed
reader and existing Arrow metadata, and appends dlt sales_delta resource to
raw.sales_delta through a separate edap_delta_ingestion pipeline/state.
Identical redelivery can add raw copies but does not alter business rows.
The fixture generator creates sales_delta_bad.csv for the isolated negative
tests, not for the successful run above.

SQL prepare_batch removes identical business payloads, checks all unique
rows for required values, sales rules, upper fence, dimensional references
and equal-version conflicts both within a batch and against staging.
Reject the entire batch if any unique payload fails; persist one quarantine
record per distinct payload/reason/batch separately, with JSON evidence and
timestamp. Do not commit progress for invalid data. Type/parse failures
are loader failures, not automatically converted into row-level semantic
quarantine. Corrected content has a new hash and is reprocessed as a new
batch. The capture/landing is trusted and single-writer; this is not a
general adversarial input sandbox.

On a clean batch, rank unique rows by source_version at the composite
business grain. MERGE applies strictly newer revisions or inserts unmatched
keys. Reconcile expected changes and net delta, then COMMIT staging,
applied_batches and ingestion_checkpoint in one DuckDB transaction. The
batch ledger binds each hash to its exclusive upper fence, counts and
published flag. Older replay of a published batch returns UNCHANGED without
moving the pointer. The committed ingestion fence and publication status
are distinct. No subsequent merge is permitted while publication is pending
(append-only landing can still occur).

The isolated sales_releases directory uses baseline and batch-<SHA> IDs.
A candidate contains sales_lines.parquet and manifest.json with schema,
row count, exact net sales, byte/hash and fence. Verify file integrity,
types and bidirectional EXCEPT ALL to current staging, rename candidate
in the same local filesystem, then os.replace a temporary CURRENT.json.
If a commit succeeded but publication was interrupted:

```bash
python scripts/incremental_sales.py resume
```

The resume command reads the pending ledger and verifies/reuses the committed
candidate, or rebuilds an absent one from staging without reloading the
source or remerging. If an unreferenced candidate is corrupt, fail closed;
inspect and isolate it before retrying. Never delete or replace active
release files. After pointer replacement, mark the ledger published.
This is logical recoverability with a single coordinated write owner,
not a cross-system transaction, distributed lease, or proof of power-loss
durability. Native database staging can be ahead of the current serving
pointer until recovery completes. No real PostgreSQL/remote object-store
validation, concurrent writer, or dlt load-package failure injection in
this checkpoint.

The test validates 10 raw deliveries from two copies of the first batch,
one insert, one update, exact 100001 staged lines / 36336399.55 net, seven
quarantined distinct bad payloads without duplicate quarantine on replay,
rollback before commit and recovery after commit, candidate rename and
pointer replacement. It corrupts only a disposable unreferenced candidate,
verifies rejection and isolates it before regeneration. Final state
100001 lines / 36336397.55 net equals independently constructed expected
business rows. Original Chapter 5.2 input database byte-identical. Further
multi-domain integrated pipeline/sharing/throughput tests remain pending.


## Chapter 5.5–5.6: automated multi-resource pipeline

The integrated runner is separate from the sales-only workshops and the
Chapter 1/3 original artifacts. It uses the fixed seed-42 100k retail fixture,
the same pinned Python/dlt/DuckDB/Arrow environment, and POSIX local filesystem
advisory locking. Run on Linux; other platforms need revalidation. From the
repository root, with the original generated data/raw available:

```bash
export RUNTIME__DLTHUB_TELEMETRY=false
python scripts/run_pipeline.py init
export BASELINE_MANIFEST_SHA256="$(python -c 'import json; print(json.load(open("data/ch05_pipeline/parquet_releases/CURRENT.json"))["manifest_sha256"])')"
python fixtures/ch05_integrated_batches.py
python scripts/run_pipeline.py run --input data/ch05_integrated_batches/batch_01
python scripts/run_pipeline.py run --input data/ch05_integrated_batches/batch_02
python scripts/query_parquet_release.py --output data/ch05_pipeline/parquet_releases
python scripts/run_pipeline.py status
python tests/test_integrated_pipeline.py
```

Initialize only in a fresh workdir; default data/ch05_pipeline. The initializer
loads and validates all six raw sources through dlt, derives constrained
staging and Chapter 2 models, checks all 15 fixed-fixture KPIs, eight integrity
checks and complete report parity, publishes the initial six-dataset Parquet
release. An interrupted initialization is not automatically resumed: retain
the incomplete candidate for inspection, initialize in a different clean
directory. Existing native database and Chapter 3 release are never modified.

Each delta directory contains delta_manifest.json (contract_version 1.0,
upper_exclusive UTC timestamp, tables mapping for one or more resources
with rows/bytes/sha256), exact named CSV files or inventory_movements.jsonl.
Captured bytes under workdir/batches/<manifest SHA>; new batch upper fence
strictly advances committed progress. Delivered late rows with older
updated_at may be processed; no source polling/extraction watermark is
automatically committed in this file-delivery profile. Preflight strict
headers/JSON field sets and full typed row scan; reject malformed source
contracts before creating dlt jobs. Append through edap_multi_delta pipeline
(state workdir/delta_state) into raw.delta_<resource>, with prior ingestion
metadata. Repeated landing may append duplicates; verify landed distinct
business payload set both ways and exact physical types against source,
then dedup before applying higher versions to existing staging.

Prepare all resources in dependency order, validate references against
existing and accepted parent candidates, quarantine semantic conflicts or
rule violations by batch/resource/reason/payload. Any reject blocks all
affected staging tables, checkpoint and publication. Valid corrections
require a new content hash. For DuckDB 2.0.1, product supplier reassignment
is deliberately fail-closed with PRODUCT_SUPPLIER_REASSIGNMENT_REQUIRES_REBUILD:
rewriting the indexed supplier FK on a fact-referenced product may raise
a constraint exception. Existing product updates exclude unchanged
supplier_id from SET; new products referencing valid suppliers are supported.
A controlled rebuild for supplier reassignment is not implemented in this
incremental path. Never remove constraints to force the change.

Merge all accepted resources in one transaction; check row-count changes,
affected records, all reconciliation queries and independent stage/analytics
metrics. The singleton pipeline_checkpoint and pipeline_batches persist
batch identity, status, counts and metrics. Rebuild all six analytical
Parquet datasets with existing Chapter 3 layout and schema, including
Hive store partitions. Versioned releases data/ch05_pipeline/parquet_releases
are compatible with the original query_parquet_release.py and Chapter 4
open_release/build_report readers. Manifest adds pipeline_kind,
base_manifest_sha256, commit_batch_id and watermark; source_manifest_sha256
identifies the current input manifest (base or delta), not a concatenated
history hash. Publication verifies all schema/row/metric/file hashes and
both-direction source-to-release record parity, then atomically replaces
CURRENT.json under the local single cooperative writer. Commit and serving
pointer are separate durability domains.

Troubleshoot from the batch ledger, pipeline_events (phase and exception
class), pipeline_quarantine and dlt's package details. Keep original captured
bytes and dlt state. For an interrupted accepted batch, resume rather than
resetting state or applying a new batch:

```bash
python scripts/run_pipeline.py status
dlt pipeline --pipelines-dir data/ch05_pipeline/delta_state edap_multi_delta info
dlt pipeline --pipelines-dir data/ch05_pipeline/delta_state edap_multi_delta failed-jobs
python scripts/run_pipeline.py resume
```

The pending package branch calls dlt.run() without new data and checks
completed jobs and full landed payload parity. Interrupted loading before
ledger publication may redeliver rows, which remain append-only and dedup
before merge. A committed batch resumes publication without reapplying the
merge. Rejected schema or business input must be corrected with a new
manifest and content; do not manually advance fences, drop pending packages,
delete lock files or silently coerce invalid types. Inspect detailed error
messages from the failed command and protect quarantine data from unauthorized
access. A local advisory flock blocks a second cooperating CLI writer;
uncoordinated writers and distributed services are not covered.

Acceptance suite exercises actual persisted dlt extraction package
interruption and drain; interruption after landing, precommit rollback,
postcommit/rename/pointer recovery, stale replay, cross-resource quarantine,
typed/header preflight failure, cooperative second-writer refusal, and
independent six-resource row parity. Final local release: 100001 sales lines,
100323 inventory movements, net sales 36336397.55, inventory on hand 21713,
4 inserts and 6 updates in first clean batch, 2 updates in second clean
batch, no extra business changes on replay. Chapter 4 DuckDB and Polars
reports agree. Tests disable telemetry and reject Python socket/DNS attempts.
No live PostgreSQL service, real destination terminal load-job failure,
distributed writer lease, OS crash/power-loss recovery, multi-platform lock,
or throughput claim. Full rebuild exports are not incremental file writes.

## Chapter 6.1–6.2: isolated dbt analytics candidate

Use the locked Python 3.12 / DuckDB 2.0.1 / dbt-core 1.12.8 /
dbt-duckdb 1.12.0 environment. Complete the local integrated Chapter 5
pipeline first, with no pending batch. Create a **new** candidate directory
outside the ingestion workdir; the script refuses a preexisting one.
No Airflow service, cloud account, dbt packages, or remote extensions are
needed for this lab.

```bash
export RUNTIME__DLTHUB_TELEMETRY=false
export DBT_SEND_ANONYMOUS_USAGE_STATS=false
export DBT_VERSION_CHECK=false
python scripts/prepare_dbt.py \
  --workdir data/ch05_pipeline --candidate data/ch06_dbt
export EDAP_DBT_DATABASE="$PWD/data/ch06_dbt/edap.duckdb"
dbt build --project-dir analytics --profiles-dir analytics
```

The preparation script checks the published release against the committed
checkpoint, hashes and full six-dataset multiset parity; copies the closed
file under the same cooperative POSIX writer lock; and writes
`input_release.json`. Never point dbt at the ingestion or serving file.
Source schema `staging` and the earlier `analytics` views remain unchanged.
dbt's 19 models (8 views, 11 tables) are in `dbt_analytics`; 29 data tests
check keys, required values, relationships, amounts and reconciliation.
A local build is not an atomic multi-model release. Keep candidate private.
A failed build must not be published. Build, test, and any subsequent
publication steps must have exclusive candidate ownership.

The repeatable acceptance command uses a separate candidate and project
directory, with network-disabled fresh dbt subprocesses; do not reuse an
existing output directory:

```bash
python tests/test_ch06_dbt.py \
  --workdir data/ch05_pipeline --output data/ch06_acceptance
```

It checks both builds' dbt results, manifest lineage, exact two-way
multiset and name/type parity for all 11 marts, KPI parity to the pinned
release, a duplicate-grain failure in a separate disposable copy, and no
change to the source database or CURRENT pointer. The candidate's
`input_release.json`, dbt `target/manifest.json` and positive/negative
run-results JSON are local evidence; target/logs and databases are not
shipped. Airflow and incremental dbt acceptance remain separate gates.

## Chapter 6.3: incremental facts, model contracts and full reconciliation

Supersedes the original Chapter 6.2 table materializations for the two fact
models: both now use incremental MERGE with fail-on-schema-change and complete
enforced model contracts. 8 views, 9 ordinary tables and 2 incremental models;
31 tests (29 original, 2 new bidirectional fact tests; KPI test expanded).
Rebuild every dimension and aggregate from the current validated input. The
first build on an unseeded candidate is a full materialization; later builds
use non-null business keys and per-record source_version. Source deletions,
regressed versions and same-version changed payloads are not silently handled;
the exact fact reconciliation detects differences. A deliberate full rebuild
with versioned model logic is required for those cases.

For historical-seed practice, create a **new, unbuilt** candidate from the
current committed Chapter 5 release, and supply the **trusted hash previously
recorded for** its immutable baseline manifest (do not treat a newly computed
hash of untrusted content as authentication):

```bash
python scripts/prepare_dbt.py \
    --workdir data/ch05_pipeline --candidate data/ch06_incremental
export EDAP_DBT_DATABASE="$PWD/data/ch06_incremental/edap.duckdb"
python scripts/seed_dbt_facts.py --database "$EDAP_DBT_DATABASE" \
    --release data/ch05_pipeline/parquet_releases/baseline \
    --manifest-sha256 "$BASELINE_MANIFEST_SHA256"
dbt build --project-dir analytics --profiles-dir analytics
python scripts/validate_dbt.py --database "$EDAP_DBT_DATABASE"
```

This seed is a compatible predecessor from Chapter 5's already validated
immutable fact files, not an arbitrary previous target. The script checks all
files, same source baseline, earlier published lineage, schema, grain, and
monotonic version consistency within one candidate transaction. Use only when
the fact definitions/contract have not changed. Subsequent builds converge to
the full current staging snapshot. For production deployment use a trustworthy
prior approved version and explicit provenance; do not restore stale facts
after a breaking transformation change. The local workflow below starts from
a fresh candidate each distinct run; it does not yet reuse a previously
published dbt target across runs. Same-candidate retries are incremental.

Acceptance on the exact Chapter 5 two-batch fixture:

```bash
python tests/test_ch06_incremental.py \
    --workdir data/ch05_pipeline --output data/ch06_incremental_acceptance
```

## Chapter 6.4: Airflow task isolation and quality gates

Airflow 3.4.1 service profile requires a Linux single-host worker with shared
local POSIX paths, separate PostgreSQL metadata database and distinct Python
3.12 environments for Airflow and EDAP. Use the official release constraints,
and keep the resulting resolution separate from core requirements.lock.
The first-edition candidate includes a freeze resolved with the official constraints. Verify the installed DAG graph; PostgreSQL-backed scheduler execution remains separately gated.

```bash
python3.12 -m venv .venv-airflow
. .venv-airflow/bin/activate
python -m pip install -r requirements-airflow.lock
python -m pip check
python tests/test_airflow_graph.py
```

Provision PostgreSQL and a role/schema dedicated to Airflow. Supply its
SQLAlchemy DSN via secret configuration; do not commit a password. Configure
Airflow metadata DB, API, scheduler, DAG processor and LocalExecutor as
documented for the installed release. Assign the following trusted variables
to the Airflow worker service (not user-supplied DAG configuration):

```bash
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/orchestration/dags"
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export EDAP_ROOT="$PWD"
export EDAP_PYTHON="$PWD/.venv/bin/python"
export EDAP_INGESTION_WORKDIR="$PWD/data/ch05_pipeline"
export EDAP_BATCH_DIR="$PWD/data/ch05_integrated_batches/batch_02"
export EDAP_RUN_ROOT="$PWD/data/ch06_runs"
export EDAP_GOVERNED_RELEASE_ROOT="$PWD/data/ch06_governed_releases"
airflow db migrate
airflow pools set edap_duckdb_writer 1 "EDAP native file ownership"
airflow dags list-import-errors
```

The local DAG is manually triggered after the verified batch arrives (it is not
a recurring schedule with implicit time-based input selection). Start the
configured Airflow services and unpause/trigger the DAG only after the
metadata DB and pool exist. Retain the immutable input directory throughout the
run and retries. For another batch, complete the previous run before changing
the trusted worker configuration. Run ID is SHA-256 mapped to its private
directory; every task checks request identity, and no task transports live
DuckDB connections through XCom. Ingestion retains its cooperative writer lock,
and a second POSIX lock serializes tasks within one candidate. A successful dbt
build stores hashed artifacts, and the independent validator writes ready.json
only after matching 19 model/31 test results, unchanged hashes, and exact 11
mart and 15 metric reconciliation. ready.json is **not** a publication pointer.

The following directly executes the same four child-process commands using the
core virtual environment, with no Airflow installation. It requires the exact
Chapter 5 final release from batch_02 and a new output directory.

```bash
.venv/bin/python tests/test_ch06_workflow.py --workdir data/ch05_pipeline \
  --batch data/ch05_integrated_batches/batch_02 \
  --output data/ch06_workflow_acceptance
```

Local subprocess test validates retry, ordering, concurrency/identity rejection,
tampered candidate rejection and rebuild. It does not validate Airflow
scheduler, executor, provider, metadata DB, or DAG-run retry behavior; these
remain separately gated in the evidence register.

## Chapter 6.5–6.6: governed publication and troubleshooting

The shipped DAG is the five-stage final definition; Chapter 6.4 explains its first four stages and Chapter 6.5 explains the publish task after
successful validation. In addition to the previous candidate/input/result/
manifest hashes, build and ready receipts now include the versioned dbt project
hash (actual model/config/test files, installed dbt core, adapter and DuckDB
versions). Earlier 6.4 receipts without this field need a new transform and
validate before publication. A new run creates a new private candidate, while
same-run retries reuse the candidate; source batch + actual dbt project identity
determines the logical immutable governed release ID.

The governed output is separate from Chapter 5 ingestion Parquet publication.
Use a dedicated root per trusted ingestion lineage, on local POSIX storage.
No raw, staging, or pipeline metadata tables are included in governed.duckdb:
only the 11 approved relations in schema analytics. Original dbt manifest,
run_results.json and input_release.json accompany it under trusted operator
access (not a public download endpoint); the release manifest binds input and
project identity, recorded source fence, run ID, verified metrics, dataset
schema/count and all file sizes/hashes. Integrity hashes are not signatures or
access control; deploy filesystem ownership/ACLs and deny serving users write
access. No automatic breaking-model version supersession at the same fence.
A different project identity for that fence is rejected, requiring a separately
approved release policy.

With the core environment active, set the variables below even if you skipped the optional Airflow service. Use the same trusted paths for Airflow and the manual alternative.

```bash
source .venv/bin/activate
export EDAP_INGESTION_WORKDIR="$PWD/data/ch05_pipeline"
export EDAP_BATCH_DIR="$PWD/data/ch05_integrated_batches/batch_02"
export EDAP_RUN_ROOT="$PWD/data/ch06_runs"
export EDAP_RUN_ID="manual__governed_analytics"
export EDAP_GOVERNED_RELEASE_ROOT="$PWD/data/ch06_governed_releases"

for stage in ingest prepare transform validate publish; do
    python scripts/workflow_step.py "$stage" || exit 1
done

python scripts/governed_release.py --root "$EDAP_GOVERNED_RELEASE_ROOT"
```

For configured Airflow workers, add EDAP_GOVERNED_RELEASE_ROOT to trusted worker
environment and use the updated five-task DAG. Scheduler and PostgreSQL
metadata execution remain pending; install from the pinned Airflow 3.4.1
constraints on a compatible host before using the documented commands.

Publication rechecks exact dbt invocation/node outcomes, all 11 marts and 15
metrics, source checkpoint/pointer/6-dataset row parity, while holding the run,
ingestion and governed writer locks (in that order). It creates a new local
directory, attaches the candidate read-only, copies only approved marts, checks
full bilateral row parity and all schemas/counts, closes/checksums files, fsyncs
files and directory, renames the directory, then atomically replaces the
governed CURRENT.json and fsyncs the parent directory. An interrupted publish
after rename retains the old pointer and a retry reuses that exact verified
directory; after pointer replacement before published.json, retry reconstructs
the receipt without duplicating the release. Prior files are retained for
readers; do not delete live releases or lock/WAL files. Single-host filesystem
process-failure lab, not disk/power-loss fault-injection or distributed storage.

Acceptance creates a fresh Chapter 5 ingestion from the fixed fixture,
processes batch_01 and batch_02 with real dlt, dbt and publication commands,
replays from unchanged inputs, verifies old and new readers and rejects
tampering/concurrent publication/stale input:

```bash
python tests/test_ch06_governed.py --input data/raw \
    --output data/ch06_governed_acceptance
```

Diagnostics (all dbt commands must target a **disposable, isolated copy** of
the run candidate AND its project directory, not authoritative input or a
published file; stop all writers before copying a server-owned candidate):

```bash
dbt debug --project-dir "$DIAGNOSTIC_PROJECT" --profiles-dir "$DIAGNOSTIC_PROJECT"
dbt ls --select +fact_sales --resource-type model \
    --project-dir "$DIAGNOSTIC_PROJECT" --profiles-dir "$DIAGNOSTIC_PROJECT"
dbt test --select sales_line_grain \
    --project-dir "$DIAGNOSTIC_PROJECT" --profiles-dir "$DIAGNOSTIC_PROJECT"
```

Set EDAP_DBT_DATABASE to the diagnostic database before running these. A
selective test/compile can overwrite run_results.json or manifest.json, so
never diagnose inside approved build evidence. The version predicate in the
incremental fact models does not remove target duplicates or same-version
corruption. Correct the root cause and use a private `dbt build --full-refresh`,
followed by all model tests and validate_dbt.py before publication. A failed
publish with intact candidate needs only publication retry if its source is
still current. If source advanced, start a new run. The optional Linux tools
lsof/fuser help identify actual file owners; deleting lockfiles or WALs is not
a safe remedy.

Airflow diagnostic commands for an installed/configured Airflow 3.4.1:
`airflow dags list-import-errors --local`, `airflow tasks list edap_daily`,
`airflow pools list`, and
`airflow tasks states-for-dag-run edap_daily "$AIRFLOW_RUN_ID"`.
Check task logs, worker environment, scheduler health, pool capacity and
metadata configuration before clearing a failed task. Do not manually mark
validation or publication successful.

### Chapter 7.2: Local DuckLake snapshots and additive schema evolution

Use the pinned core environment (DuckDB 2.0.1 plus the compatible official
DuckLake 1.1 extension). On a connected environment, install once with
`INSTALL ducklake; LOAD ducklake;`. Work from the repository root. The
Chapter 6 acceptance above produces two immutable releases; retain the first
successful run's published.json receipt (release_id and manifest_sha256).
Use that earlier trusted receipt and the final governed CURRENT.json.

```bash
export EDAP_GOVERNED_RELEASE_ROOT="$PWD/data/ch06_governed_acceptance/governed"
# Set these two variables to the earlier published.json receipt values.
# PREVIOUS_RELEASE=...
# PREVIOUS_MANIFEST_SHA256=...
python scripts/ducklake_lab.py \
    --governed-root "$EDAP_GOVERNED_RELEASE_ROOT" \
    --previous-release "$PREVIOUS_RELEASE" \
    --previous-manifest-sha256 "$PREVIOUS_MANIFEST_SHA256" \
    --output data/ch07_ducklake_lab
```

The earlier run is manual__first in tests/test_ch06_governed.py; use its
published.json (not a freshly calculated hash of untrusted input).
The output directory must be new and separate from the governed release
root. Use the same command with tests/test_ducklake.py in place of
scripts/ducklake_lab.py and another fresh output directory for the exact
100k fixture acceptance. The companion attaches both governed inputs
read-only as release_a/release_b, validates version/key semantics, and
executes each marked phase of sql/07_ducklake.sql transactionally. Explicit
DuckLake 1.1 format and data inlining disabled to observe Parquet/delete
files. The example supports inserts and newer-version corrections; rejects
missing source keys, version regression and equal-version discrepancies.
It does not propagate source hard deletes. The additive quality_status
column is an isolated tutorial schema change, not a change to the governed
dbt contract. Both facts reconcile bidirectionally, historical queries by
version and timestamp agree, uncommitted modifications roll back without
a snapshot, and the metadata-only addition preserves referenced file
hashes. Evidence: docs/evidence/ch07_01_02.json. Do not inspect table
state by globbing physical Parquet files; deleted row versions can remain.
This is an embedded local catalog/single-owner lab, not the shared
PostgreSQL/object-storage profile or the integrated Iceberg release.

### Chapter 7.3: shared DuckLake catalog and concurrent transactions

Reproduce the independent local catalog concurrency lab without external
services:

```bash
python scripts/ducklake_concurrency.py --output data/ch07_concurrency
```

It runs two sessions in one process, interleaves two distinct-key appends,
checks snapshot isolation, rejects an overlapping update, then reapplies
the newer source version from a fresh transaction. This does not establish
multi-host concurrency. Concurrent updates are not guaranteed to succeed
even on different rows of the same table.

Optional loopback service profile (Docker/Compose, pinned image tags
must resolve; capture actual image digests; live runtime pending):
`docker compose -f infra/compose.lakehouse.yml up -d` and
`docker compose -f infra/compose.storage.yml up -d`. Set disposable
EDAP_LAKE_ADMIN_PASSWORD, EDAP_S3_ACCESS_KEY and EDAP_S3_SECRET_KEY before
startup. The database edap_lake is separate from edap_source. As the
initial PostgreSQL admin, connect to edap_lake with psql and provision:

```sql
CREATE ROLE edap_lake_writer LOGIN;
GRANT CONNECT ON DATABASE edap_lake TO edap_lake_writer;
CREATE SCHEMA ducklake AUTHORIZATION edap_lake_writer;
```

Use psql's interactive `\password edap_lake_writer` and a protected
libpq passfile (PGPASSFILE, mode 0600 on POSIX). Do not use the initial
superuser as an EDAP client. Confirm the ordinary edap-lab S3 bucket exists
and its credentials authorize the ducklake/ prefix. Install the matching
DuckDB extensions once: INSTALL ducklake; INSTALL postgres; INSTALL httpfs.
Run `python scripts/ducklake_concurrency.py --shared --output data/ch07_shared_concurrency`.
The shared profile uses separate DuckDB connections, the same PostgreSQL
metadata schema and object prefix, and creates a fresh dedicated lab
namespace. It deliberately leaves that namespace for inspection. Run only
on disposable authorized infrastructure. The configuration uses parameter
binding for temporary S3 credentials, and loopback HTTP for the lab only;
production requires TLS, dedicated permissions and independent access tests.
No public endpoint or persistent client secret is needed.

### Chapter 7.4: separate Iceberg derivative and REST catalog writes

Install the matching `iceberg` extension. Use the 7.2 lab with two committed
source snapshots, not the post-evolution schema snapshot. The local
SQLite-backed Iceberg v2 catalog and warehouse are independent of DuckLake:

```bash
python tests/test_iceberg.py --lake-dir data/ch07_ducklake_lab \
    --output data/ch07_iceberg
```

The local script exports all 15 sales fact fields from snapshot 1 with
DuckDB Arrow, creates a v2 table with PyIceberg, appends the earlier snapshot
once, and commits a full replacement from snapshot 2 (not a second append).
It compares all columns and both EXCEPT ALL directions, checks grain and
monetary parity, reads both explicit metadata paths using iceberg_scan,
and verifies the current PyIceberg Arrow read. The bounded replacement is
a workshop, not an incremental strategy for arbitrarily large tables.
The intermediate DELETE and APPEND snapshots during overwrite were actually
observed; do not equate one operation or metadata commit to one snapshot.
The source catalog hash is unchanged. The explicit metadata URIs in
iceberg_evidence.json identify the run's committed table states; do not
guess filenames or glob Parquet. All data are synthetic.

The optional REST profile is separate: start the same SeaweedFS storage
service with the overlay `docker compose -f infra/compose.storage.yml -f infra/compose.iceberg.yml up -d`.
Verify the 4.59 image supports S3_TABLE_BUCKET and the embedded REST port
8181. Provision a separate table bucket edap-iceberg if not already created
using the service's administrative shell (documented s3tables.bucket
-create -name edap-iceberg); this is not the ordinary edap-lab bucket.
Use the loopback auth credentials, matching httpfs and iceberg extensions,
and confirm both endpoints are reachable. Execute explicitly:

```bash
python scripts/iceberg_rest_lab.py --lake-dir data/ch07_ducklake_lab \
    --snapshot 2 --output data/ch07_rest_lab
```

This creates a unique disposable namespace and sample table, commits two
distinct sales records in separate appends, verifies growing snapshot
history and reconnects to compare the projected rows. It never appends
to the local Iceberg derivative or authoritative DuckLake files. The
probe is planned, not passed: no SeaweedFS server/auth or live REST
commit was available in the author environment. A connection error is
not evidence of valid credentials or successful commits. Validate 4.59
startup flags, table bucket, credentials and required capability with
the actual image before enabling advanced profile.

### Chapter 7.5: integrated local lakehouse publication

Install the pinned ducklake/iceberg extensions, then publish the verified
Chapter 6 governed CURRENT release. Use an independent POSIX filesystem
root, not the earlier tutorial warehouse:

```bash
python scripts/lakehouse_release.py \
    --governed-root data/ch06_governed_releases \
    --root data/ch07_lakehouse
python scripts/lakehouse_release.py --root data/ch07_lakehouse --verify
```

The cooperative lock order is governed input writer -> lakehouse writer.
Releases are created directly at immutable, unique absolute locations
(lake-<uuid>); both formats can persist storage paths. Do not rename the
candidate or warehouse after writing. All 11 DuckLake marts are copied in
one transaction, snapshot ID recorded, and all 15 KPIs reconciled against
the source. PyIceberg SQLite catalog creates independent Iceberg v2
fact_sales (15 fields), fact_inventory_movements (9 fields), and
daily_store_sales (units_sold mapped from HUGEINT to BIGINT only after
range validation; 6 fields). Each fresh table has its own committed
snapshot and explicit metadata JSON; exact schema, full bilateral row
parity, business-key grain and independent PyIceberg Arrow scans are
validated. The manifest pins source provenance, snapshot IDs, types,
counts, exact metrics, and hashes/lengths of every catalog and storage
file. The trusted pointer binds the manifest digest; this is integrity
within the controlled local writer/reader boundary, not cryptographic
authentication of a maliciously altered pointer.

After verification and fsync of data/metadata, directories, and manifest,
atomically replace CURRENT.json and fsync the parent. This is single-host
POSIX publication, not an atomic transaction across catalogs, and not an
object-store rename protocol. On failure before CURRENT replacement,
the previous publication remains valid. Unreferenced attempts are
retained for authorized inspection (no automatic deletion). Retry
creates a fresh candidate; re-executing the current identical source
verifies and returns the existing pointer. Stale source fences fail.
Past published directories must remain at their original absolute paths
and available to readers. This bounded local profile rebuilds the full
release; it is not a fine-grained incremental/maintenance design or a
portable backup. No shared PostgreSQL/S3 or REST write acceptance claimed.

### Chapter 7.6: verification and safe lakehouse diagnostics

```bash
python scripts/diagnose_lakehouse.py --root data/ch07_lakehouse
```

Read-only verification checks the trusted pointer, file inventory,
catalog state, exact metrics and Iceberg metadata snapshots. The
diagnostics report snapshot history and referenced data/delete files,
then Iceberg snapshot IDs and counts. Restore missing files from a
verified backup at the correct original location; never point the
published metadata to guessed newer Parquet files or use destructive
snapshot-expiration operations on immutable release directories.

Run the two-release acceptance on the Chapter 6 synthetic acceptance
root (exactly two verified releases), and safe negative controls on the
resulting lakehouse in a separate fresh directory:

```bash
python tests/test_lakehouse_release.py \
    --governed-root data/ch06_governed_acceptance/governed \
    --output data/ch07_integrated_acceptance
python tests/test_lakehouse_diagnostics.py \
    --root data/ch07_integrated_acceptance/lakehouse \
    --output data/ch07_diagnostics
```

The tests copy the governed input for old->new sequencing, inject Python
exceptions after the first product, before pointer replacement, and after
pointer replacement; tamper with and restore bytes only on the disposable
test publication, simulate a missing data file, reject writer contention
and a stale source, verify old reader and source integrity. They are
process-level failure simulations, not power-loss/distributed durability.
Diagnostics verify missing snapshot/metadata rejection, range overflow,
and preview snapshot expiration on a newly created writable disposable
catalog (dry_run=>true, no deletion). Do not run cleanup against any
published directory. Actual retention and garbage collection require
an authorized plan accounting for old pointers, long-lived readers,
backups and all downstream references. Shared service configuration,
auth and write troubleshooting is pending live infrastructure.

### Chapter 8.1–8.2: execution plans and versioned query profiles

Use the fixed corrected Chapter 6 governed release and its matching
Chapter 7 lakehouse publication. Do not profile a live mutable writer
file. The exact January 15–22 (exclusive) Electronics regional query is
in sql/08_profiles.sql, and the corresponding local lab is:

```bash
python scripts/query_profiles.py \
    --governed-root data/ch06_governed_releases \
    --lakehouse-root data/ch07_lakehouse \
    --output data/ch08_profiles
```

The runner verifies governed/ lakehouse lineage and manifest checks,
uses Python/DuckDB 2.0.1, two threads and a 512MB memory budget, and
requires a separate fresh output directory. It records logical,
optimized logical, and physical EXPLAIN stages; EXPLAIN (FORMAT JSON);
EXPLAIN ANALYZE text; and one JSON profile per actual SELECT. Profile
using CALL enable_profiling(format := 'json', save_location := ?)
with a bound .json destination and CALL disable_profiling() immediately
after consuming results. The 2.0 schema uses query.total_time,
system.peak_buffer_memory, system.total_bytes_spilled, operator arrays,
and nested children with extra_info['Estimated Cardinality'],
intermediate_rows and scan rows_scanned. No 1.x legacy keys or
profiling_mode dependency. Each profile file is query-specific; another
profiled query can overwrite it. Do not profile statements containing
secrets. The reference captures are from the stated local synthetic
fixture, not guaranteed plans across engines or versions.

A separate controlled experiment disables join_order and
build_side_probe_side, then restores both settings; exact 4-region
results reconcile. The optimizer selected product join before store;
the forced order reversed this. Both returned 9137 lines, net sales
3352213.12. A DuckLake query on the pinned snapshot uses subqueries
to alias time-travel table references, preserves source parity, and
records its own profile. ANALYZE runs on a disposable native copy of
the three tables, never on published releases. The runner checks the
expected plan shape in this pinned fixture and version; on a different
data distribution or optimizer version, investigate any plan change
instead of blindly expecting identical order. All three profiles are
one diagnostic sample after plan/analyze inspection, not comparative
benchmarks; no p95, speedup or cold-cache assertion. Raw plan/profiles
are in benchmarks/reference/ch08_profiles and summarized with observed
values/checksums in docs/evidence/ch08_01_02.json.

### Chapter 8.3–8.4: query rewrites, ART indexes, and controlled spilling

Run against the same verified Chapter 6 governed publication used in
8.1–8.2. Use fresh scratch output directories (never the published file):

```bash
python scripts/query_optimization.py \
    --governed-root data/ch06_governed_releases \
    --output data/ch08_optimization --repeats 20
python benchmarks/ch08_spill.py \
    --governed-root data/ch06_governed_releases \
    --output data/ch08_spill --repeats 20
```

The first runner constructs a private native copy of the three sales
tables, validates unique dimension keys, creates the daily store/product
materialization (1,920 rows in the reference fixture), and compares
three typed equivalent regional queries with two warmups and 20
interleaved timings per case. The separate ART point-lookup experiment
toggles both index scan thresholds to zero for the scan-only control,
then resets them. Profile scan Type, not operator name alone, identifies
the index path. Both index configurations return the same three rows.
The 8.3 reference scratch filesystem was tmpfs; warm latency excludes
DDL/setup and does not measure cold physical disk I/O.

The Linux 8.4 lab requires a writable disk-backed scratch directory with
at least 2 GiB free. Avoid tmpfs for the spill experiment. It generates
ten replicas of the governed fact, including a replica identifier, and
groups by the full replica/order/line key to retain one million groups.
A separate process per setting runs two warmups, 20 timed executions and
one separately profiled sample. Both thread settings and memory budgets
use the same private native database opened read-only. The 64MB budget
is a buffer-management budget, not a hard process RSS limit. Reference
cases at 64MB spilled while 512MB cases did not; hardware/version
differences may change spill observations. All cases return 1,000,010
groups and lines and exact decimal net 363363975.50. The compressed
database was only about 5 MB: the experiment exceeds the configured
buffer budget, not the physical RAM of the host. Never mistake the
cumulative bytes spilled for peak temporary-directory occupancy.
The reference recorded Linux peak process RSS from getrusage (KiB),
peak buffer and temp-directory size plus spill bytes from the separate
query profile, median and nearest-rank p95 from unprofiled query+fetch
timings. No cache reset/cold-cache claim. Source release pointer and
database checksums remain unchanged. Raw profiles and reproducibility
metadata are in benchmarks/reference/ch08_optimization,
benchmarks/reference/ch08_spill, and docs/evidence/ch08_03_04.json.
Full Chapter 8 integration and regression budgets remain pending.

### Chapter 8.5–8.6: repeatable performance regression and controlled recovery

Run on Linux with the same pinned environment and verified matching
governed/lakehouse publications. Use independent fresh directory
destinations on writable disk-backed storage (at least 2 GiB free).
Do not run Python with assertions disabled.

```bash
python scripts/performance_gate.py \
    --governed-root data/ch06_governed_releases \
    --lakehouse-root data/ch07_lakehouse \
    --output data/ch08_reference

python scripts/performance_gate.py \
    --governed-root data/ch06_governed_releases \
    --lakehouse-root data/ch07_lakehouse \
    --output data/ch08_candidate \
    --reference data/ch08_reference/performance_report.json

python tests/test_ch08_performance.py \
    --baseline data/ch08_reference --candidate data/ch08_candidate
```

The first invocation produces a passing baseline candidate, not an
automatically approved SLA. Review and retain the reference report
before comparing a new candidate. The second invocation requires
identical source releases, environment fingerprint, policy hash, and
workload hashes; a changed query, runner, software version or dataset
requires review and a new baseline. CPU affinity, model, host RAM,
platform and filesystem are recorded; unavailable cgroup limits are
null, not evidence of no limit. The fingerprint is a comparability
guard, not proof of identical machine load. The gate revalidates the
governed/lakehouse manifests, 11 analytical marts, 15 metrics and three
Iceberg products through existing release verifiers, plus the native,
forced-order and pinned DuckLake query, three aggregate strategies,
two index-access conditions, four spilling conditions, and source
immutability. Each of the nine timed configurations uses two warmups
and 20 measurements, with separate profiling. The policy thresholds
in benchmarks/ch08_policy.json are illustrative local targets:
aggregate P95 <= 50ms; point lookup <= 15ms; 512MB/64MB cases <= 750ms
and 1200ms respectively; each spill worker <= 512MiB lifetime peak
RSS and <= 64MiB peak temporary-directory usage. High-buffer cases
must show no spill and restricted-buffer cases must show spill for
this pinned synthetic fixture. This is not a universal spill rule.
Reference comparison uses 1.5 times reference P95 plus 5ms slack,
and a same-run materialized-vs-baseline check. The runner exits nonzero
and records a failed report if a measured budget or check fails;
do not promote a failure to reference status. Test script uses
simulated negative controls to exercise rejection, not fake timings
in the retained measurements. Retain the reports and raw profiles
from approved runs. No automatic baseline replacement.

Use the private candidate spill database to reproduce a spill-limit
failure and verify recovery:

```bash
python scripts/diagnose_performance.py \
    --database data/ch08_candidate/spill/scale.duckdb \
    --output data/ch08_resource_diagnostics
```

The diagnostic opens the lab file read-only, sets one thread and 64MB
buffer budget with max_temp_directory_size=0B, confirms the expected
OutOfMemoryException names the temp cap, records current DuckDB
memory/temp-file state, restores the 1GB lab cap after checking disk
space, and verifies exact result and observed spill from a new JSON
profile. It does not intentionally exhaust physical host memory or
modify production settings. Current duckdb_memory() and
duckdb_temporary_files() counters are point-in-time; peak buffer,
peak temp, total spill and worker RSS measure distinct quantities.
The example also validates preserve_insertion_order=false and resets
it; it is useful for appropriate unordered I/O, not a universal fix.
The stored reference reports and original profile evidence are in
benchmarks/reference/ch08_gate and docs/evidence/ch08_05_06.json.
The earlier published data was not modified. Full platform
end-to-end deployment, cold-cache and machine-RAM-exceeding workload
tests remain separate acceptance work.

### Chapter 9.1–9.2: trusted SQL, authorization, and restricted connections

Use the verified Chapter 6 native governed release and the pinned core
environment. Run the local security and secret controls without any
real cloud account or production credentials:

```bash
python tests/test_ch09_security.py \
    --governed-root data/ch06_governed_releases \
    --output data/ch09_security_checks

python scripts/secret_policy_lab.py \
    --output data/ch09_secret_checks
```

scripts/secure_analytics.py defines the serving contract: SecureSession,
SalesResult(sales_lines: int, net_sales: Decimal), load_policy(),
authorize_store(subject, store_id, policy), and
store_sales(session, subject, store_id, start, end, policy). The
subject must already be independently authenticated; the local
workshop passes synthetic known subjects to exercise authorization,
not authentication. config/policy.json is administrator-managed,
denies unknown subjects and stores, and bounds half-open date
intervals to 31 days. A query with no matching rows returns count
zero and exact decimal 0.00. No arbitrary SQL endpoint. The manager
has all four known stores and analyst-north only S01; an authorized
S01 request Jan 15 inclusive to Jan 22 exclusive returns 7461 lines,
2749671.69. All 12 negative controls passed on the pinned fixture.
Bound injection-shaped input returns no matching rows, even when
deliberately tested below the application authorization layer.

open_restricted_release(governed_root, scratch) verifies the trusted
release during startup, opens the published governed.duckdb read-only,
uses a private temporary directory and isolated empty secret directory,
sets two threads, 512MB managed memory, 256MB temporary budget,
disables automatic/community/unsigned extension behavior, forbids
custom repositories, disables persistent/unredacted secrets and
external access, then locks configuration. The settings can be
database-instance-wide; do not assume one independent security policy
per cursor on a shared engine. No request may control a path, extension,
setting, query template, or connection. Use one owning thread at a
time, external process isolation and trusted application code.
DuckDB implicitly allows internal database/metadata and configured
temporary paths even when external access is disabled. Read-only mode
protects persistent database data; neither it nor SQL configuration
constitutes OS-level authorization or isolation. Apply read-only
release mounts, private bounded scratch, low-privilege account,
CPU/memory/process limits, denied network egress and managed
credentials at deployment. Do not start an untrusted SQL service.

The separate local secret lab explicitly LOADs the preinstalled vetted
httpfs extension, version f71cfdb4bf in the tested environment; it does
not install anything at query time. If httpfs is missing, an administrator
must provision the matching signed extension for the pinned engine
before running the workshop. An ephemeral connection-scoped S3
CONFIG-provider secret is created with bound synthetic values (including
session token), prefix s3://edap-raw/orders/, and no external request.
Other connection and unrelated prefix returned no match; persistent
creation rejected; redaction checked without logging secret_string;
DROP SECRET edap_ingest worked and the private directory remained empty.
The scope selects credentials; storage IAM policies determine actual
authorization. Production credentials must be obtained by the trusted
ingestion worker from a managed credential provider or securely injected
runtime secrets, not the reader. Prefer short-lived credentials and
approved TLS verification. No secrets in source, report, logs, or query
profiles; never expose duckdb_secrets() through an endpoint. Live
authentication, IAM, OS/container limits and network security require
later deployment verification. docs/evidence/ch09_01_02.json retains
actual security and synthetic secret test results and code hashes.

### Chapter 9.3–9.4: secure API and operational visibility

Prepare an independent Linux/CPython 3.12 API environment, not the ingestion
or Airflow environment. The direct pins and exact resolved dependencies
are requirements-api.in / requirements-api.lock (FastAPI 0.168.4,
DuckDB 2.0.1, Uvicorn 0.58.0, PyJWT 2.15.1, prometheus-client 0.27.0,
httpx2 2.18.2 for ASGI tests). The writer-only dlt imports in
governed_release.py are now inside publish(); the read-side verifier
uses the same release implementation without requiring ingestion dependencies.

```bash
python3.12 -m venv .venv-api
source .venv-api/bin/activate
python -m pip install -r requirements-api.lock
python -m pip check

export EDAP_GOVERNED_ROOT="$PWD/data/ch06_governed_releases"
export EDAP_SCRATCH_ROOT="$PWD/data/ch09_api_scratch"
export EDAP_JWT_KEY_FILE="$PWD/data/ch09_lab.key"
# Local controlled lab only: generate a new strong private key file.
(umask 077; set -C; python -c 'import secrets; print(secrets.token_hex(32))' > "$EDAP_JWT_KEY_FILE")

python -m uvicorn api.main:app_factory --factory \
    --host 127.0.0.1 --port 8000 --workers 1 --no-access-log
```

The key file is operator-provisioned, private (no group/other permissions) and
must not be added to source control, sent to API clients, or included in
logs. Use only in a trusted loopback lab. In a second terminal activate
the API environment and set the same key file path for the trusted operator:

```bash
TOKEN=$(python -m api.issue_lab_token analyst-north)
curl --fail -H "Authorization: Bearer $TOKEN" \
  'http://127.0.0.1:8000/v1/stores/S01/sales?start=2026-01-15&end=2026-01-22'
unset TOKEN
```

Do not use verbose curl or shell tracing with credentials; the command-line
header is visible to suitably privileged local process inspectors. The
local helper is a trusted signer, never served as an HTTP endpoint.
The token verifier fixes HS256, issuer and audience, verifies signature,
expiry, not-before, issuance, required claim types and maximum 300-second
lifetime; only the verified subject reaches the store policy. A signed but
unmapped subject has no store permissions. Use a managed asymmetric identity
provider, TLS, rate limiting, key rotation, revocation and least privilege
before real deployment; those are not implemented by the local HMAC lab.

The lifespan handler opens exactly one verified immutable release and one
restricted native DuckDB session on a dedicated single-worker executor.
There is no arbitrary SQL endpoint. Requests with valid identity and
authorization admit at most one active query (503 with Retry-After on
saturation); the admission slot is released on actual completion, even
if the caller disconnects. This is not a hard execution deadline.
The response preserves Decimal money as a string and includes release ID.
The private reader is closed and its scratch cleaned at shutdown; a
new publication does not automatically update a running process.
No raw URI, authorization headers, raw exception or SQL are logged.
The private health probe /healthz exposes only readiness; /metrics
requires a valid edap-monitor subject, which has no sales permission.

The single-process metrics registry exposes bounded route/status labels,
HTTP and query durations, execution outcome, in-flight gauge, alert
state gauges, and Linux process CPU/RSS collectors. Request/ release IDs
appear only in restricted structured logs, never metric labels. Logs are
allow-listed events from scripts/telemetry.py; do not forward raw Uvicorn
access logs to a collector. Protect log/metric access and retention.
The illustrative local evaluator uses the latest 100 eligible sales
requests (2xx/5xx only), at least 10 samples, error fraction >= 5%, and
nearest-rank p95 > 250ms; it emits transition events and clears as
samples roll out. This is not a time-based SLO or an external pager.

```bash
python tests/test_api.py --governed-root "$EDAP_GOVERNED_ROOT" --output data/ch09_api_checks
python tests/test_api_loopback.py --governed-root "$EDAP_GOVERNED_ROOT" --output data/ch09_loopback_checks
python tests/test_alerts.py --governed-root "$EDAP_GOVERNED_ROOT" --output data/ch09_alert_checks
python scripts/monitor_release.py --governed-root "$EDAP_GOVERNED_ROOT" \
    --max-age-seconds 86400 --as-of 2026-01-27T01:00:00+00:00
```

The monitor verifies the release receipt and its artifacts, logs run ID,
batch ID, row counts, watermark and check duration, and distinguishes exit
0 (fresh), 2 (stale) and 1 (verification failure). --as-of is a labeled
synthetic clock for the dated fixture, not current production freshness.
For live scheduled monitoring omit it and set the reviewed watermark
age policy. The local registry resets on restart; external scraping,
aggregation, notifications and no-traffic/unavailable alerts require
deployment infrastructure. See ops/runbook.md and docs/evidence/ch09_03_04.json.

The final API/alert/loopback and prior engine security tests were rerun
successfully after recreating the seed-42 core governed fixture and the
separate pinned API environment. The rebuilt release ID differs from
the earlier publication, but the exact analytical outputs reconcile.
Actual final reports, sanitized JSON lines and metric exposition are
retained under benchmarks/reference/ch09_api. The reference evidence
register preserves both release identities; do not compare timing or
manifest hashes across independently rebuilt publications as if they
were the same release.

### 9.5–9.6 Integrated secure service acceptance and operator diagnostics

Activate the same pinned API environment. Use the two retained, verified
Chapter 6 fixture releases (Jan 26 and Jan 27 watermarks). Execute the
test against a dedicated fixture root, not a live production publisher:

```bash
python tests/test_ch09_integrated.py \
    --governed-root "$EDAP_GOVERNED_ROOT" \
    --output data/ch09_acceptance
python scripts/diagnose_service.py \
    --governed-root "$EDAP_GOVERNED_ROOT" \
    --scratch data/ch09_preflight --check-key
python tests/test_ch09_diagnostics.py \
    --governed-root "$EDAP_GOVERNED_ROOT" \
    --output data/ch09_diagnostic_checks
```

Use a new output directory for each test; keep it outside the governed
root. The integrated test copies both verified releases into a disposable
directory, runs separate real one-worker Uvicorn services and separate
monitor processes over loopback, tests publication, rejected startup,
rollback and restored publication, then verifies original and copied
artifact hashes. It never changes the source pointer. The S01 Jan 1
sales result stays 1,110 lines: 412326.28 before correction, 412324.28
after correction; existing service instances retain their pinned value.
The freshness monitor uses a synthetic Jan 27 01:00 UTC replay clock
and returns 2,0,1,2,0. The separate ready probe inspects the verified
release, the actual restricted settings, fixed fact count and optionally
the provisioned signing key without displaying it. For live observations
note that this preflight creates an independent reader, not an inspection
of an already running service. Never run a separate reader in the
same process with conflicting configuration.

Inspect extensions only in a separate, trusted operator session that is
not serving client queries. In the tested restricted serving connection,
duckdb_extensions() was denied directory access; that is an expected
security restriction, not justification for weakening configuration.
In the operator CLI, inspect SELECT version(), PRAGMA platform, and
SELECT extension_name,installed,loaded,extension_version FROM
duckdb_extensions(). Match installed binary to the pinned engine and
platform. The serving API needs no HTTPFS, DuckLake or Iceberg extension.
Actual outputs and regression checks are saved under
benchmarks/reference/ch09_acceptance and docs/evidence/ch09_05_06.json.
No external IdP, TLS, traffic routing, production process/network
isolation, alert delivery or complete distributed deployment is claimed.

### 10.1–10.2 Optional cloud and isolated API container

A native analytical service pins a verified release; the ingest or dbt
writer never writes to that artifact. Retain the local-first design.
The optional MotherDuck workshop in optional/motherduck.md prepares a
three-column synthetic Parquet projection and release receipt, then
reconciles the same results in a separate explicitly approved cloud
account. No cloud credentials, transfer or query were executed.

**Local Linux/amd64 serving profile:** Docker Engine with Compose v2
supporting up --wait, host Bash, a non-root UID/GID with access to the
governed fixture and private key, and permission to access Docker. Build
requires network access to approved package/image registries. The
locked API dependencies and Python 3.12.16-slim-bookworm are separate
from dlt/dbt and Airflow. Base tag is not a digest; resolve and approve
base-image digest, package artifact hashes and supply-chain policies
before release. Do not use root service identity or broaden key modes.
This is a lab, not TLS or Internet exposure.

Activate the pinned local API environment, set EDAP_GOVERNED_ROOT to the
absolute path of the two-release Chapter 6 synthetic fixture. Provision
a private key (create only, no overwrite) or use the existing approved
Chapter 9 operator key. Example from repository root with a new key:

```bash
export EDAP_UID=$(id -u) EDAP_GID=$(id -g)
test "$EDAP_UID" -ne 0
export EDAP_GOVERNED_ROOT="$PWD/data/ch06_governed_acceptance/governed"
export EDAP_JWT_KEY_FILE="$PWD/data/ch10_lab.key"
(umask 077; set -C; python -c 'import secrets; print(secrets.token_hex(32))' > "$EDAP_JWT_KEY_FILE")
export EDAP_PORT=8000
docker compose -f infra/compose.yml config --quiet
docker compose -f infra/compose.yml up --build --wait --wait-timeout 120
python scripts/smoke_service.py --governed-root "$EDAP_GOVERNED_ROOT" --port "$EDAP_PORT"
docker compose -f infra/compose.yml down
```

If separate publisher and reader UIDs are required, provision a
read-only replica or appropriately controlled ownership/ACL; do not
chmod the published artifacts or secret world-readable. The Compose
lab uses a non-root UID matching the fixture/key owner, read-only
root and data mounts, no capabilities, no-new-privileges, tmpfs scratch,
2 CPU/1 GiB/256 PID container budgets and loopback-only published port.
A tmpfs consumes memory charged to the container, so tune the 256 MB
DuckDB spill cap and resource allocations using actual workload tests.
The local lab is not a hardened network sandbox; outbound network/IAM
and operating-system isolation need separate validation. Do not mount
the Docker socket inside the service.

CI (.github/workflows/edap-ci.yml) rebuilds the seed-42 governed data
using the core lock, then uses the separate API lock to execute local
regression, builds the image and runs the authenticated fixture HTTP
smoke against an actual container on a Docker-capable runner. A manually
dispatched successful workflow retains a commit-tagged image archive,
image ID, commit and checksums (7-day workflow artifact). No hosted run
or upload has been executed; all steps remain a candidate workflow until
a successful authorized run. Check out the matching reviewed commit;
pin reviewed action SHAs and base digest, scan dependencies/images, and
verify provenance and checksums before controlled delivery.

In an approved Linux staging host, download the candidate artifact beside
the matching reviewed source tree, verify its checksums and compare
the loaded image ID with the trusted workflow record. For example from
the artifact directory, with the expected SHA independently reviewed:

```bash
sha256sum -c SHA256SUMS
docker load -i edap-api.tar.gz
APPROVED_SHA=$(cat commit.txt)
export EDAP_API_IMAGE="edap-analytics-api:$APPROVED_SHA"
test "$(docker image inspect "$EDAP_API_IMAGE" --format '{{.Id}}')" = "$(cat image-id.txt)"
```

Then use the matching checkout and approved environment variables above
to create a separate staging project with a free loopback port:

```bash
export EDAP_PORT=8001
docker compose -p edap-candidate -f infra/compose.yml up --no-build --pull never --wait
python scripts/smoke_service.py --governed-root "$EDAP_GOVERNED_ROOT" --port "$EDAP_PORT"
docker compose -p edap-candidate -f infra/compose.yml down
```

The smoke gate expects the Chapter 6 synthetic data, not arbitrary
production KPIs. A release archive checksum confirms integrity, not
publisher trust or vulnerability status by itself. Real deployment
requires independent approval, compatible data and identity policy,
external traffic switching/readiness, and recovery testing. No automated
production deployment, registry push or GitHub publication is performed.

Where Docker is unavailable, the companion's tests/test_ch10_deployment.py
checks the allow-listed Dockerfile inputs, Compose/CI YAML structure,
then stages the exact copied inputs in a separate directory and exercises
the API over actual local HTTP using the pinned interpreter. The native
test is not equivalent to building or running a container.

### 10.3–10.4 Recovery, upgrade rehearsal, and local reliability gate

Use a dedicated, retained synthetic governed release and private
destination paths. The backup utility copies only immutable current
release artifacts and validates them before writing BACKUP.json.
Store the returned receipt_sha256 independently in a trusted protected
location; it is an integrity anchor, not an authentication signature.
Do not copy an actively modified native database as though it were
a checkpointed immutable release. Coordinate writers, catalog and
object-store snapshots, ingestion state and scheduler state separately.

```bash
python scripts/restore.py backup \
    --governed-root "$EDAP_GOVERNED_ROOT" \
    --backup-dir data/edap_backup
# Set BACKUP_RECEIPT_SHA256 from the independently trusted backup receipt.
python scripts/restore.py restore \
    --backup-dir data/edap_backup \
    --restore-root data/edap_recovered \
    --receipt-sha256 "$BACKUP_RECEIPT_SHA256"
```

Destinations must be new and separate from the source, with a parent
owned/controlled by the recovery operator. Reserve the target
exclusively, copy and fsync bytes, verify manifest/artifacts and only
then publish CURRENT.json. Interrupted copies have no valid pointer;
never route production requests to a partially restored root. A fresh
service instance must independently verify the restored publication.
Source files remain unchanged; backup retention must keep the pinned
source available until copying completes. Store encrypted backup copies
in independent failure domains, protect the receipt, and rehearse full
application and infrastructure recovery separately.

```bash
python scripts/upgrade_rehearsal.py \
    --governed-root "$EDAP_GOVERNED_ROOT" \
    --output data/upgrade_rehearsal
python tests/test_recovery.py \
    --governed-root "$EDAP_GOVERNED_ROOT" \
    --output data/recovery_checks
```

The upgrade rehearsal exports and reimports the governed database
into fresh local scratch, compares schema and both directions of
EXCEPT ALL across 11 marts, then copies into a candidate created with
STORAGE_VERSION 'v1.5.0'. Both candidate formats were read and fully
compared using DuckDB 2.0.1. Neither candidate is a governed release and
neither is published. An independent older engine/target upgrade,
extensions, native compatibility and application regressions must be
verified before deployment. Never replace the original or change the
pinned runtime solely because candidate storage metadata looks compatible.
The logical export of this controlled table-only release does not
guarantee export/import completeness for other databases or extensions
(e.g. DuckDB 2.0.0 export does not include triggers).

Actual fixture backup recovery: byte-identical database, same release
and exact metrics, wrong receipt/corrupt file/interruption/overwrite
rejected, authenticated loopback smoke passed. Approximately 1.78 s
from restore start through service smoke and shutdown in the reference
run (includes local process startup and shutdown, not disaster detection,
off-host transfer, infrastructure rebuild or traffic routing). Local
RPO scope is latest backed-up governed release; local rehearsal budget
900 s. Real RPO depends on retention and backup schedule.

```bash
python tests/test_ch10_reliability.py \
    --governed-root "$EDAP_GOVERNED_ROOT" \
    --output data/reliability_checks
```

The reliability test starts its own disposable loopback Uvicorn service.
It warms 5 requests, exercises 40 requests at one client and 120 each
at four/eight concurrent closed-loop clients, with no retries. Requests
are fixed trusted queries against the Chapter 6 fixture; all admitted
results must be exact, no unexpected errors or transport failures
during load, 503 overload response must have Retry-After. The single
client p95 target is <=250 ms; bursts are expected to shed work and are
NOT acceptable live availability targets. Report all status codes and
client latency separately from successful-only p95 and throughput.
The test scrapes the protected registry after each phase, reconciles
counters, confirms overload alert state and its clearance after 100
sequential correct requests. Process RSS is a point sample, not peak.
Finally it kills only its own idle lab service, observes failure,
starts a fresh instance, validates first query and metrics reset,
and checks unchanged source. Target restart <=15s is a local test gate.
Actual test results are machine-specific; no production performance
claim. Sustained realistic open-loop arrival rate, representative data
and concurrency, multiple replicas, cgroup enforcement, TLS, external
traffic and durable telemetry remain production gates. The candidate
CI includes the new recovery, migration and reliability exercises but
has not run on hosted infrastructure.

Evidence: docs/evidence/ch10_03_04.json and
benchmarks/reference/ch10_reliability/. No secrets or database backup
bytes are included in the engineering archive.

## Chapter 10.5–10.6: integrated capstone and operational diagnosis

Use Linux, CPython 3.12.16, core `requirements.lock`, separate
`requirements-api.lock`, and installed matching signed DuckLake and
Iceberg extension binaries. Run from the project root, with the core
environment activated; choose a new private output directory:

```bash
python scripts/capstone.py --api-python .venv-api/bin/python --output data/ch10_capstone
python scripts/diagnose_capstone.py --run-root data/ch10_capstone \
  --as-of 2026-01-27T01:00:00+00:00
python tests/test_capstone_diagnostics.py --run-root data/ch10_capstone
```

The first command runs deterministic fixture generation, native pipeline
tasks, full lineage and 15-metric reconciliation, local DuckLake/Iceberg
publication, performance, security, native service and recovery exercises.
It records each stage, local results and pending service gates. Failures
stop the run; preserve it for investigation and use a new output path
after correction. No production credentials, Docker or cloud are used.
The diagnostic reads verified current manifests and checks that exact
identities, hashes, watermark and metrics agree with the capstone report.
Exit 0 = verified local artifacts and freshness within budget; exit 2 =
valid local artifacts outside freshness budget; exit 1 = incomplete or
invalid. The example uses an explicitly simulated clock for the dated
fixture, not for live monitoring. Leave out --as-of for actual UTC time.
Airflow scheduler, live PostgreSQL, shared catalog, object storage, remote
REST catalog, containers, CI and optional cloud require distinct gates.

## Appendix A: environment and deterministic source fixture

Use Python 3.12.16 on Linux x86-64 and the separate core and API
lock files as documented above. Check the installed versions and
dependency compatibility with `scripts/capstone.py --check-lock`
and pip check in each environment. The lock files freeze versions,
not package hashes or container image digests. Airflow remains a separate
service profile requiring official upstream Python 3.12 constraints and
live acceptance; the companion contains requirements-airflow.in, not a
resolved Airflow lock. Match extension, operating-system and engine
versions; signed DuckLake and Iceberg are required for the local capstone.

For the fixed reference fixture (not an incremental release), run:

```bash
python fixtures/generate.py --rows 100000 --seed 42 --output data/appendix_a_raw
python scripts/verify_reference_fixture.py --input data/appendix_a_raw
python tests/test_reference_fixture.py --input data/appendix_a_raw
```

The verifier requires the exact checked-in reference manifest, six
expected regular source files and no unexpected entries. It then runs
the existing typed DuckDB fixture validator (file sizes, SHA-256 hashes,
keys, nullability, relationships, sales and movement rules, five KPIs).
The negative tests alter disposable copies only. For another seed or row
count, use scripts/validate_fixture.py against the generated manifest;
do not expect the fixed reference metrics to match. Baseline net sales
36336360.55 and inventory 21706 precede the Chapter 5 incremental changes
(capstone net sales 36336397.55 and inventory 21713). Contract source:
fixtures/contracts/retail_v1.json. Exact reference evidence: 
docs/evidence/appendix_a.json. Generated CSV, JSONL and runtime state
are not shipped.

## Appendix B: executable engineering reference

After the clean Chapter 10 capstone, use the core environment to run
the quick-reference workload in a fresh directory outside its source:

```bash
python scripts/appendix_b_reference.py --run-root data/ch10_capstone --output data/appendix_b_reference
```

It verifies current governed, Parquet and local lakehouse lineage before
exercising parameterized SQL, GROUP BY ALL, QUALIFY, Arrow reader,
Polars materialization, EXPLAIN ANALYZE, ZSTD Parquet export, metadata
inspection, a manifest-listed partitioned Parquet scan, resource settings,
read-only pinned DuckLake and explicit Iceberg metadata scanning.
Drain DB-API results before another operation on the same DuckDB 2.0.1
connection (fetchall for small bounded results, or fully consume/close a
stream as appropriate). It reconciles the scoped 7461 / 2749671.69 and
full 100001 / 36336397.55 results with the current release. The lab settings
(2 threads, 512MB buffer memory budget, 1GB spill limit, private scratch)
are not process or production capacity guarantees. DuckLake and Iceberg
snapshot/data compatibility is verified only for the tested local release.
Separate shared catalog, S3, authenticated REST writes and managed cloud
require independent acceptance. The optional MotherDuck preparation
command under optional/motherduck.md uses only local synthetic projection
and release receipt; cloud execution requires explicitly approved
credentials, account, client compatibility and permitted costs. Evidence:
docs/evidence/appendix_b.json. No generated Parquet or logs are archived.

## Appendix C: verification evidence and production checklist

Use `scripts/capstone.py` with a new output root for actual integration
execution. After success, run:

```bash
python scripts/verify_readiness.py --run-root data/ch10_capstone
python tests/test_readiness.py --run-root data/ch10_capstone
```

The read-only evidence verifier checks current Parquet/governed/lakehouse
lineage, recorded local stage outcomes, expected business results,
benchmark policy and workload hashes, all recorded benchmark evidence and
recomputed statistics, scoped security/reliability results, and the actual
local backup/restored/source database hashes. It uses an explicitly synthetic
fixture reference time and is not a live freshness monitor or production
attestation. Exit 0 means verified local evidence; exit 1 means invalid or
incomplete; `--require-production` returns 2 even on local success.
Production approval is deliberately blocked by this local utility; consult
ops/production_readiness.md for target-specific checks and approval. The
reference results and negative tests are in docs/evidence/appendix_c.json.
