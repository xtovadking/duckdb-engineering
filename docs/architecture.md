# EDAP architecture — preface baseline

EDAP is a synthetic retail analytics project. The application is not a transactional checkout or a universal distributed warehouse replacement.

Authoritative analytical flow: source CSV/JSON/PostgreSQL -> dlt ingestion -> serialized owner of DuckDB staging file -> DuckDB/Python/Arrow/Polars transformations -> dbt models and validation -> governed DuckLake tables -> independently published Iceberg derivatives and immutable read-only serving releases. Airflow coordinates dependencies and prevents overlapping file writers. FastAPI only reads validated releases using predefined parameterized query shapes. A release advances only after required quality gates; failed runs do not replace the last successful publication. Native database artifacts are not shared between unrelated writer and API processes. Direct Iceberg metadata reads are read-only; REST-catalog write capabilities are advanced profile, pending testing.

Core environment is local-first. Service profile uses separate PostgreSQL databases/roles for source, catalog, and orchestrator; S3-compatible object storage; Docker/Compose. MotherDuck remains optional. No mandatory paid cloud service. The pinned dependencies are listed in the requirements files; reader-facing check scope is in VERIFICATION.md. All production acceptance gates remain pending.

Logical layers: raw (source-aligned ingestion), staging (typed/validated records), analytics (curated dimensional models and KPIs), publication (versioned approved artifacts).

## Chapter 1 foundation: workload policy
Use embedded DuckDB as the analytical execution engine for scan-heavy, aggregation, batch transformation, and file-oriented workloads. PostgreSQL remains the operational transactional source. A single coordinated write-owner process may update the active native DuckDB staging file; different API processes consume immutable approved data releases. Shared catalog and server architectures are alternatives, not permission to concurrently open the same file for independent read-write processes.

The small Chapter 1 lab uses two worker threads, 512 MB buffer-manager budget, and a 1 GB limit for temporary spill files with a project-relative directory. These are illustrative instance settings and not process memory limits or latency guarantees. A query plan shows optimizer estimates and operators; measure actual counts and run-time behavior separately. Use independent isolated sessions for examples; do not apply this lab resource profile to the production deployment without sizing/validation.

## Chapter 1.3–1.4: disposable database and measurement scope

`data/ch01_lab.duckdb` contains the reduced `lab.sales_sample` schema with two seeded sales lines. It is not the final six-entity EDAP database. Schema initialization is repeatable for these known seed keys; the conflict handler is not a general ingestion/upsert policy. The Python lab verifies persistence, rollback, negative constraint cases, and conflicting updates by two connections in one process. It does not establish cross-process writer coordination or release isolation.

The baseline runs a warm aggregation on the in-memory `sales_preview` table (100,000 lines, filtered to quantity >= 2), with the resource settings from `sql/01_resource_budget.sql`. It measures query execution and result fetching, not ingest, startup, cold storage, or full-pipeline latency. Preserve fixture hash, query, configuration, results and all repetitions when comparing candidates.

## Chapter 1.5–1.6: persistent foundation

`data/edap.duckdb` is the initial persistent native database. Physical tables
`staging.suppliers`, `staging.products`, `staging.stores`,
`staging.customers`, `staging.sales_lines`, and
`staging.inventory_movements` store the typed source contract with primary,
foreign-key, required-field and business-rule constraints. Parent entities are
loaded before dependent rows. `analytics.sales_baseline` and
`analytics.inventory_baseline` expose full-snapshot aggregate metrics.
`edap_meta.foundation` identifies the initialized snapshot by contract version
and exact manifest SHA-256. The script validates the immutable fixture before
loading, reconciles persisted counts and five metrics in the transaction,
commits the marker, and closes the connection. Reapplying the identical
manifest checks counts and KPIs without writing rows; a different manifest
requires a separate database. This is a bootstrap snapshot, not a general
delta ingestion mechanism or full tamper-detection system; pipeline metadata,
incremental processing, and immutable serving releases remain separate.

Single write-owner process policy: close read-write connections before
independent locally attached file readers connect. Multiple processes may
read the same stable file in read-only mode. Tests demonstrate native
file-lock rejection and reopening, not an application-level distributed
writer lease. Do not manually remove database/WAL files to bypass locks.

## Chapter 2.1–2.2: analytical dimensional views

`sql/02_dims_facts.sql` defines `analytics.dim_product` (product_id,
supplier attributes denormalized from staging.suppliers), `dim_store`
(store_id), `dim_customer` (customer_id), `dim_date` (date_key, continuous
UTC calendar from both facts' first through last event date),
`fact_sales` (order_id, line_number; sales_date, gross_sales, net_sales)
and `fact_inventory_movements` (movement_id; movement_date, quantity_delta).
Current source business keys are stable for this fixed snapshot; these
are logical star-model views, not persisted slowly changing dimensions.
Use left joins for nullable customers. UTC date conversion is explicit.
Do not join individual sales and inventory events solely by date/store/product;
reconcile independent measures at a shared aggregation grain.
The Chapter 1 baseline views remain unchanged.

## Chapter 2.3–2.4: extensions and metric verification

`sql/02_extensions.sql` is session-only. The temporary
`product_cost_history` table holds synthetic effective-dated USD costs;
`sales_with_reference_cost` preserves fact grain with ASOF LEFT JOIN and
nullable costs, no production cost data or inferred margins. Temporary
`daily_store_pivot` has fixed S01–S04 columns, `line_net(q,p,d)` is a scalar
macro and `order_details.lines` is LIST<STRUCT> ordered by line number.
No additions to the authoritative six-entity source contract.

`analytics.business_kpis` is a one-row current-snapshot view with sales_line_count,
gross_sales, total_discount, net_sales, units_sold, order_count,
unidentified_sales_lines, inventory_movement_count, inventory_on_hand. Sales and
inventory are aggregated separately before the one-row cross join.
`sql/02_reconciliation.sql` returns named checks and violation counts.
`tests/test_kpis.py` enforces exact fixed fixture values, cutoff semantics,
zero violations and deliberate negative controls; its modifications are confined
to temporary databases. `fixtures/reference/ch02_kpis_seed42_100k.json` is a
frozen independent reference tied to the source manifest SHA-256, not actual
business records. Formal pipeline release prevention remains a separate gate.

## Chapter 2.5–2.6: integrated analytics model

`scripts/build_analytics.py` operates on the existing fixed-fixture EDAP
foundation. It installs `sql/02_dims_facts.sql`, `sql/02_kpis.sql`, and
`sql/02_business_analytics.sql` within one transaction, verifies the persisted
foundation marker and counts, all 15 fixed metrics, eight reconciliation checks,
and independent raw-file per-group report rows before commit. A failing model
is rolled back. This replaces manual installation for the fixed integration
checkpoint but does not introduce a release manifest or application-level
writer lease. `scripts/analytics_validation.py` extracts the formerly
test-local fixed KPI validation functions and adds independent report validation;
existing test CLI unchanged.

Reporting view contracts:
- `analytics.daily_store_sales`: (sales_date, store_id), sales_line_count,
  order_count, units_sold, net_sales. Observed sales dates only, no zero fill.
- `analytics.category_sales`: category, sales_line_count, order_count,
  units_sold, net_sales. Category distinct orders must not be summed across
  categories.
- `analytics.inventory_balance_by_store_product`: (store_id, product_id),
  inventory_on_hand across all fixture events.
- `analytics.store_product_summary`: (store_id, product_id), units_sold,
  net_sales, inventory_on_hand. FULL OUTER JOIN of separately aggregated sales
  and inventory, with zero sales only for known no-sale stock-only groups;
  missing inventory stays NULL. Full snapshot, not daily or historical balance.

## Chapter 3.1–3.2: local file-format lab

`sql/03_parquet.sql` exports the existing `analytics.fact_sales` (all columns,
including UTC sales_date and calculated amounts) to two disposable unpartitioned
files `data/ch03_lab/sales_zstd.parquet` and `sales_snappy.parquet` using
identical deterministic ordering (sales_date,store_id,order_id,line_number)
and row-group target 16384, one writer thread. It does not publish a data
release; partitioned storage is a separate project checkpoint.

`scripts/shard_ch03_fixture.py` re-expresses existing validated source data
into disjoint same-schema files at `data/ch03_lab/input/sales/part-*.csv`
and `inventory/part-*.jsonl` with a fresh shard manifest (source manifest
hash, per-file hashes/bytes/rows, aggregate counts). The fixed lab expects
immutable generated input. `sql/03_ingest_files.sql` uses explicit source
types and virtual filename lineage renamed source_file to create TEMP
`sales_file_batch` and `inventory_file_batch`. Existing staging schema untouched;
source_file not part of the locked source contract or permanent ingestion
metadata. The first lab uses fixed same-column-order CSV, not heterogeneous
schema evolution and not a general replay-safe ingestion pipeline.

## Chapter 3.3–3.4: partition and remote file experiments

`sql/03_partitioned_lab.sql` writes a disposable Hive layout at
`data/ch03_lab/partitioned_sales/store_id=*/*.parquet`, using existing
`analytics.fact_sales`, ZSTD, single writer thread, store/date/order/line
sorting and row-group target 16384. Store_id is low-cardinality for this
four-store fixture and is reconstructed from directory names. Schema equality
uses explicit column-name ordering. `benchmarks/ch03_pruning.py` tests the
same S01 / [2026-01-10,2026-01-12) net sales query on both layouts, warm
query+fetch only; records actual plan, exact result, per-repeat latency,
file sizes/settings and manifest hash in reference JSON. No production
partition cardinality or speed promise.

`scripts/check_ch03_http.py` is loopback-only disposable range HTTP server
for the existing sales_zstd Parquet file, validates filtered HTTP/local parity
and records requests. `infra/compose.storage.yml` pins the optional SeaweedFS
4.59 service to a loopback-published S3 port with disposable environment
credentials and edap-lab bucket. No Docker daemon or executable here;
live image digest and server/authentication checks pending.
`sql/03_remote_io.sql` sets an explicitly scoped nonpersistent credential-chain
secret with local path-style S3 endpoint and configures COPY/remote glob;
`scripts/check_ch03_s3.py` specifies live upload/read/list/invalid-credential
checks. HTTPFS and AWS extensions plus secret configuration tested locally;
S3 requests not executed. No substitution of a different service, paid provider,
or production deployment.

## Chapter 3.5–3.6: validated local publication

`scripts/publish_files.py` exports the current registered fixture's two fact
views by store_id and four small dimension views without partitioning. Layout
`data/parquet_releases/<release_id>/<dataset>/...` with
`manifest.json` (manifest_version 1, release_id, created_at, source contract
version and manifest digest, DuckDB version, fixed KPI metrics, per-dataset
logical schemas/rows/partition_by, per-file relative path, rows, bytes, SHA-256).
Single-process publishing convention, read-only source connection; create a
unique same-filesystem candidate, verify upstream KPIs, reports, exact
directory file set, per-file schema/count/hash, and bidirectional EXCEPT ALL
against all six original views. Rename fully validated candidate directory to
new release ID; refuse reuse. Only then atomically replace local CURRENT.json
(release_id, manifest_sha256), using a temp pointer file. No mutable releases
overwritten. Reader `scripts/query_parquet_release.py` resolves pointer once,
verifies manifest, scans listed facts and independently compares baseline
metrics. The pointer is local; atomic visibility is not power-loss durability
or application-level distributed lease. A pointer replacement failure after
rename may leave an unreferenced validated release. No S3 rename or publication
semantics are implied; full pipeline/orchestration release gate remains pending.

`sql/03_schema_evolution_lab.sql` adds optional channel to a synthetic
projection of three later sales lines, with three earlier lines lacking the
attribute; union_by_name supplies NULLs. Current published schema validation
rejects any incompatible change, including VARCHAR in place of DECIMAL(19,2)
despite updated file checksum. `scripts/check_ch03_release.py` injects failure
on isolated copies and candidate releases; no approved data changed.

## Chapter 4.1–4.2: connection and Arrow contracts

`scripts/db.py` `ReleaseSession(release_id, connection)` and context-managed
`open_release(root=ROOT/data/parquet_releases)` verify current release once,
bind its file list to session-local view fact_sales via read_parquet and
create_view, own one in-memory connection with UTC, 2 threads, 512MB setting.
No mutable source database or permanent data copies. Caller owns context
lifetime; consume all DB-API results before using relations. `store_sales`
accepts a string store_id and date start/end with start < end, bound SQL,
returns (count, Decimal or None for empty result); `filtered_store_totals`
returns connection-bound relation for fixed quantity >= 2 query. Not an
arbitrary SQL security boundary.

`scripts/interop.py` `sales_batches(session, batch_size=8192)` is a
context-managed relation.to_arrow_reader, projecting order_id/string,
line_number/int32, store_id/string, customer_id/string nullable,
sold_at/timestamp[us, tz=UTC], quantity/int32, net_sales/decimal128(19,2).
`validate_arrow_schema` checks this exact named schema (ignoring metadata).
`summarize_batches` returns rows, net_sales (Decimal), unidentified_sales_lines,
batches, max_batch_rows, max_batch_nbytes; last value is logical Arrow payload,
not process RSS. Closing/draining reader is required before reuse of producer
connection; reimport on separate connection with from_arrow(batch).
No pinned version changes, no Polars implementation or full memory benchmark.


## Chapter 4.3–4.4: shared release paths and execution strategy

The earlier ReleaseSession constructor is superseded by
`ReleaseSession(release_id, connection, sales_files)`, retaining the first
two fields. sales_files is an immutable tuple of verified local paths captured
with CURRENT once, not a new glob or a second pointer read. The existing
open_release, store_sales, filtered_store_totals and Arrow contracts remain.

`scripts/polars_ops.py` defines aggregate_store(frame) for DataFrame or
LazyFrame, duckdb_aggregate_frame(session), eager_store_totals(session),
duckdb_lazy_store_totals(session) and lazy_store_totals(session).
The final two return LazyFrames. Use the direct scan with hive_partitioning
to retain Polars scan-level projection and predicate optimization; no claim
of cross-engine pushdown or fully streaming execution. DECIMAL(19,2)
and timezone-aware timestamp[us, UTC] must remain exact, and aggregate
precision is permitted to widen. Arrow string offsets can differ across
engines; safe cast to the reference schema precedes full value comparisons.
Registered frame aliases are scoped to the connection and unregistered
after use.

`benchmarks/ch04_materialization.py` measures five equivalent warm
strategies: DuckDB aggregation followed by small Polars output, Python
fetchall and Decimal loops, eager Polars, native lazy Polars, and incremental
Arrow batch aggregation. Separate Linux processes, one warmup, 20+ timed
runs, two threads per engine, 512MB DuckDB setting; nearest-rank p95 and
process lifetime high-water RSS (KiB), including library setup. All results
must match frozen exact store totals. The reference compares the fixed 100k
release only; no cold I/O, spill validation or absolute memory cap established.


## Chapter 4.5–4.6: integrated report contract and diagnostic boundary

`scripts/transforms.py` exposes
`build_report(store_id: str, start: date, end: date, *, root: Path = ROOT/data/parquet_releases, engine: str = "duckdb", batch_size: int = 8192) -> dict`.
Validate nonempty store and half-open date range, engine allow-list
(duckdb/polars), positive integer batch size while rejecting bool, before I/O.
Open one ReleaseSession. store_sales computes requested store/date-window
metrics; filtered_store_totals or lazy_store_totals computes full-release
quantity>=2 grouped sales, regardless of reporting window; summarize_batches
reads full-release Arrow projection. Return only detached values. Output
keys: release_id, aggregation_engine, store_window (store_id, start,
end_exclusive, sales_lines, net_sales), filtered_store_totals (ordered list
of store_id/net_sales mappings), full_release (existing Arrow summary).
Decimal stays Decimal until explicit decimal_json conversion to strings;
unrecognized types rejected, None serialized as null. No new persisted
data or source contract changes, no cross-engine transaction or arbitrary
SQL, no authentication. Caller chooses batch size within operational resource
budget. Streaming not absolute bound; exact monetary parity established on
fixed fixture, not unrestricted magnitude/scale guarantees.

`scripts/diagnose_python.py` resource_snapshot(session) returns engine
versions, release ID, threads/memory_limit/temp_directory, current
duckdb_memory tags and duckdb_temporary_files count/bytes after result
consumption. Counters represent current engine-tracked state, not peak
process RAM or historical spill. `tests/test_interop.py` is the fixed
seed42-v1 integrated acceptance gate, not a generic fixture generator; also
tests isolated tampering, invalid inputs, decimal/timestamp schema rejection,
failure cleanup, null semantics and JSON exactness. Earlier interfaces and
dependency pins preserved.


## Chapter 5.1–5.2: initial candidate ingestion and extraction window

scripts/dlt_pipeline.py is the actual implementation path (supersedes the
planned edap/dlt_pipeline.py path in the register; no architecture change).
file_resource(directory, table, batch_id, ingested_at) uses the existing
retail_v1 contract to project explicit typed CSV/JSON readers and emits
Arrow tables in <=8192-row batches via arrow_tables. Source validated
before extraction; assume immutable trusted files. Six resources with
business-key hints and replace disposition, Parquet load packages to dlt
DuckDB destination, dataset raw. Validate LoadInfo.raise_on_failed_jobs
and nonempty loads_ids. Workdir must be new/empty; database
<workdir>/ingestion.duckdb; independent pipeline state <workdir>/dlt_state.
File pipeline edap_file_ingestion, default data/ch05_file_lab. Each landed
row carries batch_id=manifest SHA-256, source_id=files:retail_v1 and common
UTC ingested_at plus whatever dlt system metadata applies. Raw physical
nullability beyond key hints is not staging contract enforcement. No
changes to data/edap.duckdb, Chapter 3 releases or business keys.

scripts/watermarks.py sales_page(con,start,end,after=None,limit=1000)
returns (updated_at,order_id,line_number,source_version) tuples from the
local raw.sales_lines candidate ordered by composite key, half-open
timezone-aware bounds, strict continuation tuple > last key, bound
parameters. An overlap of the last successful extraction time and stable
source snapshot/bounded upper fence is intended for mutable sources;
cursor pages have no persistent progress. updated_at is extraction ordering,
source_version supplies row revision precedence. Full merge and equal-version
conflict quarantine, checkpoint commit and publication intentionally pending.

Optional postgres_resource(batch_id,ingested_at) uses authorized libpq
environment, matching DuckDB postgres extension, ATTACH read-only pg_src,
explicit public.sales_lines projection, same Arrow batch function.
Separate edap_postgres_ingestion pipeline and data/ch05_postgres_lab
candidate (sales only, no multi-source union). PostgreSQL 17.12, optional
loopback Compose image + source table with composite primary key, timestamp
index and NOLOGIN select role; admin must create dedicated login and seed
data. No new Python dependency. PG source snapshot label provided by caller,
not a durable high-water mark or version history. Local source alias query
shape verified, extension verified, loopback unavailable check, YAML parse
only. Live transfer/user privileges and real source transaction semantics
pending separately; scripts/check_ch05_postgres.py planned live verifier
compiled but not executed. No catalog or orchestration role reuse.


## Chapter 5.3–5.4: sales delta workshop, committed state and serving pointer

scripts/incremental_sales.py init_workshop(snapshot,workdir) clones a
closed validated Chapter 5.2 fixed 100k DuckDB snapshot, initializes
existing physical six-table staging DDL from raw with constraints and
metrics, creates the sales-only ingestion ledger and baseline sales
release. The foundation singleton marker is not installed; Chapter 1/2
fixed-source validators and Chapter 3 publisher are unchanged. Only
sales_lines business revisions change, no new inventory movements
inferred from sales. Default workdir data/ch05_incremental_lab, distinct
from data/ch05_file_lab and original data/parquet_releases.

land_delta(file,workdir) -> stable SHA-256 batch_id. Stream a copy into
input_batches/<sha>.csv, exact ordered header, captured bytes used for
typed Arrow extraction. dlt resource sales_delta append-only into raw
with common UTC ingested_at, source_id files:retail_v1, batch_id content
hash. Pipeline edap_delta_ingestion, workdir/delta_state, same local
ingestion.duckdb, calls LoadInfo.raise_on_failed_jobs. Disable optional
dlt telemetry in local module, no third-party transmission required.
No checkpoint advancement in landing. A dlt load failure requires
inspection/recovery; row-level typed conversion errors not automatically
quarantined.

apply_batch(workdir,batch_id,upper,failpoint=None) -> PUBLISHED or
UNCHANGED (rejected/failed cases raise). New upper fence timezone-aware
UTC, strictly advances current sales_lines fence. Delivered records
may have earlier updated_at than previous fence, but cannot be at/after
new upper. Existing batch same fence required. Incoming unique business
payloads exclude raw metadata. Check required fields, numeric/currency/
version contract, known dimensions, upper fence, equal-version conflicts
within delivered input or target. Reject entire batch and persist
edap_meta.quarantine(batch_id,row_sha256,reason,payload,quarantined_at);
PK(batch_id,row_sha256,reason) dedups repeated bad input, one reason
per distinct payload by deterministic precedence. Corrected content uses
a new batch ID. Exact payload equality includes updated_at; NULL-aware
IS DISTINCT FROM. No deletes or historical source-version journal
beyond raw landing and current target comparison.

Rank deduplicated valid records by source_version desc at order_id,
line_number. SQL 05_merge_sales.sql updates only higher revision or
inserts new key; stale revisions untouched. Reconcile expected row count,
exact net change, expected changed row multiset before transaction commit.
edap_meta.ingestion_checkpoint(stream,watermark,last_batch_id) and
edap_meta.applied_batches(batch_id,watermark,inserted_rows,updated_rows,
sales_lines,net_sales,published) commit atomically with staging merge.
published=false persists pending publication; no new merge allowed while
pending. Quarantine persists outside merge transaction. Resume pending
via resume_pending(workdir) if source-free publication recovery required;
precommit failure retry from captured or original same batch bytes. No
actual source-extractor cursor state/overlap integration yet.

scripts/sales_release.py publishes sales-only Parquet under
workdir/sales_releases/{baseline|batch-<SHA>}/sales_lines.parquet with
manifest.json (kind,release_id,batch_id,watermark,rows,net_sales,schema,
bytes,sha256) and separately atomically replaced CURRENT.json
(release_id,manifest_sha256). Same filesystem and single coordinated
writer. Validate file set/checksum/types/full bidirectional row parity
before rename and pointer replacement; existing final candidate must
verify against current committed staging. Pending publication retries
can reuse or regenerate verified candidate; no overwrite of final release.
Corrupt unreferenced candidate must be inspected/isolated, no automatic
deletion. Readers validate pointer and manifest/file hashes; staging
may be ahead of published pointer. published=true set after pointer,
separate transaction; after-pointer retry verifies before marking. No
distributed transaction/lease, POSIX crash durability or remote-object
publication claim. Test fixtures and failpoints before_commit, after_commit,
after_rename, after_pointer exercise logical failure boundaries; no
actual service failure or process/OS/power-loss simulation. Generic
multi-domain integrated pipeline and source watermark recovery remain
Chapter 5.5 scope.


## Chapter 5.5–5.6: integrated multi-resource runner and incident state

scripts/run_pipeline.py (actual path supersedes planned edap/run_pipeline.py)
exposes initialize(source,workdir), run_batch(directory,workdir,failpoint=None),
resume(workdir,failpoint=None), status(workdir). CLI init/run/resume/status,
default workdir data/ch05_pipeline. Separate Chapter 5.2 snapshot via run_files
and verify_initial; clone into ingestion.duckdb, constrained staging DDL and
Chapter 2 models. Validate source baseline counts, KPIs, reports and integrity
checks before initial full release. Fixed fixture fence 2026-01-25 UTC.
Initial setup interruption requires fresh directory, not incremental resume.
POSIX writer_lock(workdir) uses nonblocking flock on persistent .writer.lock
held across capture, loading, merge and publication; cooperative local writer
only; native reader processes consume immutable Parquet, not active DB.

Fixture generator fixtures/ch05_integrated_batches.py builds deterministic
delta directories. Manifest contract_version=1.0, upper_exclusive timezone-aware
timestamp, tables map resource -> rows/bytes/sha256. Exact known names,
capture directory batches/<manifest SHA>, immutable by convention.
Reject changed file set/digest, unknown resources, exact CSV header or JSON
property-set drift, typed scan failure/manifest count mismatch before dlt jobs.
Metadata batch_id=manifest digest, files:retail_v1, UTC ingested_at.
Append raw.delta_<table>, pipeline edap_multi_delta and delta_state.
One landing owner; resume pipe.has_pending_data with pipe.run() without extra
resources, reject unresolved/failed jobs; compare distinct landed business
payload set and exact types to captured source before proceeding. Real
persisted extracted package interrupted and resumed; no terminal job failure
simulation.

sql/05_pipeline_state.sql declares singleton pipeline_checkpoint
(base_manifest_sha256,watermark,last_batch_id), pipeline_batches
(batch_id,watermark,status,inserted_rows,updated_rows,metrics JSON),
pipeline_quarantine (batch_id,resource,row_sha256,reason,payload,timestamp),
pipeline_events (batch_id,phase,error_class,recorded_at). Status landing,
landed, rejected, committed, published; one active batch. prepare all in
LOAD_ORDER: dedup payloads, reject required/business/fence/parent/conflict
violations, evaluate candidate parent keys, persist quarantine separately,
whole batch fails closed. Product supplier reassignment on existing higher
revision explicitly rejected as requires rebuild; physical FK limitation
observed in DuckDB 2.0.1, update attributes excluding unchanged supplier_id,
new product/supplier relationships supported. No deleting facts/parents
or removing constraints; general reassignment rebuild and deletion/CDC
not implemented. Other resources highest source_version wins; stale ignored.
Run all resource merges in one DuckDB transaction, validate changed payloads,
row counts, KPI stage/source metrics and 8 existing reconciliation counts;
commit all staging + fence + ledger status committed. Rejected records
keep original input and diagnostics, corrected bytes new batch; events
contain phase/class, detailed console error remains separate.

scripts/full_release.py publish_full reuses Chapter 3 export/compare/
verify_release functions. Baseline/batch-<manifest SHA> under
workdir/parquet_releases; manifest v1 all 6 data sets, metrics from committed
views, source_manifest_sha256 current input digest, base_manifest_sha256,
commit_batch_id, watermark, pipeline_kind and created_at. Both-direction
source/parquet equality, file set/checksums/counts/types validated then rename
and atomic pointer swap; committed->published separate state transition.
A second batch cannot commit while pending; resume reuses captured manifest
or already committed release, old published replay UNCHANGED. Full file
snapshot rewrite on incremental staging changes, not incremental partition
rewrite. Same filesystem single writer, no distributed transaction or
physical crash durability. Query and Chapter 4 report interfaces unchanged.
Tests/test_integrated_pipeline.py fixed-fixture acceptances, regression on
Chapters 1-4 and sales-only workshop. PostgreSQL live source extraction and
actual Airflow orchestration remain separate; no mandatory cloud service.

Chapter 6 transformation boundary: the dbt project is `analytics/`
(name/profile `edap_analytics`). Candidate database
`data/ch06_dbt/edap.duckdb` is a private copy of a closed and reconciled
Chapter 5 ingestion state (including the prior SQL-model baseline).
Preparation pins the verified published release and input database hash in
`input_release.json` while holding the ingestion writer lock. dbt uses
`source('edap_staging', ...)` for the six physical staging tables and
`ref(...)` for models, all in schema `dbt_analytics`. Staging/intermediate
models are views and marts are tables. UTC and decimal semantics, fact grain,
nullable customer identifiers and current-snapshot product dimension are
unchanged. No dbt write targets the ingestion database or CURRENT release.
The dbt candidate has no serving pointer until a separately tested release
gate exists. Candidate ownership is exclusive; dbt model concurrency is one.

Chapter 6.3 supersedes the two fact table materializations: incremental MERGE
with composite sales key and inventory movement key, source_version per key,
enforced complete column contracts and fail-on-schema-change. The verified
prior Chapter 5 immutable Parquet release can seed an unbuilt, private
candidate under a pinned manifest hash and compatible transformation contract.
All other marts rebuild; 31 dbt tests plus independent validation of all 11
marts and 15 metrics gate readiness. Each run uses a new candidate; historical
seed is an explicit workshop workflow. No deletion semantics or automatic
schema migration is implied.

Chapter 6.4 uses orchestration/dags/edap_daily.py (Airflow 3 SDK plus
standard provider) -> scripts/workflow_step.py in the isolated core venv:
ingest -> prepare -> transform -> validate. All four tasks require one
edap_duckdb_writer pool slot; max_active_runs=1 plus POSIX source/candidate
locks. Manual input selection from trusted worker configuration and immutable
batch manifest. Each run uses SHA-256 of dag/run ID for file-safe isolation,
request/ingestion/build/ready receipts, atomic local receipt replacement and
an independent model/test/metric gate. Ready is private, not a publication
pointer. Runtime scheduler/metadata DB and DAG import pending constrained
Airflow installation; subprocess workflow validated.

Chapter 6.5 supersedes the four-stage DAG with ingest -> prepare -> transform
-> validate -> publish. Publication uses the same run lock and adds the
ingestion and governed release-root writer locks in fixed order. Build/ready
receipts bind project sources and runtime pins in addition to candidate and
lineage evidence. Exact full dbt invocation results and source/current
checkpoint verified before creating any release. Dedicated local governed
root, each gov-<SHA256 of source manifest identity and dbt project digest>
contains governed.duckdb (11 analytics schema tables only), dbt_manifest.json,
run_results.json, input_release.json and manifest.json. Copy from READ_ONLY
attached candidate, validate all rows and schemas, verify artifacts, fsync and
rename, then atomic CURRENT.json replacement. Same source and project reuse
the existing verified release, same fence with different identity rejected,
older source rejected. Reader holds a versioned read-only file across pointer
changes. Trusted source and file-owner boundary; hashes do not provide
authentication/authorization. No Airflow scheduler runtime or distributed
filesystem guarantees. Distinct roots for Chapter 5 raw-derived releases and
Chapter 6 governed analytics releases.

## Chapter 7 local lakehouse release contract
Source is the verified Chapter 6 governed CURRENT release; cooperative
lock order source -> lakehouse. scripts/lakehouse_release.py publishes 11
DuckLake marts at one committed snapshot and 3 independently owned
Iceberg v2 derivatives (fact_sales, fact_inventory_movements,
daily_store_sales). Only the daily_store_sales.units_sold product field
has explicit checked HUGEINT -> BIGINT narrowing; the DuckLake mart
retains its full source schema. Every release owns a new embedded
metadata catalog, DuckLake Parquet prefix, SQLite Iceberg catalog and
warehouse at final absolute paths. No directory rename after metadata
creation. manifest.json binds source release, watermark/hash, 11
datasets, 15 metrics, DuckLake snapshot, 3 Iceberg snapshot/metadata
records, complete file inventory and dependency/format versions.
CURRENT.json holds release_id and manifest SHA256; fsync and atomic POSIX
pointer publication is the visibility gate. Same-source replay verifies
and reuses the current generation, stale/competing fences fail, failed
pre-pointer attempts stay invisible, prior published files retained.
Bounded full rebuild per local generation is intentionally distinct
from Chapter 7.2 incremental/snapshot workshop; not cross-catalog ACID,
multi-host or object-store atomic rename. Service-profile acceptance
and production security/durability remain separate pending gates.

## Chapter 9.5–9.6: immutable secure serving and observability
The governed publisher and separate monitor operate independently of
single-worker FastAPI service processes. Each service pins one validated
native snapshot on startup. Pointer publication is not live connection
migration. Separate service replacement and rollback were verified over
loopback using two fixture snapshots, and an invalid candidate was refused.
The service has no arbitrary SQL route; the configured authorization
boundary and native read-only external-access-disabled session are separate
controls. Operator preflight uses a different process and fixed SQL, with
extension inspection only in a separate trusted operator setting. The
monitor's synthetic freshness checks and local HTTP metrics do not prove
external alert delivery or production readiness. Production traffic
routing, identity/TLS, operating-system limits, network controls and
retention coordination require deployment-specific validation.

## Chapter 10.1–10.2 serving deployment profiles
The core remains local-first: a coordinated writer publishes a new
immutable EDAP release, independent single-process readers verify and
pin it. Concurrent shared writes use the separate DuckLake catalog
profile, not direct concurrent write access to a native file. The
optional MotherDuck lab prepares only the known synthetic fact projection
and release receipt; an authorized cloud operator can import and verify
these separately. The local export reconciled, but provider account,
extension/server compatibility, import, permissions, query and cost
remain unverified. No cloud access is required by the core.

The candidate Docker image contains only the restricted FastAPI runtime,
pinned Python and API dependency versions, verified policy, and
transitive local code/data contracts needed for release validation.
It does not include native database releases, raw data, ingestion
credentials or operator key files. The Compose lab grants private
read-only release/key mounts to a non-root reader, tmpfs scratch,
loopback-only host port, dropped capabilities and CPU/memory/PID
budgets. This is a candidate configuration, not runtime proof of
resource or security isolation. The separate native staged-copy smoke
verified the application payload, exact output and policy; Docker and
hosted Actions runs were unavailable in the workspace. CI/CD candidate
workflow rebuilds the known governed fixture, tests separate dependency
profiles, builds and validates a container, and optionally prepares a
commit-tagged delivery archive when manually dispatched. Promotion on
a reviewed host requires independent authorization, provenance and
staging acceptance. No registry publication or GitHub release yet.

## Chapter 10.3–10.4: recovery and readiness boundaries
Physical recovery preserves the backed-up governed release identity
and all immutable artifacts. The separate backup receipt digest is
an independent integrity anchor; restore validates the copy before
atomic CURRENT publication in an exclusive new root. Not a backup of
the mutable writer, catalogs, storage or orchestration. A restored
reader passed real HTTP acceptance; no remote/off-host disaster was
simulated. Logical import and compatibility-storage copy are scratch
candidates, not valid governed releases. Full cross-version/extension
and whole-platform backup validation remains pending.

The local load gate uses bounded closed-loop clients and the existing
single-query admission slot, not a production arrival-rate simulation.
At increased concurrency the application deliberately rejects requests
with 503/Retry-After rather than accepting unbounded work. HTTP/DB metrics
reconcile and local alerts activate and clear, but high rejection rates
do not meet a normal production availability target. Abrupt local
reader termination and restart preserve the release; memory-resident
metrics reset. Real resource enforcement, multiple replicas, network
and durable external monitoring are separate deployment gates.

### Final local acceptance profile

The capstone runs fresh fixture ingestion through governed dbt, checks
exact source identity and 15 business metrics with the Arrow/Polars path,
then exercises a separate local DuckLake and Iceberg publication (three
products). The API consumes the native immutable governed release, not
the lakehouse catalog; the lakehouse release retains its upstream
identity/hash and independent visibility pointer. Performance and
security, local HTTP serving, backup/restore and logical migration checks
operate on the same verified governed source. The read-only diagnostic
validates the current Parquet, governed and lakehouse identities against
the capstone receipt. The local capstone is not a production deployment:
all service-dependent gates remain independently necessary.
