# DuckDB Engineering — EDAP companion

**Build Production-Ready Analytics Platforms with SQL, Python, Parquet, Polars, dbt, DuckLake, Apache Iceberg, and High-Performance Data Pipelines**

**Xto Vadking — First edition — v1.0.0-rc.1 (local verification candidate, not a published tag)**

The Enterprise DuckDB Analytics Platform (EDAP) is a synthetic retail analytics reference implementation. The local workflow is implemented; PostgreSQL, S3-compatible storage, shared DuckLake, Iceberg REST, actual Airflow scheduling, Docker and hosted CI are advanced service profiles with outstanding validation. No paid account is required for the core. MotherDuck is optional and must not be accessed without approved account, billing and data-transfer permissions.

## Prerequisites and setup

Reference host: Linux x86-64, CPython 3.12.16, DuckDB 2.0.1 LTS. Use a POSIX filesystem (writer locks and atomic publication); Windows and macOS require independent compatibility checks. Allow several GB of writable disk for two environments plus generated datasets; more for benchmark output/containers. A multi-core host with at least 8 GB RAM is a practical starting recommendation, not a validated minimum. Install signed, version/platform-compatible extensions from trusted repositories (internet or approved offline artifacts needed). Never install untrusted extensions or commit credentials.

From the extracted `edap/` root:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.lock
python -m pip check
python scripts/check_environment.py
python scripts/validate_contract.py

python3.12 -m venv .venv-api
.venv-api/bin/python -m pip install -r requirements-api.lock
.venv-api/bin/python -m pip check

python -c "import duckdb; c=duckdb.connect(); c.execute('SET allow_unsigned_extensions=false; INSTALL avro; INSTALL ducklake; INSTALL iceberg; INSTALL httpfs; INSTALL postgres')"
```

The locks are version freezes, not hashed distribution manifests. For Chapter 1 CLI labs, install `duckdb-cli==2.0.1` in a separate `.venv-cli`, define the Bash function `duckdb() { "$PWD/.venv-cli/bin/duckdb" "$@"; }` from the repository root and verify `duckdb --version` (keep the core Python active; do not prepend the CLI environment to PATH). For the AWS credential-chain workshop install the matching `aws` extension separately. The core and API environments must remain separate from Airflow. The advanced Airflow profile provides an independently resolved requirements-airflow.lock; install it into .venv-airflow and run tests/test_airflow_graph.py there. The actual PostgreSQL-backed scheduler test requires the service profile.

## Clean local capstone

```bash
python scripts/capstone.py --api-python .venv-api/bin/python --output data/ch10_capstone
python scripts/verify_readiness.py --run-root data/ch10_capstone
python tests/test_readiness.py --run-root data/ch10_capstone
```

Choose a new, nonexistent output directory for every capstone. It generates the six source files and their manifest, runs the real dlt, DuckDB, dbt, lakehouse, profiling, secure API and recovery implementations, and records local evidence. It does **not** execute the Airflow scheduler, actual containers or remote catalog services. The verifier refuses production promotion with `--require-production` (exit 2 for valid local evidence; exit 1 for invalid evidence). Generated data/keys/DBs/venvs are intentionally excluded from the archive.

For progressive exercises, generate the baseline first:

```bash
python fixtures/generate.py --rows 100000 --seed 42 --output data/raw
python scripts/verify_reference_fixture.py --input data/raw
```

Use a new empty directory; default paths in the chapter guide assume `data/raw`.

## Chapter / resource map

All commands are in [the detailed chapter guide](docs/chapter-guide.md); service provisioning is in [service profiles](docs/service-profiles.md). Use scripts from the root, and for flat-module snippets use `sys.path.insert(0, "scripts")` or save the snippet beside the appropriate script and launch from the root.

| Section | Primary runnable resources |
|---|---|
| Preface; Appendix A | requirements files, scripts/check_environment.py, fixtures/generate.py, scripts/validate_fixture.py, scripts/verify_reference_fixture.py |
| 1 | sql/01_lab_schema.sql, scripts/check_ch01_lab.py, scripts/bootstrap.py, benchmarks/ch01_baseline.py |
| 2 | sql/02_*.sql, scripts/build_analytics.py, tests/test_kpis.py, scripts/check_ch02_integrated.py |
| 3 | sql/03_*.sql, scripts/shard_ch03_fixture.py, scripts/publish_files.py, scripts/check_ch03_release.py, benchmarks/ch03_pruning.py, scripts/check_ch03_s3.py |
| 4 | scripts/db.py, scripts/interop.py, scripts/transforms.py, scripts/check_ch04_examples.py, tests/test_interop.py, benchmarks/ch04_materialization.py |
| 5 | scripts/dlt_pipeline.py, scripts/run_pipeline.py, scripts/incremental_sales.py, fixtures/ch05_integrated_batches.py, tests/test_integrated_pipeline.py, benchmarks/pipeline.py |
| 6 | analytics/ dbt project, scripts/workflow_step.py, scripts/governed_release.py, orchestration/dags/edap_daily.py, tests/test_dag.py |
| 7 | scripts/ducklake_lab.py, scripts/ducklake_concurrency.py, scripts/iceberg_lab.py, scripts/iceberg_rest_lab.py, scripts/lakehouse_release.py |
| 8 | scripts/query_profiles.py, scripts/query_optimization.py, benchmarks/ch08_spill.py, scripts/performance_gate.py, benchmarks/pipeline.py |
| 9 | api/main.py, api/auth.py, scripts/smoke_service.py, scripts/monitor_release.py, tests/test_api_loopback.py |
| 10 | infra/Dockerfile, infra/compose.yml, .github/workflows/edap-ci.yml, scripts/restore.py, scripts/upgrade_rehearsal.py, tests/test_ch10_reliability.py, scripts/capstone.py |
| Appendix B | Chapter 10 governed release, optional/motherduck_smoke.py, optional/motherduck.md |
| Appendix C | scripts/verify_readiness.py, tests/test_readiness.py, tests/test_capstone_diagnostics.py |

## Tests and benchmark

```bash
python scripts/check_ch04_examples.py --release-root data/parquet_releases
# After generating the Chapter 5 batch directories:
python benchmarks/pipeline.py --source data/raw --batches data/ch05_integrated_batches --output data/pipeline_baseline --repeats 5
python tests/test_pipeline_benchmark.py data/pipeline_baseline/pipeline_report.json
```

See Chapter 8.5 for a second same-profile benchmark and comparison. Use 20 trials for stronger p95 estimates; the author’s five-sample historical measurement is only a local reference. Individual query and pipeline throughput are different workloads. Keep raw samples, source identities and environment evidence. Do not run checks using Python optimization mode (assertions must be enabled).

## Security, licensing, and limitations

Provision secrets interactively or through a trusted secret manager; `.env.example` lists variables but contains no live values. Before deploying anything, verify container images/digests, roles, permissions, TLS, resource budgets, service recovery and cloud subscriptions. Lab endpoints bind only to loopback, and no tests should be directed at production systems. Tear down only disposable profiles you own; do not remove real data volumes.

Original companion code is licensed under the [MIT license](LICENSE). The book, author branding, artwork, and third-party software are not relicensed; dependencies remain under their respective licenses. See [release notes](RELEASE_NOTES.md), [verification record](VERIFICATION.md), and [operations runbook](ops/runbook.md). This archive is a local verification candidate; the approved repository and reader release are not yet public. See VERIFICATION.md for the exact acceptance scope, including blocked services.

## First-edition downloads and issue reporting

The proposed edition asset is `EDAP-Companion-Engineering-v1.0.0-rc.1.zip`. This is a **candidate filename**, not evidence of a GitHub release. Once the author has approved public release and a published asset is verified, use the exact edition-specific release page in the book's resource section. Do not download the automatic GitHub source archive in place of the named asset. Check the SHA-256 against the release verification summary before extracting. When the repository is public, use GitHub Issues to report defects, including edition/tag, platform, interpreter and dependency versions, sanitized command and expected versus observed output. Never attach secrets, live datasets, private book material or personally identifying information.
 
For a one-shot progressive local exercise sequence after installing the core, CLI and extensions as directed above, run `bash scripts/reader_walkthrough.sh` from a fresh extracted directory. It creates fixed lab output paths; do not execute it over existing exercise data. This sequence does not replace standalone advanced live service checks.

### Private development verification update

The initial hosted serving CI passed on the imported rc.1 source, including a
real Docker serving smoke and isolated Airflow graph check. The working source
now adds manually dispatched live-service checks documented in
[service profiles](docs/service-profiles.md). Review VERIFICATION.md for the
revision-specific scope; added checks are not considered passed until run.
The existing edition candidate ZIP is unchanged; a replacement candidate
requires a new version, evidence and checksum after the new checks.
