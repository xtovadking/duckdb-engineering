# DuckDB Engineering — EDAP companion

**Build Production-Ready Analytics Platforms with SQL, Python, Parquet, Polars, dbt, DuckLake, Apache Iceberg, and High-Performance Data Pipelines**

**Xto Vadking — First edition — v1.0.0**

The Enterprise DuckDB Analytics Platform (EDAP) is a synthetic retail analytics reference implementation. The local workflow and the isolated PostgreSQL, S3-compatible storage, shared DuckLake, Iceberg REST, Airflow scheduler/recovery and Docker service profiles passed their documented hosted acceptance checks. This is a production-oriented teaching reference, not a certified deployment on a reader’s infrastructure. No paid account is required for the core. MotherDuck is optional and must not be accessed without approved account, billing and data-transfer permissions.

## Get the Book

[Kindle](https://www.amazon.com/dp/B0HXW9XDJQ) · [Paperback](https://www.amazon.com/dp/B0HXWC6RSK) · [Hardcover](https://www.amazon.com/dp/B0HXWL2C14)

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

See Chapter 8.5 for a second same-profile benchmark and comparison. For a separate 20-trial measurement, use the same benchmark command with `--repeats 20` in a new output directory. The measured raw 20-trial report is `benchmarks/reference/ch05_pipeline/phase22_20_trial.json`; do not compare the 20-sample p95 directly to the historical five-sample reference. Individual query and pipeline throughput are different workloads. Keep raw samples, source identities and environment evidence. Do not run checks using Python optimization mode (assertions must be enabled).

## Security, licensing, and limitations

Provision secrets interactively or through a trusted secret manager; `.env.example` lists variables but contains no live values. Before deploying anything, verify container images/digests, roles, permissions, TLS, resource budgets, service recovery and cloud subscriptions. Lab endpoints bind only to loopback, and no tests should be directed at production systems. Tear down only disposable profiles you own; do not remove real data volumes.

Original companion code is licensed under the [MIT license](LICENSE). The book, author branding, artwork, and third-party software are not relicensed; dependencies remain under their respective licenses. See [release notes](RELEASE_NOTES.md), [verification record](VERIFICATION.md), and [operations runbook](ops/runbook.md). This package is the versioned first-edition teaching-lab distribution. See VERIFICATION.md for the tested source revisions, verification scope and remaining limitations.

## First-edition downloads and issue reporting

For the first edition, use the named asset `EDAP-Companion-Engineering-v1.0.0.zip` on the [v1.0.0 release page](https://github.com/xtovadking/duckdb-engineering/releases/tag/v1.0.0) once published. The edition-specific download is distinct from the repository source archive. Do not download the automatic GitHub source archive in place of the named asset. Check the SHA-256 against the release verification summary before extracting. Use [GitHub Issues](https://github.com/xtovadking/duckdb-engineering/issues) to report defects, including edition/tag, platform, interpreter and dependency versions, sanitized command and expected versus observed output. Never attach secrets, live datasets, private book material or personally identifying information.
 
For a one-shot progressive local exercise sequence after installing the core, CLI and extensions as directed above, run `bash scripts/reader_walkthrough.sh` from a fresh extracted directory. It creates fixed lab output paths; do not execute it over existing exercise data. This sequence does not replace standalone advanced live service checks.

### Hosted lab acceptance

The serving and all four live-service jobs passed on source revision
`b45380ccfa98d70da5af9ceea5eb9175104d7bdc`. See [verification](VERIFICATION.md)
and [service profiles](docs/service-profiles.md) for the observed scope,
reproduction steps and limits. Reader-local configuration, paid cloud
capabilities and actual organization-specific operational acceptance are
separate. The exact earlier rc.2 archive passed fresh core/API/CLI onboarding, all 20 capstone stages, six negative readiness controls, the 69-command progressive sequence, and the separate 20-trial benchmark with all raw-report assertions. The stable edition changes only documentation, verification-data receipts and the source manifest; runtime code, dependency locks, fixtures and CI definitions remain byte-identical to the tested candidate. Prior candidate archives remain unchanged.

## XTOV Engineering Newsletter

Build Better AI Systems. Join our free weekly newsletter for practical AI engineering, intelligent automation, data engineering, AI agents, and production-ready systems.

**[Subscribe for free](https://xtov-engineering.kit.com/newsletter)** · [Visit the newsletter website](https://xtov-engineering.kit.com/profile)
